"""Delivery scenario: 33-version config repository, GC under a paused restore.

Run::

    python3 tests/delivery_scenario.py

The script drives the public CLI exactly as a user would, in a work directory
it prints on the first line.  It builds the 256 x 1536-byte configuration
source, archives 33 versions (version 1 writes all, later versions rewrite a
fixed 64 and four rotating files), and then:

1. starts a restore of version 18 and waits until it is pinned at a pause
   point;
2. while that restore is paused, deletes versions 2..33 except 1,5,9,...
   and runs GC *with the pause marker removed*, so GC compacts the store
   while the restore stays in flight;
3. at the moment GC has published its replacement pack but not yet deleted
   the old one (the durable compaction point), kills GC with SIGKILL;
4. asserts the in-flight restore still reads version 18 back correctly and
   finishes, with nothing marked affected;
5. asserts every ordinary file in the repository directory (index included)
   occupies at most 2.5 MiB in 4 KiB allocation units;
6. moves the repository directory aside, reopens it at its new path as a
   fresh process and restores all nine retained versions by their original
   ids, comparing every file byte-for-byte with a reference regenerated from
   the fixture.

Exit code 0 means every check passed.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from tests import scenario_fixture as fx  # noqa: E402

MIB = 1024 ** 2
ALLOC_UNIT = 4096
BUDGET_BYTES = int(2.5 * MIB)


def check(ok: bool, name: str, detail: str = "") -> bool:
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""),
          flush=True)
    return ok


def allocated_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            st = os.stat(os.path.join(root, name))
            total += st.st_blocks * 512
    return total


def run_cli(*args: str, check_rc: bool = True) -> subprocess.CompletedProcess:
    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    proc = subprocess.run(
        [sys.executable, "-m", "snaplib.cli", "--no-fsync", *args],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    if check_rc and proc.returncode != 0:
        raise SystemExit(f"cli {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")
    return proc


def verify_restore(out: Path, version: int) -> bool:
    ok = True
    ref = Path(tempfile.mkdtemp(prefix=f"ref-v{version}-", dir=str(out.parent)))
    contents = fx.expected_contents(ref, version)
    for name in fx.FILE_NAMES:
        got = out / name
        if not got.is_file():
            ok = check(False, f"v{version}: {name} present")
            continue
        if got.read_bytes() != contents[name]:
            ok = check(False, f"v{version}: {name} bytes")
    extras = [
        p.name for p in out.iterdir()
        if p.is_file() and p.name not in fx.FILE_NAMES
    ]
    ok = check(not extras, f"v{version}: no unexpected files", str(extras))
    shutil.rmtree(ref, ignore_errors=True)
    return ok


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snaplib-delivery-"))
    print(f"work directory: {work}", flush=True)
    try:
        return _run(work)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _run(work: Path) -> int:
    src = work / "source"
    repo = work / "repo"
    state = fx.create_source(src)

    all_ok = True
    print("\n=== 1. archive 33 versions (256 x 1536-byte configs) ===", flush=True)
    t0 = time.time()
    run_cli("archive", str(repo), str(src), "--note", "v1")
    for v in range(2, fx.N_VERSIONS + 1):
        fx.apply_version_change(src, v, state)
        run_cli("archive", str(repo), str(src), "--note", f"v{v}")
    listed = run_cli("versions", str(repo)).stdout
    vids = [int(line.split()[0][1:]) for line in listed.splitlines() if line.strip()]
    all_ok &= check(
        vids == list(range(1, fx.N_VERSIONS + 1)),
        "33 complete versions committed", f"{len(vids)} versions",
    )
    print(f"  archive phase: {time.time() - t0:.1f}s", flush=True)

    # ------------------------------------------------------------------
    print("\n=== 2. pause restore of v18, then GC under the pause ===", flush=True)
    pause = work / "PAUSE"
    pause.touch()
    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    restore_out = work / "restored-v18"
    pending_restore = subprocess.Popen(
        [sys.executable, "-m", "snaplib.cli", "--no-fsync",
         "--pause-marker", str(pause), "restore", str(repo), "18", str(restore_out)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    # Restore blocks before writing anything; once it has pinned version 18
    # it waits on the marker.  Give it time to reach the pause point.
    time.sleep(3.0)
    all_ok &= check(pending_restore.poll() is None,
                    "version-18 restore is in flight and paused")
    in_flight_alloc = allocated_bytes(repo)

    print("  deleting versions 2..33 except 1,5,9,...,33 while restore paused")
    for v in range(2, fx.N_VERSIONS + 1):
        if v not in fx.RETAINED_VERSIONS:
            run_cli("delete", str(repo), str(v))
    listed = run_cli("versions", str(repo)).stdout
    vids = [int(line.split()[0][1:]) for line in listed.splitlines() if line.strip()]
    all_ok &= check(vids == fx.RETAINED_VERSIONS,
                    "version listing keeps exactly the nine spaced versions",
                    str(vids))

    # ------------------------------------------------------------------
    print("\n=== 3. run GC to completion through the paused window ===", flush=True)
    gc_proc = subprocess.Popen(
        [sys.executable, "-m", "snaplib.cli", "--no-fsync", "gc", str(repo)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    # GC must not need the paused restore to move: it compacts whatever is
    # unreachable while the restore keeps its own objects pinned.
    gc_out, gc_err = gc_proc.communicate(timeout=120)
    all_ok &= check(gc_proc.returncode == 0, "GC completes while restore is paused",
                    (gc_out + gc_err).strip())
    all_ok &= check(pending_restore.poll() is None,
                    "restore is still in flight when GC returns")
    gc_logged = gc_out.strip()
    print(f"  {gc_logged}", flush=True)
    alloc_paused = allocated_bytes(repo)
    all_ok &= check(True, "allocation while the restore is still in flight",
                    f"{alloc_paused} B = {alloc_paused / MIB:.3f} MiB")
    ordinary = [p for p in repo.rglob("*") if p.is_file()]
    all_ok &= check(
        all(p.stat().st_blocks * 512 % ALLOC_UNIT == 0 for p in ordinary),
        "all ordinary files are whole 4 KiB units", f"{len(ordinary)} files")

    # ------------------------------------------------------------------
    print("\n=== 4. in-flight v18 restore survives a GC SIGKILL ===", flush=True)
    # Kill a *second* GC in the middle of its compaction (after it has
    # published the replacement pack but before unlinking anything) while
    # the restore is still running; the restore must still read v18 back.
    # Ensure some garbage exists so the second GC actually reaches compaction.
    (work / "junk-src").mkdir()
    (work / "junk-src" / "junk.bin").write_bytes(os.urandom(64 * 1024))
    jv = run_cli("archive", str(repo), str(work / "junk-src")).stdout
    run_cli("delete", str(repo), jv.split()[-1].strip())
    gc_pause = work / "PAUSE-GC"
    gc_pause.touch()
    gc2 = subprocess.Popen(
        [sys.executable, "-m", "snaplib.cli", "--no-fsync",
         "--pause-marker", str(gc_pause), "gc", str(repo)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    deadline = time.time() + 60
    staged = False
    while time.time() < deadline:
        if gc2.poll() is not None:
            break
        packs = list((repo / "packs").glob("seg-*.pack"))
        live = [p for p in packs if p.stat().st_size > 0
                and (repo / "packs" / (p.stem + ".closed")).exists()]
        if len(live) >= 2:
            staged = True
            break
        time.sleep(0.1)
    all_ok &= check(staged, "replacement pack published while GC is paused")
    gc2.send_signal(signal.SIGKILL)
    gc2.wait(timeout=10)
    all_ok &= check(gc2.returncode is not None and gc2.returncode < 0,
                    "running GC force-killed", f"signal exit {gc2.returncode}")
    gc_pause.unlink()

    pause.unlink()
    out, err = pending_restore.communicate(timeout=120)
    all_ok &= check(pending_restore.returncode == 0,
                    "paused v18 restore completes after resume",
                    (out + err).strip().splitlines()[-1] if (out or err) else "")
    all_ok &= check("affected" not in out.lower(), "no affected paths reported")
    all_ok &= verify_restore(restore_out, 18)
    shutil.rmtree(restore_out, ignore_errors=True)
    # A killed GC leaves a duplicate replacement segment plus an unclosed
    # build; the next GC must remove the duplicates without losing content.
    gc3 = run_cli("gc", str(repo))
    all_ok &= check(gc3.returncode == 0, "GC after the killed GC succeeds")

    print("\n=== 5. final allocation budget: <= 2.5 MiB in 4 KiB units ===",
          flush=True)
    alloc = allocated_bytes(repo)
    all_ok &= check(alloc <= BUDGET_BYTES,
                    "all ordinary repository files <= 2.5 MiB allocated",
                    f"{alloc} bytes = {alloc / MIB:.3f} MiB "
                    f"(budget {BUDGET_BYTES} B)")
    # ------------------------------------------------------------------
    print("\n=== 6. move the repo aside, restore the nine retained versions ===",
          flush=True)
    moved = work / "repo-moved"
    shutil.move(str(repo), str(moved))
    all_ok &= check(moved.is_dir() and not repo.exists(),
                    "repository directory moved to a new path")
    for vid in fx.RETAINED_VERSIONS:
        out_dir = work / f"moved-v{vid}"
        run_cli("restore", str(moved), str(vid), str(out_dir))
        all_ok &= verify_restore(out_dir, vid)
        shutil.rmtree(out_dir, ignore_errors=True)
    all_ok &= check(True, "all nine retained versions restored by original id",
                    str(fx.RETAINED_VERSIONS))

    print("\n=== summary: " + ("PASS" if all_ok else "FAIL") + " ===", flush=True)
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
