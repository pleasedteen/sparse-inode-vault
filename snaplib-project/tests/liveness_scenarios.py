"""Regression test for the hung-restore / force-kill liveness scenarios.

Fixture: four versions of a 64 MiB sparse image.  Version 1 holds 8 MiB of
random data (2048 distinct 4 KiB pages); versions 2..4 each rewrite the SAME
batch of 1024 pages (4 MiB) with fresh random bytes.  Restores are checked
byte-for-byte against an independently regenerated reference.

Scenario A — restore of v2 is accepted and hangs (heartbeats keep it alive
past the liveness timeout) before any image byte is written.  Versions 1..3
are deleted so only v4 remains; GC must finish while the restore is still
hung, leaving the whole repository (index included) <= 14 MiB.  Waking the
restore must still recover v2 byte-accurately.

Scenario B — once the delete has returned, every process holding the repo is
SIGKILLed.  After reopen, stale-op reap and GC the repo is <= 10 MiB, lists
only v4, and restores v4 completely.  Neither scenario uses the source
directory after archiving finishes.

Run::

    python3 tests/liveness_scenarios.py
"""
from __future__ import annotations

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from snaplib import Repo  # noqa: E402

MIB = 1024 ** 2
PAGE = 4096
IMG_SIZE = 64 * MIB
N_V1_PAGES = 2048          # 8 MiB
BATCH = 1024               # 4 MiB, rewritten identically by v2..v4
LIVENESS = 5.0             # > 2 s heartbeat interval: a hung-but-alive
                           # restore is never mistaken for a dead one
RESULTS: list[tuple[bool, str, str]] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    RESULTS.append((bool(ok), name, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}"
          + (f"  ({detail})" if detail else ""), flush=True)
    return bool(ok)


def dir_bytes(path: Path) -> int:
    return sum(
        (Path(root) / f).stat().st_size
        for root, _dirs, files in os.walk(path) for f in files
    )


def make_image(root: Path, seed: int):
    root.mkdir(parents=True, exist_ok=True)
    img = root / "disk.img"
    rng = random.Random(seed)
    pages = list(range(IMG_SIZE // PAGE))
    rng.shuffle(pages)
    written = sorted(pages[:N_V1_PAGES])
    batch = sorted(written[:BATCH])
    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, IMG_SIZE)
        for p in written:
            os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)
    return img, batch, rng


def rewrite(img: Path, batch, rng) -> None:
    fd = os.open(img, os.O_RDWR)
    try:
        for p in batch:
            os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)


def reference_bytes(seed: int, version: int) -> bytes:
    """Regenerate a version's bytes from one continuous RNG stream."""
    rng = random.Random(seed)
    pages = list(range(IMG_SIZE // PAGE))
    rng.shuffle(pages)
    written = sorted(pages[:N_V1_PAGES])
    batch = sorted(written[:BATCH])
    contents = {p: rng.randbytes(PAGE) for p in written}
    for _v in range(2, version + 1):
        for p in batch:
            contents[p] = rng.randbytes(PAGE)
    buf = bytearray(IMG_SIZE)
    for p, data in contents.items():
        buf[p * PAGE:(p + 1) * PAGE] = data
    return bytes(buf)


def build_repo(repo: Path, src: Path, img: Path, batch, rng) -> None:
    with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
        r.archive(src, note="v1")
        for v in (2, 3, 4):
            rewrite(img, batch, rng)
            r.archive(src, note=f"v{v}")
        check([x.id for x in r.list_versions()] == [1, 2, 3, 4],
              "four versions archived")


def start_paused_restore(repo: Path, version: int, target: Path,
                         marker: Path):
    marker.touch()
    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    proc = subprocess.Popen(
        [sys.executable, "-u", "-m", "snaplib.cli",
         "--no-fsync", "--liveness", str(LIVENESS),
         "--pause-marker", str(marker),
         "restore", str(repo), str(version), str(target)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    deadline = time.time() + 15
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    time.sleep(1.0)  # let pinning complete and the restore settle at pause
    return proc


def scenario_a(work: Path, seed: int) -> None:
    print("\n=== A: hung v2 restore; delete to v4; GC while hung ===",
          flush=True)
    src, repo = work / "srcA", work / "repoA"
    marker, target = work / "pauseA", work / "outA-v2"
    img, batch, rng = make_image(src, seed)
    build_repo(repo, src, img, batch, rng)

    proc = start_paused_restore(repo, 2, target, marker)
    try:
        check(proc.poll() is None, "v2 restore is hung (alive)")
        check(not (target / "disk.img").exists(),
              "no image written while restore is hung")
        time.sleep(LIVENESS * 2.5)
        check(proc.poll() is None,
              "restore stays alive beyond the liveness timeout")

        with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
            for vid in (1, 2, 3):
                r.delete_version(vid)
            check([v.id for v in r.list_versions()] == [4],
                  "only v4 remains listed")
            res = r.gc()
            check(res.reclaimed_bytes > 0, "GC reclaims deleted-version data",
                  f"{res.reclaimed_bytes / MIB:.2f} MiB")
        size = dir_bytes(repo)
        check(size <= 14 * MIB,
              "repo incl. index <= 14 MiB while v2 restore is hung",
              f"{size / MIB:.2f} MiB")
        check(proc.poll() is None, "restore still hung after GC")

        marker.unlink()
        _out, err = proc.communicate(timeout=30)
        check(proc.returncode == 0, "woken restore exits cleanly",
              err.decode()[:200])
    finally:
        if proc.poll() is None:
            proc.kill()

    check((target / "disk.img").read_bytes() == reference_bytes(seed, 2),
          "woken restore recovers v2 byte-accurately")
    st = (target / "disk.img").stat()
    check(st.st_size == IMG_SIZE, "v2 logical size preserved")
    check(st.st_blocks * 512 <= 9 * MIB, "v2 stays sparse",
          f"{st.st_blocks * 512 / MIB:.2f} MiB allocated")


def scenario_b(work: Path, seed: int) -> None:
    print("\n=== B: delete returns; all processes SIGKILLed; reopen + GC ===",
          flush=True)
    src, repo = work / "srcB", work / "repoB"
    marker, target = work / "pauseB", work / "outB-v2"
    img, batch, rng = make_image(src, seed)
    build_repo(repo, src, img, batch, rng)

    proc = start_paused_restore(repo, 2, target, marker)
    try:
        check(proc.poll() is None, "v2 restore is hung (alive)")
        with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
            for vid in (1, 2, 3):
                r.delete_version(vid)
            check([v.id for v in r.list_versions()] == [4],
                  "delete returned; only v4 listed")
    finally:
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
    check(proc.returncode is not None and proc.returncode < 0,
          "hung restore process force-killed", f"exit {proc.returncode}")
    subprocess.run(["pkill", "-9", "-f", str(repo)], check=False)

    with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
        deadline = time.time() + 10
        while time.time() < deadline and not r.index.stale_op_ids():
            time.sleep(0.1)
        check(bool(r.index.stale_op_ids()), "killed op is stale on reopen")
        res = r.gc()
        check(res.removed_stale_ops >= 1, "GC reaps the stale op",
              str(res.removed_stale_ops))
        check([v.id for v in r.list_versions()] == [4],
              "reopened repo lists only v4")
        size = dir_bytes(repo)
        check(size <= 10 * MIB, "repo incl. index <= 10 MiB after reopen+GC",
              f"{size / MIB:.2f} MiB")

    shutil.rmtree(src, ignore_errors=True)  # restore must not need it
    out4 = work / "outB-v4"
    with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
        rr = r.restore(4, out4)
        check(rr.ok, "v4 restore has no affected paths", str(rr.affected))
    check((out4 / "disk.img").read_bytes() == reference_bytes(seed, 4),
          "v4 restored completely and byte-accurately without the source")
    st = (out4 / "disk.img").stat()
    check(st.st_size == IMG_SIZE and st.st_blocks * 512 <= 9 * MIB,
          "v4 size and sparsity preserved",
          f"{st.st_blocks * 512 / MIB:.2f} MiB allocated")


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="liveness-scenarios-", dir="/tmp"))
    print("work:", work, flush=True)
    seed = 424242
    try:
        scenario_a(work, seed)
        scenario_b(work, seed + 1)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    failed = [n for ok, n, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed")
    if failed:
        print("FAILED:")
        for n in failed:
            print("  -", n)
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
