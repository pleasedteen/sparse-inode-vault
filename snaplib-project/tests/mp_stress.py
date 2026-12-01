"""Local multi-process interleaving acceptance for snaplib.

This is the concurrency acceptance companion to ``tests/selftest.py``.
Where the selftest covers the functional budget and mostly in-process
timing, this harness drives the real thing with independent OS processes
(``subprocess`` re-invoking this file in ``--worker`` mode) against one
shared repository on a filesystem with working POSIX/SQLite locking
(``/tmp`` by default; override with ``SNAPLIB_MP_WORKDIR``).

Scenarios
---------
S1  Paused *archive*: after it has written and pinned many objects the
    marker pauses it; concurrently an exclusive old version is deleted and
    GC must free its >=1 MiB payload while leaving the paused archive's
    objects (and its reused previous-version dependency chain) intact;
    after resume the new version restores byte-identically.
S2  Paused *restore* of version 2 while an unrelated exclusive version 1
    is deleted and GC reclaims its payload; then the restored version is
    deleted too, listing/refusal boundaries are checked (in-process and via
    the CLI exit code 3), GC cannot sweep the accepted restore's graph, and
    the paused restore still completes byte-identically.
S3  Archive process SIGKILLed mid-write: reopening shows only the original
    committed version; the dead op is reaped, GC reclaims uncommitted
    residuals (objects + ``tmp/`` staging), and a fresh archive+restore
    works afterwards.
S4  Swarm: 3 archivers (each evolving its own source + per-version ledger),
    3 restorers (verify ledger hashes; VersionNotFound is expected),
    2 deleters and 2 GC processes running concurrently for a fixed wall
    window; afterwards every surviving version restores and matches its
    ledger, and GC completes cleanly.

Run::

    python3 tests/mp_stress.py                 # full run (~2 min)
    MP_DURATION=15 python3 tests/mp_stress.py    # shorter swarm

Exit code 0 iff every invariant held.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from snaplib import Repo, VersionNotFound  # noqa: E402

MIB = 1024 ** 2
WORK = Path(os.environ.get("SNAPLIB_MP_WORKDIR", "/tmp/snaplib-mp-stress"))
DURATION = float(os.environ.get("MP_DURATION", "40"))
ENV = dict(os.environ, PYTHONPATH=str(PROJECT))

PASS_COUNT = 0
FAILURES: list[str] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    global PASS_COUNT
    if ok:
        PASS_COUNT += 1
        print(f"  [MP-PASS] {name}" + (f"  ({detail})" if detail else ""),
              flush=True)
    else:
        FAILURES.append(f"{name} {detail}")
        print(f"  [MP-FAIL] {name}  ({detail})", flush=True)
    return ok


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


# --------------------------------------------------------------------------
# Tree construction / comparison
# --------------------------------------------------------------------------
def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_sparse_image(path: Path, size: int, pages: list[int], seed: int) -> None:
    """Create a sparse image with deterministic random 4 KiB pages."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, size)
        rng = random.Random(seed)
        for page in pages:
            os.pwrite(fd, rng.randbytes(4096), page * 4096)
        os.fsync(fd)
    finally:
        os.close(fd)


def make_base_source(root: Path, seed: int = 7) -> None:
    """Small tree with a delta-friendly file, sparse image, links."""
    shutil.rmtree(root, ignore_errors=True)
    (root / "config").mkdir(parents=True)
    rng = random.Random(seed)
    # 64 KiB regular file; one fixed block is later overwritten same-size.
    page_dat = root / "page.dat"
    page_dat.write_bytes(rng.randbytes(64 * 1024))
    (root / "app.conf").write_text(
        f"app=demo\nseed={seed}\nversion=000\n" + "x" * 40, encoding="utf-8"
    )
    write_sparse_image(root / "images" / "disk.img", 1 * MIB,
                       [0, 17, 200, 255], seed=seed + 100)
    conf = root / "config" / "vm.conf"
    conf.write_text("name=mp-vm\n", encoding="utf-8")
    link = root / "config" / "link-to-vm.conf"
    if link.exists() or link.is_symlink():
        link.unlink()
    os.link(conf, link)
    magic = root / "config" / "magic"
    if magic.exists() or magic.is_symlink():
        magic.unlink()
    magic.symlink_to("vm.conf")


def evolve_source(root: Path, n: int, seed: int) -> None:
    """Apply a same-size page overwrite and a fixed-width config rewrite."""
    rng = random.Random(seed + n)
    img = root / "images" / "disk.img"
    fd = os.open(img, os.O_RDWR)
    try:
        page = [0, 17, 200, 255][n % 4]
        os.pwrite(fd, rng.randbytes(4096), page * 4096)
        os.fsync(fd)
    finally:
        os.close(fd)
    # Fixed-width version line keeps the file's logical size identical, so
    # the archiver considers a delta instead of a full replacement manifest.
    conf = root / "app.conf"
    conf.write_text(
        f"app=demo\nseed={seed}\nversion={n:03d}\n" + "x" * 40,
        encoding="utf-8",
    )


def compare_trees(src: Path, dst: Path) -> list[str]:
    """Deep compare: types, symlink targets, modes, full bytes, nlinks."""
    errs: list[str] = []

    def walk(a: Path, b: Path, rel: str) -> None:
        try:
            entries = sorted(os.scandir(a), key=lambda e: e.name)
        except OSError as exc:
            errs.append(f"{rel}: cannot scan source: {exc}")
            return
        for ent in entries:
            sub = f"{rel}/{ent.name}" if rel else ent.name
            sa, sb = a / ent.name, b / ent.name
            if ent.is_symlink():
                if not sb.is_symlink():
                    errs.append(f"{sub}: expected symlink")
                elif os.readlink(sb) != os.readlink(sa):
                    errs.append(f"{sub}: symlink target mismatch")
                continue
            if ent.is_dir(follow_symlinks=False):
                if not sb.is_dir():
                    errs.append(f"{sub}: expected directory")
                    continue
                walk(sa, sb, sub)
                continue
            if not ent.is_file(follow_symlinks=False):
                errs.append(f"{sub}: unsupported type")
                continue
            if not sb.is_file():
                errs.append(f"{sub}: missing in restore")
                continue
            sta, stb = sa.stat(), sb.stat()
            if sta.st_size != stb.st_size:
                errs.append(f"{sub}: size {stb.st_size} != {sta.st_size}")
            if (sta.st_mode & 0o7777) != (stb.st_mode & 0o7777):
                errs.append(f"{sub}: mode mismatch")
            if sta.st_nlink != stb.st_nlink:
                errs.append(f"{sub}: nlink {stb.st_nlink} != {sta.st_nlink}")
            if sa.read_bytes() != sb.read_bytes():
                errs.append(f"{sub}: bytes differ")

    walk(Path(src), Path(dst), "")
    # Explicit hard-link identity check for the known pair — but only when
    # the *source* tree itself keeps the pair linked (shutil.copytree breaks
    # hard links, so a copied source legitimately has two independent inodes).
    pair_a = (Path(src) / "config" / "vm.conf",
              Path(src) / "config" / "link-to-vm.conf")
    pair_b = (Path(dst) / "config" / "vm.conf",
              Path(dst) / "config" / "link-to-vm.conf")
    if all(p.exists() for p in pair_a) and all(p.exists() for p in pair_b):
        src_linked = (pair_a[0].stat().st_dev == pair_a[1].stat().st_dev
                      and pair_a[0].stat().st_ino == pair_a[1].stat().st_ino)
        dst_linked = pair_b[0].stat().st_ino == pair_b[1].stat().st_ino
        if src_linked and not dst_linked:
            errs.append("config hard-link pair does not share an inode")
        if not src_linked and dst_linked:
            errs.append("config pair was independent in source but linked "
                        "after restore")
    return errs


def tree_hashes(root: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            p = Path(dirpath) / name
            if p.is_symlink():
                continue
            out[str(p.relative_to(root))] = sha256_file(p)
    return out


# --------------------------------------------------------------------------
# subprocess helpers
# --------------------------------------------------------------------------
def cli_cmd(repo: Path, subcmd: str, *subargs: str,
            marker: Path | None = None,
            liveness: float = 30.0, no_fsync: bool = True) -> list[str]:
    # CLI positional order is: snaplib [globals] <cmd> <repo> <cmd args...>
    cmd = [sys.executable, "-u", "-m", "snaplib.cli"]
    if no_fsync:
        cmd.append("--no-fsync")
    cmd += ["--liveness", str(liveness)]
    if marker is not None:
        cmd += ["--pause-marker", str(marker)]
    cmd += [subcmd, str(repo), *subargs]
    return cmd


def start_cli(logs: Path, tag: str, cmd: list[str]) -> subprocess.Popen:
    log = open(logs / f"{tag}.log", "wb")
    proc = subprocess.Popen(cmd, env=ENV, stdout=log, stderr=subprocess.STDOUT)
    proc._snap_log = log  # type: ignore[attr-defined]
    return proc


def stop_proc(proc: subprocess.Popen, timeout: float = 30.0) -> int:
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.send_signal(signal.SIGKILL)
        rc = proc.wait(timeout=10)
    log = getattr(proc, "_snap_log", None)
    if log is not None:
        log.close()
    return rc


def log_text(logs: Path, tag: str) -> str:
    p = logs / f"{tag}.log"
    return p.read_text(errors="replace") if p.exists() else ""


def count_archive_pins(repo: Path) -> int:
    """Count pinned rows of the newest archive op via a plain SQLite read."""
    import sqlite3

    db = repo / "index.db"
    con = sqlite3.connect(str(db), timeout=5)
    try:
        row = con.execute(
            "SELECT COUNT(*) AS c FROM op_objects o "
            "JOIN ops p ON p.op_id = o.op_id "
            "WHERE p.kind='archive' AND p.op_id = ("
            "  SELECT op_id FROM ops WHERE kind='archive' "
            "  ORDER BY created_at DESC LIMIT 1)"
        ).fetchone()
        return int(row[0])
    finally:
        con.close()


def count_all_archive_pins(repo: Path) -> int:
    """Count all pin rows belonging to any archive op."""
    import sqlite3

    con = sqlite3.connect(str(repo / "index.db"), timeout=5)
    try:
        row = con.execute(
            "SELECT COUNT(*) FROM op_objects o "
            "JOIN ops p ON p.op_id = o.op_id WHERE p.kind='archive'"
        ).fetchone()
        return int(row[0])
    finally:
        con.close()


# --------------------------------------------------------------------------
# S1: paused archive + concurrent delete/GC of unrelated payload
# --------------------------------------------------------------------------
def scenario_s1(work: Path, logs: Path) -> bool:
    section("S1: paused archive; GC frees unrelated deleted payload; "
            "new + reused deps survive")
    ok = True
    s1 = work / "s1"
    repo = s1 / "repo"
    excl_src = s1 / "excl-src"
    base_src = s1 / "base-src"
    new_src = s1 / "new-src"
    shutil.rmtree(s1, ignore_errors=True)
    s1.mkdir(parents=True)

    # v1: exclusive 1 MiB payload (its own version only).
    excl_src.mkdir(parents=True)
    (excl_src / "exclusive.bin").write_bytes(os.urandom(1 * MIB))
    with Repo(repo, fsync=False) as r:
        vid_excl = r.archive(excl_src, note="exclusive")
    # v2: delta-friendly base that the paused archive reuses.
    make_base_source(base_src, seed=11)
    with Repo(repo, fsync=False) as r:
        vid_base = r.archive(base_src, note="base")
    check(vid_excl == 1 and vid_base == 2, "S1 setup versions 1,2",
          f"excl={vid_excl} base={vid_base}")

    # Build the evolving new source: same delta-friendly files plus a large
    # flat workload that keeps the archive writing for a few seconds.
    shutil.copytree(base_src, new_src)
    evolve_source(new_src, 1, seed=11)
    big_dir = new_src / "parts"
    big_dir.mkdir(exist_ok=True)
    rng = random.Random(99)
    for i in range(48):
        (big_dir / f"part-{i:02d}.bin").write_bytes(rng.randbytes(256 * 1024))

    marker = s1 / "ARCHIVE-PAUSE"
    cmd = cli_cmd(repo, "archive", str(new_src), "--note", "paused-new",
                  marker=marker, liveness=30.0)
    proc = start_cli(logs, "s1-archive", cmd)

    # Wait until the child has published+claimed a good number of objects.
    deadline = time.time() + 20
    pins = 0
    while time.time() < deadline and proc.poll() is None:
        try:
            pins = count_archive_pins(repo)
        except Exception:
            pass
        if pins >= 300:
            break
        time.sleep(0.1)
    check(pins >= 300 and proc.poll() is None,
          "S1 archive is mid-write with objects pinned", f"pins={pins}")

    marker.touch()  # next archive pause point blocks here
    # Confirm the archive is actually parked: pin count stable while alive.
    stable = False
    t0 = time.time()
    last = -1
    while time.time() - t0 < 10 and proc.poll() is None:
        time.sleep(0.5)
        try:
            cur = count_archive_pins(repo)
        except Exception:
            cur = -1
        if cur == last and cur >= 300:
            stable = True
            break
        last = cur
    check(stable and proc.poll() is None,
          "S1 archive observed paused at marker", f"pins={last}")

    with Repo(repo, fsync=False) as drv:
        drv.delete_version(vid_excl)
        listed = [v.id for v in drv.list_versions()]
        check(listed == [vid_base], "S1 exclusive version gone from listing",
              str(listed))
        gc1 = drv.gc()
        check(gc1.reclaimed_bytes >= 1 * MIB,
              "S1 GC reclaims the paused archive-unrelated 1 MiB payload",
              f"{gc1.reclaimed_objects} objs, "
              f"{gc1.reclaimed_bytes / MIB:.2f} MiB")
        gc2 = drv.gc()
        check(gc2.reclaimed_objects == 0,
              "S1 second GC finds nothing else collectable while archive paused",
              f"{gc2.reclaimed_objects} objects")

    marker.unlink()
    rc = stop_proc(proc, timeout=90)
    out_log = log_text(logs, "s1-archive")
    check(rc == 0 and "archived version" in out_log,
          "S1 paused archive resumes and commits", f"rc={rc}")
    if rc != 0:
        print(out_log[-2000:])
        ok = False

    new_vid = None
    for line in out_log.splitlines():
        if line.startswith("archived version"):
            new_vid = int(line.rsplit(" ", 1)[-1])
    check(new_vid is not None and new_vid > vid_base,
          "S1 new version id after resume", str(new_vid))

    with Repo(repo, fsync=False) as r:
        if new_vid is not None:
            out_new = s1 / "out-new"
            shutil.rmtree(out_new, ignore_errors=True)
            res = r.restore(new_vid, out_new)
            errs = compare_trees(new_src, out_new) if res.ok else ["restore not ok"]
            check(res.ok and not errs,
                  "S1 resumed archive's new version restores byte-identically",
                  f"affected={len(res.affected)} errors={errs[:3]}")
        out_base = s1 / "out-base"
        shutil.rmtree(out_base, ignore_errors=True)
        resb = r.restore(vid_base, out_base)
        errsb = compare_trees(base_src, out_base) if resb.ok else ["restore not ok"]
        check(resb.ok and not errsb,
              "S1 reused previous dependency chain still restores after "
              "delete+GC of the exclusive version",
              f"affected={len(resb.affected)} errors={errsb[:3]}")
        r.gc()
    return ok and not FAILURES


# --------------------------------------------------------------------------
# S2: paused restore boundary + unrelated GC + accepted restore completes
# --------------------------------------------------------------------------
def scenario_s2(work: Path, logs: Path) -> bool:
    section("S2: paused restore; delete/GC boundaries; accepted restore finishes")
    ok = True
    s2 = work / "s2"
    repo = s2 / "repo"
    excl_src = s2 / "excl-src"
    keep_src = s2 / "keep-src"
    shutil.rmtree(s2, ignore_errors=True)
    s2.mkdir(parents=True)

    excl_src.mkdir(parents=True)
    (excl_src / "exclusive.bin").write_bytes(os.urandom(1 * MIB))
    make_base_source(keep_src, seed=23)
    with Repo(repo, fsync=False) as r:
        vid_excl = r.archive(excl_src, note="exclusive")
        vid_keep = r.archive(keep_src, note="keep")
    check(vid_excl == 1 and vid_keep == 2, "S2 setup versions 1,2",
          f"{vid_excl},{vid_keep}")

    marker = s2 / "RESTORE-PAUSE"
    marker.touch()  # pause before the restore walks materialization
    out = s2 / "out-keep"
    cmd = cli_cmd(repo, "restore", str(vid_keep), str(out),
                  marker=marker, liveness=30.0)
    proc = start_cli(logs, "s2-restore", cmd)

    # Wait for pinning + arrival at the root pause point: target dir exists
    # and the process is alive; give the traversal a moment.
    deadline = time.time() + 15
    while time.time() < deadline and not out.is_dir():
        if proc.poll() is not None:
            break
        time.sleep(0.05)
    time.sleep(1.5)
    check(proc.poll() is None and out.is_dir(),
          "S2 restore is accepted and paused", f"alive={proc.poll() is None}")

    with Repo(repo, fsync=False) as drv:
        # Delete the UNRELATED exclusive version while the keep-restore pauses.
        drv.delete_version(vid_excl)
        gc_unrel = drv.gc()
        check(gc_unrel.reclaimed_bytes >= 1 * MIB,
              "S2 GC frees unrelated deleted payload while restore paused",
              f"{gc_unrel.reclaimed_objects} objs, "
              f"{gc_unrel.reclaimed_bytes / MIB:.2f} MiB")

        # Now delete the very version the paused restore accepted.
        drv.delete_version(vid_keep)
        listed = [v.id for v in drv.list_versions()]
        check(listed == [], "S2 deleted restore target disappears from list",
              str(listed))
        try:
            drv.restore(vid_keep, s2 / "must-not-exist-lib")
            lib_refused = False
        except VersionNotFound:
            lib_refused = True
        check(lib_refused, "S2 in-process new restore is refused")

    # CLI-level refusal must map to exit code 3.
    refuse_cmd = cli_cmd(repo, "restore", str(vid_keep),
                         s2 / "must-not-exist-cli")
    rr = subprocess.run(refuse_cmd, env=ENV, capture_output=True, text=True,
                        timeout=30)
    check(rr.returncode == 3 and "does not exist" in rr.stderr,
          "S2 CLI new restore refused with exit 3", f"rc={rr.returncode}")

    # GC while the accepted restore is still paused: its pins protect the
    # whole keep graph; nothing of it may be reclaimed.
    with Repo(repo, fsync=False) as drv:
        gc_pinned = drv.gc()
        check(gc_pinned.reclaimed_objects == 0,
              "S2 GC cannot reclaim the accepted restore's version while "
              "it is paused", f"{gc_pinned.reclaimed_objects} objects")

    marker.unlink()
    rc = stop_proc(proc, timeout=60)
    rlog = log_text(logs, "s2-restore")
    check(rc == 0 and "restored version 2" in rlog,
          "S2 accepted restore completes after delete + GC", f"rc={rc}")
    if rc != 0:
        print(rlog[-2000:])
        ok = False

    errs = compare_trees(keep_src, out)
    check(rc == 0 and not errs,
          "S2 paused-and-resumed restore content matches source",
          f"errors={errs[:5]}")

    # Once the restore has finished, its pins are gone and the deleted
    # keep version's objects are collectable.
    with Repo(repo, fsync=False) as r:
        gc_after = r.gc()
        check(gc_after.reclaimed_objects > 0,
              "S2 after restore ends, GC reclaims the deleted keep version",
              f"{gc_after.reclaimed_objects} objects")
    return ok


# --------------------------------------------------------------------------
# S3: SIGKILL mid-archive and recovery
# --------------------------------------------------------------------------
def scenario_s3(work: Path, logs: Path) -> bool:
    section("S3: SIGKILL mid-archive; only committed versions visible; "
            "residuals reclaimed")
    ok = True
    s3 = work / "s3"
    repo = s3 / "repo"
    base_src = s3 / "base-src"
    big_src = s3 / "big-src"
    after_src = s3 / "after-src"
    shutil.rmtree(s3, ignore_errors=True)
    s3.mkdir(parents=True)

    make_base_source(base_src, seed=31)
    with Repo(repo, fsync=False) as r:
        vid_base = r.archive(base_src, note="committed")
    check(vid_base == 1, "S3 original version id 1", str(vid_base))

    # Large flat workload so the kill lands well after many objects exist.
    big_src.mkdir(parents=True)
    rng = random.Random(77)
    for i in range(32):
        (big_src / f"part-{i:02d}.bin").write_bytes(rng.randbytes(512 * 1024))

    cmd = cli_cmd(repo, "archive", str(big_src), "--note", "killed-midflight",
                  liveness=1.0)
    proc = start_cli(logs, "s3-kill-archive", cmd)

    deadline = time.time() + 20
    pins = 0
    while time.time() < deadline and proc.poll() is None:
        try:
            pins = count_all_archive_pins(repo)
        except Exception:
            pass
        if pins >= 800:
            break
        time.sleep(0.1)
    check(proc.poll() is None and pins >= 800,
          "S3 archive had written many pinned objects before kill",
          f"pins={pins}, alive={proc.poll() is None}")

    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    log = getattr(proc, "_snap_log", None)
    if log is not None:
        log.close()
    check(proc.returncode is not None and proc.returncode < 0,
          "S3 archive process killed with SIGKILL", f"rc={proc.returncode}")

    with Repo(repo, fsync=False, liveness_seconds=1.0) as r:
        visible = [v.id for v in r.list_versions()]
        check(visible == [vid_base],
              "S3 reopened repo shows only the pre-existing committed version",
              str(visible))

        deadline = time.time() + 12
        while time.time() < deadline and not r.index.stale_op_ids():
            time.sleep(0.2)
        gc1 = r.gc()
        check(gc1.removed_stale_ops >= 1,
              "S3 GC reaps the killed operation after heartbeat expiry",
              f"stale={gc1.removed_stale_ops}")
        check(gc1.reclaimed_objects > 0,
              "S3 GC reclaims the killed archive's uncommitted objects",
              f"{gc1.reclaimed_objects} objects / "
              f"{gc1.reclaimed_bytes / MIB:.2f} MiB")
        leftovers = list((r.store.tmp_dir).glob("obj-*"))
        check(not leftovers, "S3 GC removes orphan tmp staging files",
              f"{len(leftovers)} left")

        # Original version still restores.
        out_base = s3 / "out-base"
        shutil.rmtree(out_base, ignore_errors=True)
        res = r.restore(vid_base, out_base)
        errs = compare_trees(base_src, out_base) if res.ok else ["not ok"]
        check(res.ok and not errs, "S3 original version restores after recovery",
              f"affected={len(res.affected)} errs={errs[:3]}")

        # A fresh archive + restore works on the recovered repo.
        after_src.mkdir(parents=True, exist_ok=True)
        (after_src / "after.txt").write_text("post-crash archive\n")
        vid_after = r.archive(after_src, note="after-restart")
        check(vid_after == 2 and len(r.list_versions()) == 2,
              "S3 new complete archive accepted after recovery",
              f"vid={vid_after}")
        out_after = s3 / "out-after"
        shutil.rmtree(out_after, ignore_errors=True)
        res2 = r.restore("latest", out_after)
        check(res2.ok and (out_after / "after.txt").read_text()
              == "post-crash archive\n",
              "S3 restore after recovery works")
        r.gc()
    return ok


# --------------------------------------------------------------------------
# S4: process swarm
# --------------------------------------------------------------------------
WORKER_HELP = """\
Worker modes:
  mp_stress.py --worker archiver  --repo R --work W --duration D --wid I
  mp_stress.py --worker restorer  ...
  mp_stress.py --worker deleter   ...
  mp_stress.py --worker gc        ...
"""


def worker_archiver(repo: Path, work: Path, duration: float, wid: int) -> dict:
    src = work / f"archsrc-{os.getpid()}-{wid}"
    ledger_dir = work / "ledger"
    ledger_dir.mkdir(parents=True, exist_ok=True)
    make_base_source(src, seed=1000 + wid)
    deadline = time.time() + duration
    n = 0
    errors: list[str] = []
    with Repo(repo, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline:
            n += 1
            try:
                if n > 1:
                    evolve_source(src, n, seed=1000 + wid)
                vid = r.archive(src, note=f"swarm-a{wid}-n{n}")
                led = {
                    "source": str(src),
                    "files": tree_hashes(src),
                }
                (ledger_dir / f"v{vid}.json").write_text(json.dumps(led))
                time.sleep(random.uniform(0.02, 0.12))
            except BaseException as exc:  # noqa: BLE001
                errors.append(f"archive n={n}: {exc!r}\n{traceback.format_exc()}")
                if len(errors) > 5:
                    break
                time.sleep(0.05)
    return {"role": "archiver", "wid": wid, "jobs": n, "errors": errors}


def worker_restorer(repo: Path, work: Path, duration: float, wid: int) -> dict:
    out_root = work / "outs"
    out_root.mkdir(parents=True, exist_ok=True)
    ledger_dir = work / "ledger"
    deadline = time.time() + duration
    n = 0
    restored = refused = affected = 0
    errors: list[str] = []
    with Repo(repo, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline and n < 2000:
            n += 1
            try:
                versions = r.list_versions()
                if not versions:
                    time.sleep(0.05)
                    continue
                if n % 5 == 0:
                    vid_sel: int | str = "latest"
                else:
                    vid_sel = random.choice(versions).id
                target = out_root / f"r{wid}-{os.getpid()}-{n}"
                shutil.rmtree(target, ignore_errors=True)
                try:
                    res = r.restore(vid_sel, target)
                except VersionNotFound:
                    refused += 1
                    continue
                if not res.ok:
                    affected += 1
                    errors.append(f"restore vid={vid_sel} affected={res.affected[:5]}")
                    continue
                restored += 1
                led_path = ledger_dir / f"v{res.version_id}.json"
                if led_path.exists():
                    led = json.loads(led_path.read_text())
                    for rel, want in led["files"].items():
                        p = target / rel
                        if not p.is_file() or sha256_file(p) != want:
                            errors.append(
                                f"restore vid={res.version_id} hash mismatch {rel}"
                            )
                            break
                shutil.rmtree(target, ignore_errors=True)
            except BaseException as exc:  # noqa: BLE001
                errors.append(f"restore loop n={n}: {exc!r}\n{traceback.format_exc()}")
                if len(errors) > 5:
                    break
                time.sleep(0.05)
    return {"role": "restorer", "wid": wid, "jobs": n, "restored": restored,
            "refused": refused, "affected": affected, "errors": errors}


def worker_deleter(repo: Path, work: Path, duration: float, wid: int) -> dict:
    deadline = time.time() + duration
    n = deleted = already = 0
    errors: list[str] = []
    with Repo(repo, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline and n < 500:
            n += 1
            try:
                versions = r.list_versions()
                # Keep a healthy survivor floor so the final phase has
                # versions to verify; deletions still hammer the boundary
                # and the GC concurrently.
                if len(versions) <= 25:
                    time.sleep(0.1)
                    continue
                vid = random.choice(versions).id
                try:
                    r.delete_version(vid)
                    deleted += 1
                except VersionNotFound:
                    already += 1
                time.sleep(random.uniform(0.12, 0.45))
            except BaseException as exc:  # noqa: BLE001
                errors.append(f"delete n={n}: {exc!r}\n{traceback.format_exc()}")
                if len(errors) > 5:
                    break
    return {"role": "deleter", "wid": wid, "jobs": n, "deleted": deleted,
            "already_gone": already, "errors": errors}


def worker_gc(repo: Path, work: Path, duration: float, wid: int) -> dict:
    deadline = time.time() + duration
    n = reclaimed_objs = reclaimed_bytes = stale = 0
    errors: list[str] = []
    with Repo(repo, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline and n < 500:
            n += 1
            try:
                res = r.gc()
                reclaimed_objs += res.reclaimed_objects
                reclaimed_bytes += res.reclaimed_bytes
                stale += res.removed_stale_ops
                time.sleep(random.uniform(0.02, 0.12))
            except BaseException as exc:  # noqa: BLE001
                errors.append(f"gc n={n}: {exc!r}\n{traceback.format_exc()}")
                if len(errors) > 5:
                    break
                time.sleep(0.1)
    return {"role": "gc", "wid": wid, "jobs": n,
            "reclaimed_objects": reclaimed_objs,
            "reclaimed_bytes": reclaimed_bytes, "stale": stale, "errors": errors}


def run_worker(argv: list[str]) -> int:
    if not argv or argv[0] != "--worker" or len(argv) < 3:
        print(WORKER_HELP)
        return 2
    role = argv[1]
    opts: dict[str, str] = {}
    i = 2
    while i < len(argv):
        opts[argv[i].lstrip("-")] = argv[i + 1]
        i += 2
    repo = Path(opts["repo"])
    work = Path(opts["work"])
    duration = float(opts.get("duration", str(DURATION)))
    wid = int(opts.get("wid", "0"))
    if role == "archiver":
        result = worker_archiver(repo, work, duration, wid)
    elif role == "restorer":
        result = worker_restorer(repo, work, duration, wid)
    elif role == "deleter":
        result = worker_deleter(repo, work, duration, wid)
    elif role == "gc":
        result = worker_gc(repo, work, duration, wid)
    else:
        print(f"unknown worker role {role}")
        return 2
    print("WORKER_RESULT " + json.dumps(result, sort_keys=True), flush=True)
    (work / "logs").mkdir(parents=True, exist_ok=True)
    (work / "logs" / f"result-{role}-{wid}-{os.getpid()}.json").write_text(
        json.dumps(result, indent=2, sort_keys=True)
    )
    return 1 if result["errors"] else 0


def scenario_s4(work: Path, logs: Path) -> bool:
    section(f"S4: process swarm for {DURATION:.0f}s "
            "(3 archive / 3 restore / 2 delete / 2 gc)")
    s4 = work / "s4"
    repo = s4 / "repo"
    shutil.rmtree(s4, ignore_errors=True)
    (s4 / "logs").mkdir(parents=True)
    (s4 / "ledger").mkdir()
    (s4 / "outs").mkdir()

    procs: list[tuple[str, int, subprocess.Popen]] = []
    roles = (
        [("archiver", i) for i in range(3)]
        + [("restorer", i) for i in range(3)]
        + [("deleter", i) for i in range(2)]
        + [("gc", i) for i in range(2)]
    )
    for role, wid in roles:
        cmd = [sys.executable, "-u", str(Path(__file__).resolve()),
               "--worker", role, "--repo", str(repo), "--work", str(s4),
               "--duration", str(DURATION), "--wid", str(wid)]
        log = open(s4 / "logs" / f"worker-{role}-{wid}.log", "wb")
        p = subprocess.Popen(cmd, env=ENV, stdout=log, stderr=subprocess.STDOUT)
        p._snap_log = log  # type: ignore[attr-defined]
        procs.append((role, wid, p))
        time.sleep(0.05)

    # Wait for the wall window plus a generous drain margin.
    deadline = time.time() + DURATION + 90
    for role, wid, p in procs:
        remaining = max(1.0, deadline - time.time())
        try:
            rc = p.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            p.send_signal(signal.SIGKILL)
            rc = p.wait(timeout=10)
        getattr(p, "_snap_log").close()
        check(rc == 0, f"S4 worker {role}-{wid} exited cleanly", f"rc={rc}")

    # Aggregate worker results and scan logs for tracebacks.
    all_errors: list[str] = []
    totals: dict[str, int] = {}
    for role, wid, p in procs:
        rfiles = sorted((s4 / "logs").glob(f"result-{role}-{wid}-*.json"))
        result = None
        if rfiles:
            result = json.loads(rfiles[-1].read_text())
        log_text_ = (s4 / "logs" / f"worker-{role}-{wid}.log").read_text(
            errors="replace")
        if "Traceback (most recent call last)" in log_text_ and result is None:
            all_errors.append(f"{role}-{wid}: traceback without result")
        if result:
            all_errors.extend(f"{role}-{wid}: {e[:300]}" for e in result["errors"])
            for k, v in result.items():
                if isinstance(v, int):
                    totals[f"{role}.{k}"] = totals.get(f"{role}.{k}", 0) + v
    check(not all_errors, "S4 all workers completed without recorded errors",
          f"{len(all_errors)} errors" + (f"; first={all_errors[0][:200]}"
                                         if all_errors else ""))
    print(f"  [MP-INFO] swarm totals: {json.dumps(totals, sort_keys=True)}",
          flush=True)

    # Final invariant: surviving versions restore and match their ledger
    # (archiver versions all have ledgers).  The swarm restorers already
    # exercised hundreds of random restores during the run; here verify the
    # post-swarm survivors, all of them when the set is small and a broad
    # deterministic sample otherwise.
    with Repo(repo, fsync=False, liveness_seconds=5.0) as r:
        versions = r.list_versions()
        check(len(versions) > 0, "S4 repo has surviving versions after swarm",
              f"{len(versions)}")
        if len(versions) <= 80:
            to_verify = versions
        else:
            rng = random.Random(4242)
            sample = rng.sample(versions, 60)
            latest = versions[-1]
            if latest not in sample:
                sample.append(latest)
            to_verify = sample
        bad = 0
        verified = 0
        for v in to_verify:
            target = s4 / "final" / f"v{v.id}"
            shutil.rmtree(target, ignore_errors=True)
            try:
                res = r.restore(v.id, target)
            except VersionNotFound:
                continue
            if not res.ok:
                bad += 1
                print(f"    final verify v{v.id}: affected {res.affected[:5]}",
                      flush=True)
                continue
            led = s4 / "ledger" / f"v{v.id}.json"
            if led.exists():
                data = json.loads(led.read_text())
                for rel, want in data["files"].items():
                    p = target / rel
                    if not p.is_file() or sha256_file(p) != want:
                        bad += 1
                        print(f"    final verify v{v.id}: mismatch {rel}",
                              flush=True)
                        break
            verified += 1
            shutil.rmtree(target, ignore_errors=True)
        check(bad == 0,
              f"S4 {verified} sampled surviving versions restore and match "
              f"ledger (of {len(versions)} survivors)",
              f"bad={bad}")
        gc_final = r.gc()
        check(gc_final.reclaimed_objects >= 0, "S4 final GC completes",
              f"reclaimed {gc_final.reclaimed_objects}")
    return not all_errors and bad == 0


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------
def main() -> int:
    print(f"snaplib multi-process interleaving acceptance", flush=True)
    print(f"  work dir: {WORK}  (swarm duration {DURATION:.0f}s)", flush=True)
    shutil.rmtree(WORK, ignore_errors=True)
    logs = WORK / "logs"
    logs.mkdir(parents=True)

    started = time.time()

    def run_scenario(name: str, fn) -> bool:
        try:
            return bool(fn(WORK, logs))
        except BaseException as exc:  # noqa: BLE001
            FAILURES.append(f"{name} raised {exc!r}")
            print(f"  [MP-FAIL] {name} raised: {exc!r}", flush=True)
            traceback.print_exc()
            return False

    s1_ok = run_scenario("S1", scenario_s1)
    s2_ok = run_scenario("S2", scenario_s2)
    s3_ok = run_scenario("S3", scenario_s3)
    s4_ok = run_scenario("S4", scenario_s4)

    section(f"MP summary: {PASS_COUNT} checks passed, "
            f"{len(FAILURES)} failed, {time.time() - started:.0f}s")
    for f in FAILURES:
        print(f"  - {f}", flush=True)
    ok = s1_ok and s2_ok and s3_ok and s4_ok and not FAILURES
    print("MP_RESULT:", "PASS" if ok else "FAIL", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        raise SystemExit(run_worker(sys.argv[1:]))
    raise SystemExit(main())
