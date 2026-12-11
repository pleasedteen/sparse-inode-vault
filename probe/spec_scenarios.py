"""End-to-end test of the two crash/liveness scenarios from the spec.

Fixture: four versions of a 64 MiB sparse image.  v1 holds 8 MiB of random
data (2048 distinct 4 KiB pages).  v2..v4 each rewrite the SAME batch of
1024 pages (4 MiB) with fresh random bytes.  A restore of any version must
be byte-identical to an independently regenerated reference.

Scenario A (hung restore, process never dies):
  * a restore of v2 is accepted and pauses (heartbeats keep it alive past
    the liveness timeout) before any image bytes are written;
  * versions 1, 2, 3 are deleted, leaving only v4;
  * GC runs while the restore is still hung and must finish, shrinking the
    whole repository (index included) to <= 14 MiB;
  * after the restore is woken it still recovers v2 byte-accurately.

Scenario B (process force-killed after the delete returned):
  * same setup, but once the delete has returned every process holding the
    repo open is SIGKILLed;
  * after reopen + stale-op reap + GC the repo is <= 10 MiB, only v4 is
  * listed, and v4 restores completely.

Neither scenario may depend on the source directory once archiving ends.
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

PROJECT = Path("/workspace/snaplib-project")
sys.path.insert(0, str(PROJECT))

from snaplib import Repo  # noqa: E402
from snaplib import codecs  # noqa: E402

MIB = 1024 ** 2
PAGE = 4096
IMG_SIZE = 64 * MIB
N_V1_PAGES = 2048          # 8 MiB
BATCH = 1024               # 4 MiB rewritten identically by v2..v4
LIVENESS = 5.0            # > 2s heartbeat interval, so a hung-but-alive
                          # restore is never mistaken for a dead one
RESULTS: list[tuple[bool, str, str]] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    RESULTS.append((bool(ok), name, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""),
          flush=True)
    return bool(ok)


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            total += (Path(root) / f).stat().st_size
    return total


def make_image(root: Path, seed: int = 777):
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
    return img, written, batch, rng


def rewrite(img: Path, batch, rng):
    fd = os.open(img, os.O_RDWR)
    try:
        for p in batch:
            os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)


def reference_bytes(seed: int, version: int) -> bytes:
    """Independently regenerate the exact image bytes for a version."""
    rng = random.Random(seed)
    pages = list(range(IMG_SIZE // PAGE))
    rng.shuffle(pages)
    written = sorted(pages[:N_V1_PAGES])
    batch = sorted(written[:BATCH])
    contents: dict[int, bytes] = {p: rng.randbytes(PAGE) for p in written}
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


def wait_paused(marker: Path, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if marker.exists():
            return
        time.sleep(0.05)
    raise TimeoutError("restore never reached its pause point")


def start_restore(repo: Path, version: int, target: Path, marker: Path):
    marker.touch()
    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    proc = subprocess.Popen(
        [sys.executable, "-u", "-m", "snaplib.cli",
         "--no-fsync", "--liveness", str(LIVENESS),
         "--pause-marker", str(marker),
         "restore", str(repo), str(version), str(target)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    wait_paused(marker)
    # Give the process time to register pins and settle at the pause point.
    time.sleep(1.0)
    return proc


def scenario_a(work: Path, seed: int) -> None:
    print("\n=== Scenario A: hung v2 restore, delete to v4, GC while hung ===",
          flush=True)
    src = work / "srcA"
    repo = work / "repoA"
    marker = work / "pauseA"
    target = work / "outA-v2"
    img, _written, batch, rng = make_image(src, seed)
    build_repo(repo, src, img, batch, rng)

    proc = start_restore(repo, 2, target, marker)
    try:
        check(proc.poll() is None, "v2 restore process is hung (alive)")
        # Nothing may have been materialized yet: the restore pauses before
        # writing any image bytes.
        check(not (target / "disk.img").exists(),
              "no image written while restore is hung")

        # Survive well past the liveness window while hung.
        time.sleep(LIVENESS * 2.5)
        check(proc.poll() is None,
              "restore still alive beyond the liveness timeout")

        with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
            for vid in (1, 2, 3):
                r.delete_version(vid)
            listed = [v.id for v in r.list_versions()]
            check(listed == [4], "only v4 remains listed", str(listed))
            res = r.gc()
            check(res.reclaimed_bytes > 0, "GC reclaimed deleted-version data",
                  f"{res.reclaimed_bytes / MIB:.2f} MiB")
        size = dir_bytes(repo)
        check(size <= 14 * MIB,
              "repo incl. index <= 14 MiB while v2 restore is hung",
              f"{size / MIB:.2f} MiB")
        check(proc.poll() is None, "restore still hung after GC")

        marker.unlink()  # wake it
        out, err = proc.communicate(timeout=30)
        check(proc.returncode == 0, "woken restore exits cleanly",
              err.decode()[:200])
    finally:
        if proc.poll() is None:
            proc.kill()

    got = (target / "disk.img").read_bytes()
    check(got == reference_bytes(seed, 2),
          "woken restore recovers v2 byte-accurately")
    st = (target / "disk.img").stat()
    check(st.st_size == IMG_SIZE, "v2 logical size preserved")
    check(st.st_blocks * 512 <= 9 * MIB, "v2 stays sparse",
          f"{st.st_blocks * 512 / MIB:.2f} MiB allocated")


def scenario_b(work: Path, seed: int) -> None:
    print("\n=== Scenario B: delete returns, all processes SIGKILLed, "
          "reopen+GC ===", flush=True)
    src = work / "srcB"
    repo = work / "repoB"
    marker = work / "pauseB"
    target = work / "outB-v2"
    img, _written, batch, rng = make_image(src, seed + 1)
    build_repo(repo, src, img, batch, rng)

    proc = start_restore(repo, 2, target, marker)
    try:
        check(proc.poll() is None, "v2 restore process is hung (alive)")
        with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
            for vid in (1, 2, 3):
                r.delete_version(vid)
            check([v.id for v in r.list_versions()] == [4],
                  "delete returned; only v4 listed")
    finally:
        pass

    # The delete has returned: force-kill every process with the repo open.
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    check(proc.returncode and proc.returncode < 0,
          "hung restore process force-killed", f"exit {proc.returncode}")
    # Belt and braces: nothing else should reference the repo.
    subprocess.run(["pkill", "-9", "-f", str(repo)], check=False)

    # Reopen in a fresh process/object world, reap the stale op and GC.
    with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
        deadline = time.time() + 10
        while time.time() < deadline and not r.index.stale_op_ids():
            time.sleep(0.1)
        check(bool(r.index.stale_op_ids()), "killed op is stale on reopen")
        res = r.gc()
        check(res.removed_stale_ops >= 1, "GC reaps the stale op",
              str(res.removed_stale_ops))
        listed = [v.id for v in r.list_versions()]
        check(listed == [4], "reopened repo lists only v4", str(listed))
        size = dir_bytes(repo)
        check(size <= 10 * MIB, "repo incl. index <= 10 MiB after reopen+GC",
              f"{size / MIB:.2f} MiB")

    # Source is gone: restore must not depend on it.
    shutil.rmtree(src, ignore_errors=True)
    out4 = work / "outB-v4"
    with Repo(repo, fsync=False, liveness_seconds=LIVENESS) as r:
        rr = r.restore(4, out4)
        check(rr.ok, "v4 restore reports no affected paths", str(rr.affected))
    got = (out4 / "disk.img").read_bytes()
    check(got == reference_bytes(seed + 1, 4),
          "v4 restored completely and byte-accurately without the source")
    st = (out4 / "disk.img").stat()
    check(st.st_size == IMG_SIZE and st.st_blocks * 512 <= 9 * MIB,
          "v4 size and sparsity preserved",
          f"{st.st_blocks * 512 / MIB:.2f} MiB allocated")


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="spec-test-", dir="/tmp"))
    print("work:", work, flush=True)
    seed = 424242
    try:
        scenario_a(work, seed)
        scenario_b(work, seed)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    failed = [n for ok, n, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed")
    if failed:
        print("FAILED:", *failed, sep="\n  - ")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
