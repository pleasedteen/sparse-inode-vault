"""Probe: 4 versions of a 64 MiB sparse image, 8 MiB random pages,
last three versions each rewrite the same 4 MiB batch of pages."""
from __future__ import annotations

import os
import random
import shutil
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, "/workspace/snaplib-project")

from snaplib import Repo  # noqa: E402
from snaplib import sparse  # noqa: E402

MIB = 1024 ** 2
PAGE = 4096
IMG_SIZE = 64 * MIB
N_PAGES_V1 = 2048          # 8 MiB
N_REWRITE = 1024           # 4 MiB, same batch rewritten by v2..v4


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            total += (Path(root) / f).stat().st_size
    return total


def build_source(root: Path, seed: int = 1234):
    root.mkdir(parents=True, exist_ok=True)
    img = root / "disk.img"
    rng = random.Random(seed)
    pages = list(range(IMG_SIZE // PAGE))
    rng.shuffle(pages)
    written = sorted(pages[:N_PAGES_V1])
    rewrite_batch = sorted(written[:N_REWRITE])
    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, IMG_SIZE)
        for p in written:
            os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)
    return img, written, rewrite_batch, rng


def rewrite_batch(img: Path, batch, rng):
    fd = os.open(img, os.O_RDWR)
    try:
        for p in batch:
            os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="probe-", dir="/tmp"))
    print("work:", work)
    src = work / "src"
    repo_dir = work / "repo"
    img, written, batch, rng = build_source(src)
    seek_ok = sparse.seek_supported(work)
    print("seek_ok:", seek_ok)

    with Repo(repo_dir, fsync=False) as repo:
        v1 = repo.archive(src, note="v1")
        for v in (2, 3, 4):
            rewrite_batch(img, batch, rng)
            repo.archive(src, note=f"v{v}")
        sizes = {v: dir_bytes(repo_dir) for v in (1,)}
    total_4 = dir_bytes(repo_dir)
    print(f"after 4 versions: {total_4 / MIB:.3f} MiB, objects={Repo(repo_dir, fsync=False).store.count()}")

    # Scenario B style: delete down to v4, gc
    with Repo(repo_dir, fsync=False) as repo:
        for vid in (1, 2, 3):
            repo.delete_version(vid)
        res = repo.gc()
        print("gc reclaimed:", res.reclaimed_objects, "objects",
              f"{res.reclaimed_bytes / MIB:.3f} MiB")
        print("versions left:", [v.id for v in repo.list_versions()])
    size_b = dir_bytes(repo_dir)
    print(f"Scenario B repo size after delete+gc: {size_b / MIB:.3f} MiB "
          f"(budget 10 MiB)")

    # restore v4 and compare bytes
    out = work / "out-v4"
    with Repo(repo_dir, fsync=False) as repo:
        r = repo.restore(4, out)
    print("restore v4 ok:", r.ok, "affected:", r.affected)
    # compare
    a = img.read_bytes  # noqa
    ok = True
    with open(img, "rb") as fa, open(out / "disk.img", "rb") as fb:
        if fa.read() != fb.read():
            ok = False
    print("v4 byte-identical:", ok)
    st = (out / "disk.img").stat()
    print("v4 logical size MiB:", st.st_size / MIB,
          "allocated MiB:", st.st_blocks * 512 / MIB)

    shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
