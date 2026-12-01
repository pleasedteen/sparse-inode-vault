"""Locally generated sparse-image fixtures (no external downloads).

The fixture models a virtual-machine image plus a small companion directory:

* ``images/disk.img`` — a **2 GiB** sparse file.  Version 1 contains 8 MiB of
  random data spread over 2048 distinct 4 KiB pages (256 data chunks written
  to scattered pages).  Each of the next 96 versions overwrites one different
  already-written page with fresh random bytes.
* ``config/vm.conf`` / ``config/settings.ini`` — small regular files.
* ``config/link-to-vm.conf`` — a hard link to ``config/vm.conf``.
* ``config/magic -> vm.conf`` — a symbolic link.

Everything is generated from seeded PRNGs, so runs are reproducible.  The
image stays sparse: only ~8 MiB is ever allocated on disk.
"""

from __future__ import annotations

import os
import random
from pathlib import Path

IMAGE_LOGICAL_SIZE = 2 * 1024 ** 3  # 2 GiB
PAGE = 4096
FIRST_WRITE_BYTES = 8 * 1024 ** 2  # 8 MiB
CHUNK = PAGE
N_FIRST_PAGES = FIRST_WRITE_BYTES // CHUNK  # 2048
N_FOLLOW_UP_VERSIONS = 96
IMAGE_REL = os.path.join("images", "disk.img")


def _seeded(seed: int) -> random.Random:
    return random.Random(seed)


def create_source(root: str | os.PathLike, seed: int = 20261201) -> dict:
    """Create the initial source tree (version 1 content)."""
    root = Path(root)
    (root / "images").mkdir(parents=True, exist_ok=True)
    (root / "config").mkdir(parents=True, exist_ok=True)

    img = root / IMAGE_REL
    rng = _seeded(seed)
    # Choose 2048 distinct pages spread across the full 2 GiB logical range.
    all_pages = list(range(IMAGE_LOGICAL_SIZE // PAGE))
    rng.shuffle(all_pages)
    written_pages = sorted(all_pages[:N_FIRST_PAGES])

    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, IMAGE_LOGICAL_SIZE)
        for page in written_pages:
            data = rng.randbytes(CHUNK)
            os.pwrite(fd, data, page * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)

    conf = root / "config" / "vm.conf"
    conf.write_text(
        "name=test-vm\nmemory_mb=2048\ndisk=images/disk.img\n", encoding="utf-8"
    )
    settings = root / "config" / "settings.ini"
    settings.write_text("[vm]\nbios=uefi\nsecure_boot=false\n", encoding="utf-8")
    hard = root / "config" / "link-to-vm.conf"
    if hard.exists():
        hard.unlink()
    os.link(conf, hard)
    magic = root / "config" / "magic"
    if magic.is_symlink() or magic.exists():
        magic.unlink()
    magic.symlink_to("vm.conf")

    return {"written_pages": written_pages, "rng_state": rng.getstate()}


def apply_version_change(
    root: str | os.PathLike,
    version_index: int,
    state: dict,
    seed: int = 20261201,
) -> dict:
    """Apply the single-page overwrite for follow-up version ``version_index``.

    ``version_index`` runs from 2..97 (1-based version number).
    """
    if not (2 <= version_index <= N_FOLLOW_UP_VERSIONS + 1):
        raise ValueError("version_index out of fixture range")
    rng = _seeded(seed)
    rng.setstate(state["rng_state"])
    # The (n-1)-th overwrite targets the (n-1)-th page written in version 1,
    # so every overwrite hits a different already-written page.
    target_page = state["written_pages"][version_index - 2]
    data = rng.randbytes(CHUNK)
    img = Path(root) / IMAGE_REL
    fd = os.open(img, os.O_RDWR)
    try:
        os.pwrite(fd, data, target_page * PAGE)
        os.fsync(fd)
    finally:
        os.close(fd)
    state["rng_state"] = rng.getstate()
    state.setdefault("overwritten_pages", []).append(target_page)
    return state


def expected_final_pages(state: dict) -> list[int]:
    """Page indices whose content differs from version 1 at the last version."""
    return list(state.get("overwritten_pages", []))
