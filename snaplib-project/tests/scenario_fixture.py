"""Fixture for the 33-version / 256-config delivery scenario.

* 256 regular config files, exactly 1536 bytes each, random content;
* 33 archived versions;
* version 1 writes every file, and every later version (2..33) rewrites the
  *fixed* 64 files plus four more files from a rotation over the remaining
  192.  The two groups are disjoint (the rotation walks a 48-file ring four
  times);

so a deletion of 24 versions can always reclaim exactly four versions of
rotation writes, while the fixed 64 change in every single remaining version.
"""

from __future__ import annotations

import os
import random
from pathlib import Path

N_FILES = 256
FILE_BYTES = 1536
N_VERSIONS = 33
N_FIXED = 64
N_ROTATING_PER_VERSION = 4
ROTATING_RING = 48

FILE_NAMES = [f"cfg-{i:03d}.conf" for i in range(N_FILES)]
FIXED_NAMES = FILE_NAMES[:N_FIXED]
ROTATING_NAMES = FILE_NAMES[N_FIXED:]

RETAINED_VERSIONS = [1, 5, 9, 13, 17, 21, 25, 29, 33]


def _rotate_cursor(version: int) -> int:
    """Index (into ROTATING_NAMES) of the rotating group of *version*.

    Groups are ``4*(v-1) .. 4*v`` so the ring of 48 returns exactly to its
    start when version 13 comes around again.
    """
    return (N_ROTATING_PER_VERSION * (version - 1)) % ROTATING_RING


def rotation_names(version: int) -> list[str]:
    start = _rotate_cursor(version)
    return [
        ROTATING_NAMES[(start + j) % len(ROTATING_NAMES)]
        for j in range(N_ROTATING_PER_VERSION)
    ]


def create_source(root: str | os.PathLike, seed: int = 20261209) -> dict:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    contents: dict[str, bytes] = {}
    for name in FILE_NAMES:
        data = rng.randbytes(FILE_BYTES)
        (root / name).write_bytes(data)
        contents[name] = data
    return {"rng": rng, "contents": contents}


def apply_version_change(root: str | os.PathLike, version: int, state: dict) -> dict:
    """Rewrite the fixed 64 and the four rotating files of *version*."""
    if not 2 <= version <= N_VERSIONS:
        raise ValueError("version out of fixture range")
    root = Path(root)
    rng: random.Random = state["rng"]
    contents: dict[str, bytes] = state["contents"]
    for name in FIXED_NAMES + rotation_names(version):
        data = rng.randbytes(FILE_BYTES)
        (root / name).write_bytes(data)
        contents[name] = data
    return state


def expected_contents(
    root: str | os.PathLike, version: int, seed: int = 20261209
) -> dict[str, bytes]:
    """Independent regeneration of the exact tree at *version*."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    state = create_source(root, seed=seed)
    for v in range(2, version + 1):
        apply_version_change(root, v, state)
    return state["contents"]
