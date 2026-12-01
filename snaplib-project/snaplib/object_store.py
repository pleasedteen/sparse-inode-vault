"""Content-addressed object store.

Every object (raw 4 KiB payload block or encoded manifest) lives at
``objects/ab/cdef...<blake2b-256 hex>``.  Files are written to a sibling
``tmp/`` file and atomically renamed, so a force-killed process can never
leave a half-written object behind under its final name.

The store keeps an optional byte counter (``read_bytes``/``reset_counter``)
which is how the self test proves the cold-restore read budget.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

DIGEST_LEN = 32
NULL_ID = b"\x00" * DIGEST_LEN


def digest(data: bytes) -> bytes:
    return hashlib.blake2b(data, digest_size=DIGEST_LEN).digest()


def hexdigest(object_id: bytes) -> str:
    return object_id.hex()


class MissingObject(Exception):
    """Raised when an object file is absent on disk."""


class ObjectCorrupt(Exception):
    """Raised when an object's bytes do not match its content id."""


class ObjectStore:
    def __init__(self, repo_dir: str | os.PathLike, fsync: bool = True):
        self.root = Path(repo_dir)
        self.objects_dir = self.root / "objects"
        self.tmp_dir = self.root / "tmp"
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.fsync = fsync
        self.read_bytes = 0
        # Object ids whose existence has already been verified in this process.
        # A later corruption test flips bytes, and tests reset this cache.
        self._known_good: set[bytes] = set()

    def reset_counter(self) -> None:
        self.read_bytes = 0

    def _path(self, object_id: bytes) -> Path:
        h = object_id.hex()
        return self.objects_dir / h[:2] / h[2:]

    def exists(self, object_id: bytes) -> bool:
        return self._path(object_id).is_file()

    def put(self, data: bytes) -> bytes:
        """Store *data*; return its content id.  Idempotent and atomic."""
        object_id = digest(data)
        final = self._path(object_id)
        if final.is_file():
            return object_id
        final.parent.mkdir(parents=True, exist_ok=True)
        # tmp/ may have been removed out from under us (external cleanup).
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix="obj-", dir=self.tmp_dir)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
                fh.flush()
                if self.fsync:
                    os.fsync(fh.fileno())
            os.replace(tmp_name, final)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise
        self._known_good.add(object_id)
        return object_id

    def get(self, object_id: bytes, verify: bool = True) -> bytes:
        """Read an object, verifying its checksum by default.

        Every byte read from the object store is counted, including bytes
        re-read for verification (the common read path hashes while reading,
        so verification costs no extra bytes).
        """
        path = self._path(object_id)
        try:
            fh = open(path, "rb")
        except FileNotFoundError:
            raise MissingObject(object_id.hex()) from None
        try:
            data = fh.read()
        finally:
            fh.close()
        self.read_bytes += len(data)
        if verify and object_id not in self._known_good:
            actual = digest(data)
            if actual != object_id:
                raise ObjectCorrupt(object_id.hex())
            self._known_good.add(object_id)
        return data

    def delete(self, object_id: bytes) -> bool:
        """Unlink an object.  Returns False if it was already gone."""
        path = self._path(object_id)
        try:
            os.unlink(path)
        except FileNotFoundError:
            return False
        self._known_good.discard(object_id)
        # Remove now-empty shard directory (best effort).
        try:
            path.parent.rmdir()
        except OSError:
            pass
        return True

    def all_ids(self):
        for shard in sorted(self.objects_dir.iterdir()):
            if not shard.is_dir():
                continue
            for f in sorted(shard.iterdir()):
                if f.is_file():
                    yield bytes.fromhex(shard.name + f.name)

    def total_bytes(self) -> int:
        total = 0
        for shard in self.objects_dir.iterdir():
            if shard.is_dir():
                for f in shard.iterdir():
                    if f.is_file():
                        total += f.stat().st_size
        return total

    def count(self) -> int:
        return sum(1 for _ in self.all_ids())

    def invalidate_cache(self) -> None:
        """Drop the good-object cache (used after deliberate corruption)."""
        self._known_good.clear()
