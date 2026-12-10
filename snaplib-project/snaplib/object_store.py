"""Content-addressed object store.

Every object (raw payload block or encoded manifest) has a BLAKE2b-256 id.
Payloads are stored in two shapes:

* **pack segments** (:mod:`snaplib.packstore`) — the normal shape.  Objects
  written by an archive are streamed into a temporary segment and published
  as one immutable file when the operation commits, so a 4 KiB payload costs
  its *bytes*, not a whole allocation unit.
* **loose shards** — ``objects/ab/cdef...`` one file per object.  Still read
  so repositories written before packing keep working, and still used for
  nothing but compatibility reads.

Crash safety comes from the segment protocol: data is fsynced before it gets
its final name, the index follows the data and the ``.closed`` marker follows
the index, so an interrupted write is either invisible or competely present.
A loose object is written to ``tmp/`` and atomically renamed exactly as before.

The store keeps an optional byte counter (``read_bytes``/``reset_counter``)
which is how the self test proves the cold-restore read budget: every byte
read from either shape is counted, including bytes read for checksum
verification (verification hashes while reading).
"""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

from .packstore import PackStore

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
        self.packs = PackStore(self.root)
        self.read_bytes = 0
        # Object ids whose existence has already been verified in this process.
        # A later corruption test flips bytes, and tests reset this cache.
        self._known_good: set[bytes] = set()
        # Active write-once segment for the current archive (if any).
        self._writer: PackStore.Writer | None = None

    # ---- loose-object compatibility -----------------------------------
    def _path(self, object_id: bytes) -> Path:
        h = object_id.hex()
        return self.objects_dir / h[:2] / h[2:]

    # ---- counters -------------------------------------------------------
    def reset_counter(self) -> None:
        self.read_bytes = 0

    def invalidate_cache(self) -> None:
        """Drop the good-object cache (used after deliberate corruption)."""
        self._known_good.clear()
        self.packs.invalidate()

    # ---- write path -----------------------------------------------------
    def flush_packs(self) -> str | None:
        """Publish any pending write-once segment (safe no-op if none)."""
        writer = self._writer
        self._writer = None
        if writer is None:
            return None
        return writer.close()

    def abort_pending(self) -> None:
        writer = self._writer
        self._writer = None
        if writer is not None:
            writer.abort()

    def start_writer(self) -> PackStore.Writer:
        """Open a write-once segment explicitly (used by archive prewrite)."""
        if self._writer is None:
            self._writer = self.packs.writer(self.fsync)
        return self._writer

    def put_streamed(self, object_id: bytes, data: bytes) -> bool:
        """Append an object to the open segment without re-hashing it.

        Callers that already know the id (an archive hashing source blocks
        before it builds the manifests) use this to avoid reading a packed
        object back while its segment is still being written.
        """
        if self.exists(object_id):
            return False
        if not data:
            raise ValueError("refusing to store an empty object")
        self.start_writer().add(object_id, data)
        self._known_good.add(object_id)
        return True

    def exists(self, object_id: bytes) -> bool:
        if self._writer is not None and self._writer.has(object_id):
            return True
        if self.packs.lookup(object_id) is not None:
            return True
        return self._path(object_id).is_file()

    def put(self, data: bytes) -> bytes:
        """Store *data*; return its content id.  Idempotent and atomic.

        Everything newly written goes into the open segment, so a 4 KiB
        payload costs its bytes rather than a whole allocation unit.  Loose
        files from older repositories are still read, never written.
        """
        object_id = digest(data)
        if self.exists(object_id):
            return object_id
        if not data:
            raise ValueError("refusing to store an empty object")
        self.put_streamed(object_id, data)
        return object_id

    def get(self, object_id: bytes, verify: bool = True) -> bytes:
        """Read an object, verifying its checksum by default."""
        data = self._read_packed(object_id)
        if data is None:
            data = self._read_loose(object_id)
        if data is None:
            raise MissingObject(object_id.hex())
        self.read_bytes += len(data)
        if verify and object_id not in self._known_good:
            if digest(data) != object_id:
                raise ObjectCorrupt(object_id.hex())
            self._known_good.add(object_id)
        return data

    def _read_packed(self, object_id: bytes) -> bytes | None:
        if self._writer is not None:
            data = self._writer.read(object_id)
            if data is not None:
                return data
        hit = self.packs.lookup(object_id)
        if hit is None:
            return None
        name, offset, length = hit
        try:
            return self.packs.read(name, offset, length)
        except (FileNotFoundError, ValueError):
            # GC may have replaced the segment between lookup and read; it
            # publishes the replacement before unlinking the old one, so one
            # retry always resolves it.
            self.packs.invalidate()
            hit = self.packs.lookup(object_id)
            if hit is None:
                return None
            name, offset, length = hit
            try:
                return self.packs.read(name, offset, length)
            except (FileNotFoundError, ValueError):
                return None

    def _read_loose(self, object_id: bytes) -> bytes | None:
        path = self._path(object_id)
        try:
            fh = open(path, "rb")
        except FileNotFoundError:
            return None
        try:
            return fh.read()
        finally:
            fh.close()

    # ---- deletion / maintenance -------------------------------------------
    def flip_packed_byte(self, object_id: bytes) -> None:
        """Flip one payload byte in place (deliberate corruption, tests only)."""
        hit = self.packs.lookup(object_id)
        if hit is None:
            path = self._path(object_id)
            data = bytearray(path.read_bytes())
            data[0] ^= 0xFF
            path.write_bytes(bytes(data))
        else:
            name, offset, _length = hit
            path = self.packs.dir / f"seg-{name}.pack"
            with open(path, "r+b") as fh:
                fh.seek(offset)
                byte = fh.read(1)
                fh.seek(offset)
                fh.write(bytes([byte[0] ^ 0xFF]))
        self._known_good.discard(object_id)
        self.packs.invalidate()

    def delete(self, object_id: bytes) -> bool:
        """Remove one object (loose file or by rewriting its segment)."""
        if self._path(object_id).is_file():
            try:
                os.unlink(self._path(object_id))
            except FileNotFoundError:
                return False
            self._known_good.discard(object_id)
            try:
                self._path(object_id).parent.rmdir()
            except OSError:
                pass
            self.packs.invalidate()
            return True
        hit = self.packs.lookup(object_id)
        if hit is None:
            return False
        self._rewrite_segment_without(hit[0], object_id)
        return True

    def _rewrite_segment_without(self, name: str, skip: bytes) -> None:
        table = self.packs._load_index(name)
        keep = {oid: table[oid] for oid in table if oid != skip}
        if keep:
            writer = self.packs.writer(self.fsync)
            try:
                for oid, (off, length) in keep.items():
                    writer.add(oid, self.packs.read(name, off, length))
                writer.close()
            except BaseException:
                writer.abort()
                raise
        self._known_good.discard(skip)
        # Remove the old segment now that its replacement is published.
        for suffix in (".pack", ".idx", ".closed"):
            try:
                (self.packs.dir / f"seg-{name}{suffix}").unlink()
            except FileNotFoundError:
                pass
        self.packs.invalidate()

    def compact(self, live_ids: set[bytes], on_stage=None) -> None:
        """Rewrite the whole store so only *live_ids* remain, in one segment.

        The replacement segment is fully published (fsynced data + index +
        closed marker) before any old segment or loose file is removed, so a
        crash at any point leaves every live object either packed twice or
        still on disk — never lost.
        """
        self.flush_packs()
        before = list(self.all_ids())
        live = [oid for oid in before if oid in live_ids]
        writer = self.packs.writer(self.fsync)
        try:
            for oid in sorted(live):
                data = self.get(oid)
                writer.add(oid, data)
            new_name = writer.close()
            if on_stage is not None:
                # Replacement segment is fully published (fsynced) but nothing
                # has been deleted yet: a crash here leaves duplicates only.
                on_stage()
        except BaseException:
            writer.abort()
            raise
        keep_segments = {new_name} if new_name else set()
        self.packs.delete_segments_except(keep_segments)
        # Loose objects are now inside the new segment (live ones) or dead.
        for oid in before:
            path = self._path(oid)
            try:
                os.unlink(path)
            except FileNotFoundError:
                continue
            try:
                path.parent.rmdir()
            except OSError:
                pass
            self._known_good.discard(oid)
        self.packs.invalidate()

    def drop_dead_segments(self, live_ids: set[bytes]) -> None:
        """Cheap GC: delete segments that contain no live object at all."""
        for name in self.packs.segment_names():
            table = self.packs._load_index(name)
            if table and not any(oid in live_ids for oid in table):
                for suffix in (".pack", ".idx", ".closed"):
                    try:
                        (self.packs.dir / f"seg-{name}{suffix}").unlink()
                    except FileNotFoundError:
                        pass
        self.packs.invalidate()

    # ---- enumeration -------------------------------------------------------
    def all_ids(self):
        seen: set[bytes] = set()
        if self._writer is not None:
            for oid in self._writer.entries:
                if oid not in seen:
                    seen.add(oid)
                    yield oid
        for oid in self.packs.ids():
            if oid not in seen:
                seen.add(oid)
                yield oid
        for shard in sorted(self.objects_dir.iterdir()):
            if not shard.is_dir():
                continue
            for f in sorted(shard.iterdir()):
                if f.is_file():
                    oid = bytes.fromhex(shard.name + f.name)
                    if oid not in seen:
                        seen.add(oid)
                        yield oid

    def count(self) -> int:
        return sum(1 for _ in self.all_ids())

    def total_bytes(self) -> int:
        """Apparent payload bytes, independent of storage shape.

        Only objects that are actually reachable-by-address count: a byte
        range in a segment that a later compaction duplicated is not part of
        the logical store.
        """
        ids = set(self.all_ids())
        total = sum(
            self.packs.bytes_for(oid) for oid in ids
        )
        if self._writer is not None:
            total += self._writer.nbytes
        for shard in self.objects_dir.iterdir():
            if shard.is_dir():
                for f in shard.iterdir():
                    if f.is_file():
                        total += f.stat().st_size
        return total
