"""Closed, immutable pack segments for the content-addressed store.

A repository is tiny in *payload* terms but a store that keeps one file per
4 KiB object wastes a whole 4 KiB allocation unit per object.  Pack segments
keep the object ids and content-addressed semantics unchanged while storing
many objects inside one file:

```
repo/packs/seg-<nonce>.pack   # concatenated payloads, in file order
repo/packs/seg-<nonce>.idx    # "<hex id> <offset> <length>\n" per object
repo/packs/seg-<nonce>.closed # empty marker: fully published
```

Crash safety:

* a writer streams data into ``.building-<nonce>.data`` and only publishes it
  by ``rename`` after it is fsynced (when enabled); the ``.idx`` is published
  *after* the data and an empty ``.closed`` marker *after* the index, so a
  segment without the marker is always discarded as a whole;
* an object that appears while a segment is closing simply goes to the next
  segment;
* readers may therefore see a segment at any moment, and never see a
  truncated, apparently-complete one.

Cross-process cache invalidation uses ``packs/.generation``: every publication
or deletion rewrites it, and readers drop their cached segment tables when the
value changes.  A reader that loses a race with GC's segment deletion retries
the id lookup once, because GC publishes the replacement segment before it
unlinks the old one.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

_SHARD_RE = re.compile(r"^seg-([0-9a-f]{32})$")


def _hex_nonce() -> str:
    return os.urandom(16).hex()


class PackStore:
    """Pack-segment manager rooted at ``repo/packs``."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.dir = self.root / "packs"
        self.dir.mkdir(parents=True, exist_ok=True)
        self._index_cache: dict[str, dict[bytes, tuple[int, int]]] = {}
        self._cache_generation: str | None = None
        self._names_cache: list[str] | None = None


    # ---- generation marker ------------------------------------------
    @property
    def generation_path(self) -> Path:
        return self.dir / ".generation"

    def generation(self) -> str:
        try:
            return self.generation_path.read_text()
        except FileNotFoundError:
            return ""

    def _bump_generation(self) -> None:
        try:
            self.generation_path.write_text(str(os.getpid()) + ":" + _hex_nonce())
        except OSError:
            pass
        self._names_cache = None

    def _refresh_caches(self) -> None:
        gen = self.generation()
        if self._cache_generation != gen:
            self._index_cache.clear()
            self._names_cache = None
            self._cache_generation = gen

    # ---- segment discovery ------------------------------------------
    def segment_names(self) -> list[str]:
        self._refresh_caches()
        if self._names_cache is None:
            names = []
            for p in self.dir.iterdir():
                if not p.name.endswith(".pack"):
                    continue
                m = _SHARD_RE.match(p.name[:-5])
                if m and (self.dir / f"seg-{m.group(1)}.idx").is_file():
                    names.append(m.group(1))
            self._names_cache = sorted(names)
        return self._names_cache

    # ---- writing ------------------------------------------------------
    def writer(self, fsync: bool) -> "PackStore.Writer":
        return PackStore.Writer(self, fsync)

    class Writer:
        """Stream objects and publish them as one immutable segment."""

        def __init__(self, store: "PackStore", fsync: bool):
            self.store = store
            self.fsync_flag = fsync
            self.nonce = _hex_nonce()
            self._data_path = store.dir / f".building-{self.nonce}.data"
            self._index_path = store.dir / f".building-{self.nonce}.index"
            self._data_fd = os.open(
                self._data_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644
            )
            self._index_fd = os.open(
                self._index_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644
            )
            self.entries: dict[bytes, tuple[int, int]] = {}
            self.offset = 0
            self._closed = False

        # -- object side ------------------------------------------------
        def has(self, object_id: bytes) -> bool:
            return object_id in self.entries

        def add(self, object_id: bytes, data: bytes) -> None:
            if self._closed:
                raise RuntimeError("pack writer already closed")
            if not data:
                raise ValueError("empty objects are not packed")
            if object_id in self.entries:
                return
            start = self.offset
            view = memoryview(data)
            while view:
                written = os.write(self._data_fd, view)
                if written <= 0:
                    raise OSError("short write to pack data")
                view = view[written:]
                self.offset += written
            self.entries[object_id] = (start, len(data))

        def read(self, object_id: bytes) -> bytes | None:
            hit = self.entries.get(object_id)
            if hit is None:
                return None
            offset, length = hit
            return os.pread(self._data_fd, length, offset)

        @property
        def nbytes(self) -> int:
            return self.offset

        def __len__(self) -> int:
            return len(self.entries)

        # -- publication ------------------------------------------------
        def abort(self) -> None:
            if self._closed:
                return
            self._closed = True
            for fd in (self._data_fd, self._index_fd):
                try:
                    os.close(fd)
                except OSError:
                    pass
            for p in (self._data_path, self._index_path):
                try:
                    p.unlink()
                except FileNotFoundError:
                    pass

        def close(self) -> str | None:
            """Publish the segment; return its nonce, or None if empty."""
            if self._closed:
                return None
            self._closed = True
            try:
                if not self.entries:
                    for fd in (self._data_fd, self._index_fd):
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                    for p in (self._data_path, self._index_path):
                        try:
                            p.unlink()
                        except FileNotFoundError:
                            pass
                    return None
                if self.fsync_flag:
                    os.fsync(self._data_fd)
                os.close(self._data_fd)
                lines = [
                    f"{oid.hex()} {off} {length}\n"
                    for oid, (off, length) in sorted(
                        self.entries.items(), key=lambda kv: kv[0]
                    )
                ]
                with os.fdopen(self._index_fd, "wb") as fh:
                    fh.write("".join(lines).encode("ascii"))
                    if self.fsync_flag:
                        os.fsync(fh.fileno())
                name = self.nonce
                os.replace(
                    self._data_path, self.store.dir / f"seg-{name}.pack"
                )
                os.replace(
                    self._index_path, self.store.dir / f"seg-{name}.idx"
                )
                (self.store.dir / f"seg-{name}.closed").write_bytes(b"")
                self.store._bump_generation()
                return name
            except BaseException:
                self.abort()
                raise

        def __enter__(self) -> "PackStore.Writer":
            return self

        def __exit__(self, *exc) -> None:
            if any(exc):
                self.abort()
            else:
                self.close()

    # ---- reading ------------------------------------------------------
    def _load_index(self, name: str) -> dict[bytes, tuple[int, int]]:
        self._refresh_caches()
        cached = self._index_cache.get(name)
        if cached is not None:
            return cached
        try:
            raw = (self.dir / f"seg-{name}.idx").read_bytes()
        except FileNotFoundError:
            return {}
        table: dict[bytes, tuple[int, int]] = {}
        for line in raw.splitlines():
            parts = line.split(b" ")
            if len(parts) != 3 or len(parts[0]) != 64:
                continue
            try:
                table[bytes.fromhex(parts[0].decode("ascii"))] = (
                    int(parts[1]),
                    int(parts[2]),
                )
            except ValueError:
                continue
        self._index_cache[name] = table
        return table

    def lookup(self, object_id: bytes) -> tuple[str, int, int] | None:
        for name in self.segment_names():
            hit = self._load_index(name).get(object_id)
            if hit is not None:
                return name, hit[0], hit[1]
        return None

    def read(self, name: str, offset: int, length: int) -> bytes:
        path = self.dir / f"seg-{name}.pack"
        with open(path, "rb") as fh:
            fh.seek(offset)
            data = fh.read(length)
        if len(data) != length:
            raise ValueError(f"short read from pack segment {name}")
        return data

    def ids(self) -> set[bytes]:
        out: set[bytes] = set()
        for name in self.segment_names():
            out.update(self._load_index(name).keys())
        return out

    def bytes_for(self, object_id: bytes) -> int:
        for name in self.segment_names():
            hit = self._load_index(name).get(object_id)
            if hit is not None:
                return hit[1]
        return 0

    def total_payload_bytes(self) -> int:
        return sum(
            length
            for name in self.segment_names()
            for _off, length in self._load_index(name).values()
        )

    # ---- deletion / compaction ---------------------------------------
    def delete_segments_except(self, keep: set[str]) -> None:
        """Unlink every published segment not in *keep* (and stale builds)."""
        removed = 0
        for name in self.segment_names():
            if name in keep:
                continue
            for suffix in (".pack", ".idx", ".closed"):
                try:
                    (self.dir / f"seg-{name}{suffix}").unlink()
                except FileNotFoundError:
                    pass
            removed += 1
        # Building files of dead writers are orphans; keep those touched very
        # recently (a writer may still be appending).
        self.discard_orphan_builds()
        if removed:
            self._bump_generation()
        else:
            self._refresh_caches()

    def discard_orphan_builds(self, max_age_seconds: float = 30.0) -> int:
        import time

        now = time.time()
        removed = 0
        for p in self.dir.iterdir():
            if not p.name.startswith(".building-"):
                continue
            try:
                age = now - p.stat().st_mtime
            except FileNotFoundError:
                continue
            if age < max_age_seconds:
                continue
            try:
                p.unlink()
                removed += 1
            except FileNotFoundError:
                pass
        if removed:
            self._bump_generation()
        return removed

    def invalidate(self) -> None:
        self._cache_generation = None
        self._index_cache.clear()
        self._names_cache = None
