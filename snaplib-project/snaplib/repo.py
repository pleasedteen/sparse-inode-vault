"""High-level snapshot repository: archive, list, restore, delete, GC.

Concurrency model
-----------------
* Every archive / restore / GC run registers a row in ``ops`` and a daemon
  thread refreshes its heartbeat every couple of seconds.
* Objects a run needs are pinned in ``op_objects``.  Garbage collection treats
  live (heart-beating) operations as GC roots, so a *paused* archive or
  restore still protects exactly the objects it needs, while everything
  belonging only to deleted versions can be reclaimed in parallel.
* Deleting a version only removes its row: it disappears from listings and
  can no longer be restored, but an already-running restore keeps the whole
  old version alive through its pins and completes normally.
* A force-killed process stops heartbeating; after ``liveness_seconds`` its
  operation is considered dead, its pins are ignored, and GC reclaims
  unreachable content.  Uncommitted archives never created a version row, so
  only complete versions are ever visible after reopening.
"""

from __future__ import annotations

import fcntl
import os
import sqlite3
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import codecs
from .codecs import (
    DeltaManifest,
    Extent,
    FileManifest,
    KIND_DIR,
    KIND_FILE,
    KIND_SYMLINK,
    TreeEntry,
    TreeManifest,
)
from .errors import (
    CorruptRepository,
    GCFailed,
    RestoreFailed,
    SnapshotError,
    VersionNotFound,
)
from .index import Index
from .object_store import MissingObject, ObjectCorrupt, ObjectStore, digest
from . import sparse

BLOCK_SIZE = 4096
HEARTBEAT_INTERVAL = 2.0


class _RebaseError(Exception):
    """Internal: a retained version's content could not be re-based."""


# --------------------------------------------------------------------------
# Result types
# --------------------------------------------------------------------------
@dataclass
class VersionInfo:
    id: int
    created_at: float
    note: str


@dataclass
class RestoreResult:
    version_id: int
    restored: list[str] = field(default_factory=list)
    """Repo-relative paths of files fully present in the target directory."""
    affected: list[str] = field(default_factory=list)
    """Repo-relative paths whose payload was missing or corrupt."""

    @property
    def ok(self) -> bool:
        return not self.affected


@dataclass
class GCResult:
    reclaimed_objects: int = 0
    reclaimed_bytes: int = 0
    removed_stale_ops: int = 0
    live_objects_before: int = 0
    live_objects_after: int = 0


class FilePauseEvent:
    """Cross-process pause signal: presence of a marker file means "paused".

    The archive/restore loop blocks on the marker while the heartbeat thread
    keeps the operation alive, which is exactly the state the interruption and
    concurrent-GC tests need.
    """

    def __init__(self, marker: str | os.PathLike):
        self.marker = Path(marker)

    def is_set(self) -> bool:
        return self.marker.exists()

    def set(self) -> None:
        self.marker.touch()

    def clear(self) -> None:
        try:
            self.marker.unlink()
        except FileNotFoundError:
            pass

    def wait(self, poll: float = 0.1) -> None:
        while self.marker.exists():
            time.sleep(poll)


class _Heartbeat(threading.Thread):
    def __init__(self, index: Index, op_id: str):
        super().__init__(name=f"hb-{op_id[:8]}", daemon=True)
        self._index = index
        self._op_id = op_id
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()

    def run(self) -> None:
        while not self._stop_event.wait(HEARTBEAT_INTERVAL):
            try:
                self._index.heartbeat(self._op_id)
            except KeyError:
                return


def _present_block_map(extents: list[Extent], nblocks: int) -> bytearray:
    present = bytearray(nblocks)
    for ex in extents:
        first = ex.start // BLOCK_SIZE
        last = (ex.start + ex.length + BLOCK_SIZE - 1) // BLOCK_SIZE
        for i in range(first, min(last, nblocks)):
            present[i] = 1
    return present


# --------------------------------------------------------------------------
# Repository
# --------------------------------------------------------------------------
class Repo:
    def __init__(
        self,
        path: str | os.PathLike,
        liveness_seconds: float = 30.0,
        fsync: bool = True,
        pause_event=None,
        pause_marker: str | os.PathLike | None = None,
    ):
        self.root = Path(path).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.root / "lock"
        self._lock_fh = open(self._lock_path, "a+")
        # Shared flock: several processes may open the repo; SQLite serializes
        # the actual writes.  The lock mainly pins the repository directory.
        fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_SH)
        self.store = ObjectStore(self.root, fsync=fsync)
        self.index = Index(self.root / "index.db", liveness_seconds=liveness_seconds)
        if pause_event is not None:
            self.pause_event = pause_event
        elif pause_marker is not None:
            self.pause_event = FilePauseEvent(pause_marker)
        else:
            self.pause_event = None

    # ---- lifecycle -----------------------------------------------------
    def close(self) -> None:
        try:
            self.index.close()
        finally:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
            self._lock_fh.close()

    def __enter__(self) -> "Repo":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _maybe_pause(self) -> None:
        if self.pause_event is not None and self.pause_event.is_set():
            # Block until released; the heartbeat thread keeps us alive.
            self.pause_event.wait()

    def _pause_archive(
        self, op_id: str, pending_pins: list[bytes]
    ) -> None:
        """Pause point for archive that protects objects already written."""
        if self.pause_event is None or not self.pause_event.is_set():
            return
        self._flush_pins(op_id, pending_pins)
        self.pause_event.wait()

    def reap_stale_ops(self) -> int:
        """Drop rows of operations whose heartbeat has expired."""
        stale = self.index.stale_op_ids()
        if not stale:
            return 0
        with self.index._lock:
            self.index._conn.execute("BEGIN IMMEDIATE")
            try:
                for op_id in stale:
                    self.index._conn.execute(
                        "DELETE FROM op_objects WHERE op_id=?", (op_id,)
                    )
                    self.index._conn.execute("DELETE FROM ops WHERE op_id=?", (op_id,))
                self.index._conn.execute("COMMIT")
            except BaseException:
                if self.index._conn.in_transaction:
                    self.index._conn.execute("ROLLBACK")
                raise
        return len(stale)

    # ---- archive -------------------------------------------------------
    def archive(self, source_dir: str | os.PathLike, note: str = "") -> int:
        source = Path(source_dir).resolve()
        if not source.is_dir():
            raise SnapshotError(f"source is not a directory: {source}")
        op_id = self.index.register_op("archive", note)
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        pending_pins: list[bytes] = []
        try:
            # Put the large immutable payload blocks on disk *before* taking
            # the version transaction, then let the tiny delta manifests use
            # them.  Only the manifests need the write holding the old root
            # ids valid; a concurrent restore of an older version keeps its
            # deleted parents alive through its pins.
            prev_root, prev_map, _prev_ids = self._previous_root_and_map()
            hard_inodes = self._scan_hard_inodes(source)
            # Probe the *source* filesystem: holes are read from there.
            seek_ok = sparse.seek_supported(source)
            self.store.start_writer()
            self._prewrite_blocks(
                source, Path(""), prev_map, op_id, pending_pins, seek_ok, {},
            )
            self.store.flush_packs()
            self._flush_pins(op_id, pending_pins)

            root_id = self._archive_tree(
                source, Path(""), op_id, prev_map, pending_pins,
                {}, {}, hard_inodes, seek_ok, prev_root,
            )
            self._flush_pins(op_id, pending_pins)
            # Publish the write-once segment *before* the version row so a
            # reader either sees the whole version or no version at all.
            self.store.flush_packs()
            version_id = self.index.insert_version(root_id, note)
            self.index.pin_one(op_id, root_id)
            self.index.checkpoint()
            return version_id
        except BaseException:
            # Publish whatever the failed archive already streamed so pins
            # (removed right after by finish_op) never dangle at an object
            # that is not on disk.  Those partial objects are simply garbage
            # for the next GC.
            # Publish what the failed archive streamed so its pins never
            # dangle at an object that is not on disk; these partial objects
            # are unreachable garbage for the next GC (which also discards
            # abandoned ``.building-*`` files).
            try:
                self.store.flush_packs()
            except OSError:
                self.store.abort_pending()
            raise
        finally:
            hb.stop()
            hb.join(timeout=5)
            self.index.finish_op(op_id)

    def _scan_hard_inodes(self, root: Path) -> set[tuple[int, int]]:
        """Return (st_dev, st_ino) keys of files with multiple hard links."""
        seen: set[tuple[int, int]] = set()
        hard: set[tuple[int, int]] = set()
        for dirpath, dirnames, filenames in os.walk(root):
            for name in filenames:
                p = Path(dirpath) / name
                if p.is_symlink():
                    continue
                key = (p.stat().st_dev, p.stat().st_ino)
                if key in seen:
                    hard.add(key)
                seen.add(key)
        return hard

    def _flush_pins(self, op_id: str, pending: list[bytes]) -> None:
        if pending:
            self.index.pin_objects(op_id, pending)
            pending.clear()

    def _put(self, data: bytes, op_id: str, pending: list[bytes]) -> bytes:
        oid = self.store.put(data)
        pending.append(oid)
        if len(pending) >= 128:
            self._flush_pins(op_id, pending)
        return oid

    def _previous_file_map(self) -> dict[str, bytes]:
        """Relative path -> file-manifest object id for the latest version."""
        _root, files, _ids = self._previous_root_and_map()
        return files

    def _previous_root_and_map(
        self,
    ) -> tuple[bytes | None, dict[str, bytes], set[bytes]]:
        latest = self.index.latest_version_id()
        if latest is None:
            return None, {}, set()
        row = self.index.get_version(latest)
        out: dict[str, bytes] = {}
        ids: set[bytes] = set()
        self._collect_file_paths(row.root_id, Path(""), out, ids)
        return row.root_id, out, ids

    def _collect_all_ids(self, root_id: bytes) -> set[bytes]:
        """All ids reachable from *root_id*, best effort."""
        out: set[bytes] = set()
        _collect_object_ids(self.store, root_id, out)
        return out

    def _collect_file_paths(
        self, tree_id: bytes, rel: Path, out: dict, ids: set[bytes]
    ) -> None:
        ids.add(tree_id)
        tree: TreeManifest = codecs.decode(self.store.get(tree_id))
        for e in tree.entries:
            p = rel / e.name
            if e.kind == KIND_DIR:
                self._collect_file_paths(e.ref, p, out, ids)
            elif e.kind == KIND_FILE and e.link_group is None:
                # Only primaries are deltas; hard-linked members reuse ids.
                out[str(p)] = e.ref
                ids.add(e.ref)

    def _manifest_for(self, object_id: bytes):
        try:
            return codecs.decode(self.store.get(object_id))
        except (MissingObject, ObjectCorrupt, ValueError):
            return None

    def _manifest_blocks(
        self, manifest_id: bytes, depth: int = 0
    ) -> list[bytes | None] | None:
        """Resolve a manifest chain to per-block ids (None = hole)."""
        if depth > 64:
            return None
        head = self._manifest_for(manifest_id)
        if head is None:
            return None
        try:
            blocks, _extents, _size, _bs = self._materialize(head)
        except (MissingObject, ObjectCorrupt, ValueError, CorruptRepository):
            return None
        return blocks

    def _prewrite_blocks(
        self,
        dir_path: Path,
        rel: Path,
        prev_map: dict[str, bytes],
        op_id: str,
        pending: list[bytes],
        seek_ok: bool,
        inode_primary: dict[tuple[int, int], bool],
    ) -> None:
        """Stream changed payload blocks before their manifests refer to them.

        A packed object is streamed straight into the pending segment and is
        not read back until the segment is published, so the large blocks
        must reach the store before ``_archive_tree`` builds the manifests
        that delta against them.
        """
        with os.scandir(dir_path) as it:
            children = sorted(it, key=lambda d: d.name)
        for child in children:
            if child.is_symlink():
                continue
            st = child.stat(follow_symlinks=False)
            full = dir_path / child.name
            if child.is_dir(follow_symlinks=False):
                self._prewrite_blocks(
                    full, rel / child.name, prev_map,
                    op_id, pending, seek_ok, inode_primary,
                )
                continue
            if not child.is_file(follow_symlinks=False):
                continue
            key = (st.st_dev, st.st_ino)
            if key in inode_primary:
                continue  # hard-link member: its content is stored with the primary
            inode_primary[key] = True
            prev_id = prev_map.get(str(rel / child.name))
            prev_blocks = (
                self._manifest_blocks(prev_id) if prev_id is not None else None
            )
            fd = os.open(full, os.O_RDONLY)
            try:
                extents = sparse.scan_extents(fd, st.st_size, seek_ok)
                nblocks = (st.st_size + BLOCK_SIZE - 1) // BLOCK_SIZE
                present = _present_block_map(extents, nblocks)
                for i, flag in enumerate(present):
                    if not flag:
                        continue
                    offset = i * BLOCK_SIZE
                    length = min(BLOCK_SIZE, st.st_size - offset)
                    data = os.pread(fd, length, offset)
                    oid = digest(data)
                    if (
                        prev_blocks is not None
                        and i < len(prev_blocks)
                        and prev_blocks[i] == oid
                    ):
                        continue  # unchanged page: the delta reuses it
                    if self.store.exists(oid):
                        continue
                    self.store.put_streamed(oid, data)
                    pending.append(oid)
                    if len(pending) >= 256:
                        self._flush_pins(op_id, pending)
            finally:
                os.close(fd)

    def _archive_tree(
        self,
        dir_path: Path,
        rel: Path,
        op_id: str,
        prev_map: dict[str, bytes],
        pending: list[bytes],
        inode_primary: dict[tuple[int, int], str],
        file_ids: dict[str, bytes],
        hard_inodes: set[tuple[int, int]],
        seek_ok: bool,
        prev_root: bytes | None = None,
    ) -> bytes:
        entries: list[TreeEntry] = []
        with os.scandir(dir_path) as it:
            children = sorted(it, key=lambda d: d.name)
        for child in children:
            name = child.name
            full = dir_path / name
            st = child.stat(follow_symlinks=False)
            rel_str = str(rel / name)
            if child.is_symlink():
                entries.append(
                    TreeEntry(
                        name=name,
                        kind=KIND_SYMLINK,
                        mode=st.st_mode & 0o7777,
                        ref=None,
                        link_target=os.readlink(full),
                    )
                )
                continue
            if child.is_dir(follow_symlinks=False):
                self._pause_archive(op_id, pending)
                sub_id = self._archive_tree(
                    full, rel / name, op_id, prev_map, pending,
                    inode_primary, file_ids, hard_inodes, seek_ok, prev_root,
                )
                entries.append(TreeEntry(name, KIND_DIR, st.st_mode & 0o7777, sub_id))
                continue
            if child.is_file(follow_symlinks=False):
                key = (st.st_dev, st.st_ino)
                if key in inode_primary:
                    # Hard link: reuse the primary entry's manifest verbatim,
                    # no bytes or manifest objects are stored a second time.
                    group_rel = inode_primary[key]
                    file_id = file_ids[group_rel]
                else:
                    file_id = self._archive_file(
                        full, st, rel_str, prev_map, op_id, pending, None,
                        seek_ok, prev_root,
                    )
                    file_ids[rel_str] = file_id
                    inode_primary[key] = rel_str
                    group_rel = rel_str
                # Only inodes with multiple names participate in a group.
                link_group = group_rel if key in hard_inodes else None
                entries.append(
                    TreeEntry(
                        name=name,
                        kind=KIND_FILE,
                        mode=st.st_mode & 0o7777,
                        ref=file_id,
                        link_group=link_group,
                    )
                )
                continue
            raise SnapshotError(f"unsupported file type in source: {full}")
        tree = TreeManifest(entries)
        return self._put(tree.encode(), op_id, pending)

    def _archive_file(
        self,
        full: Path,
        st: os.stat_result,
        rel_str: str,
        prev_map: dict[str, bytes],
        op_id: str,
        pending: list[bytes],
        link_group: str | None,
        seek_ok: bool,
        prev_root: bytes | None = None,
    ) -> bytes:
        self._pause_archive(op_id, pending)
        fd = os.open(full, os.O_RDONLY)
        try:
            extents = sparse.scan_extents(fd, st.st_size, seek_ok)
            nblocks = (st.st_size + BLOCK_SIZE - 1) // BLOCK_SIZE
            present = _present_block_map(extents, nblocks)
            stored_blocks: list[bytes] = []
            for i in range(nblocks):
                if not present[i]:
                    continue
                offset = i * BLOCK_SIZE
                length = min(BLOCK_SIZE, st.st_size - offset)
                data = os.pread(fd, length, offset)
                oid = digest(data)
                # The block itself was streamed by _prewrite_blocks (or is
                # already retained).  Never write it a second time: the
                # packed store is write-once while a segment is open.
                stored_blocks.append(oid)
        finally:
            os.close(fd)

        manifest = FileManifest(
            size=st.st_size,
            mode=st.st_mode & 0xFFFF,
            mtime_ns=st.st_mtime_ns,
            block_size=BLOCK_SIZE,
            extents=extents,
            blocks=stored_blocks,
        )
        prev_id = prev_map.get(rel_str)
        if prev_id is not None and link_group is None:
            delta_id = self._maybe_make_delta(
                manifest, prev_id, op_id, pending
            )
            if delta_id is not None:
                return delta_id
            # The parent chain may have been compacted away by a GC that ran
            # before this archive while the old version stayed retained.  A
            # full manifest of *only* the changed blocks would then be
            # unreachable-by-composition; rebase those blocks onto the
            # retained root's version of the file instead, so every retained
            # version remains independently restorable.
            relinked = self._relink_manifest(
                manifest, rel_str, prev_root, op_id, pending
            )
            if relinked is not None:
                return relinked
        return self._put(manifest.encode(), op_id, pending)

    def _relink_manifest(
        self,
        current: FileManifest,
        rel_str: str,
        prev_root: bytes | None,
        op_id: str,
        pending: list[bytes],
    ) -> bytes | None:
        if prev_root is None:
            return None
        retained_id = _find_file_ref(self.store, prev_root, rel_str)
        if retained_id is None:
            return None
        return self._maybe_make_delta(current, retained_id, op_id, pending)

    def _maybe_make_delta(
        self,
        current: FileManifest,
        prev_id: bytes,
        op_id: str,
        pending: list[bytes],
        require_size: bool = True,
    ) -> bytes | None:
        try:
            head = codecs.decode(self.store.get(prev_id))
        except (MissingObject, ObjectCorrupt, ValueError):
            return None
        try:
            parent_blocks, parent_extents, parent_size, parent_bs = self._materialize(
                head
            )
        except (MissingObject, ObjectCorrupt, ValueError, CorruptRepository):
            return None
        if parent_bs != current.block_size:
            return None
        if require_size and parent_size != current.size:
            return None
        nblocks = (current.size + current.block_size - 1) // current.block_size
        present = _present_block_map(current.extents, nblocks)
        current_iter = iter(current.blocks)
        changes: list[tuple[int, bytes | None]] = []
        same = True
        for i, is_present in enumerate(present):
            new_id = next(current_iter) if is_present else None
            old_id = parent_blocks[i] if i < len(parent_blocks) else None
            if is_present:
                if old_id != new_id:
                    changes.append((i, new_id))
                    same = False
            elif old_id is not None:
                changes.append((i, None))
                same = False
        if same:
            # Byte-identical file: reuse the previous manifest object.
            return prev_id
        # The overwrite-only case keeps the hole layout untouched.
        same_extents = [
            (e.start, e.length) for e in current.extents
        ] == [(e.start, e.length) for e in parent_extents]
        delta = DeltaManifest(
            size=current.size,
            mode=current.mode,
            mtime_ns=current.mtime_ns,
            block_size=current.block_size,
            parent=prev_id,
            extents=None if same_extents else current.extents,
            changes=changes,
        )
        return self._put(delta.encode(), op_id, pending)

    def _materialize(
        self, head
    ) -> tuple[list[bytes | None], list[Extent], int, int]:
        """Walk a full/delta chain -> per-block ids, resolved extents, size."""
        if isinstance(head, FileManifest):
            nblocks = (
                head.size + head.block_size - 1
            ) // head.block_size
            present = _present_block_map(head.extents, nblocks)
            blocks: list[bytes | None] = [None] * nblocks
            it = iter(head.blocks)
            for i, flag in enumerate(present):
                if flag:
                    blocks[i] = next(it)
            return blocks, list(head.extents), head.size, head.block_size
        if isinstance(head, DeltaManifest):
            try:
                parent_obj = codecs.decode(self.store.get(head.parent))
            except (MissingObject, ObjectCorrupt, ValueError):
                # A GC may have compacted a deleted ancestor chain.  The
                # earlier state of the chain is represented as a hole and
                # then overwritten by the changes this delta records, which
                # yields exactly the target content for the retained version.
                blocks, parent_extents, size, bs = [], [], head.size, head.block_size
                parent_obj = None
            if parent_obj is None:
                changed = {}
                for index, new_id in head.changes:
                    changed[index] = new_id
                nblocks = (head.size + head.block_size - 1) // head.block_size
                blocks = [changed.get(i) for i in range(nblocks)]
                if head.extents is not None:
                    extents = list(head.extents)
                else:
                    extents = [
                        Extent(i * head.block_size,
                               min(head.block_size,
                                   head.size - i * head.block_size))
                        for i in range(nblocks) if blocks[i] is not None
                    ]
                return blocks, extents, head.size, head.block_size
            blocks, parent_extents, size, bs = self._materialize(parent_obj)
            if bs != head.block_size or size != head.size:
                raise CorruptRepository("delta chain size mismatch")
            for index, new_id in head.changes:
                if index >= len(blocks):
                    raise CorruptRepository("delta change out of range")
                blocks[index] = new_id
            extents = (
                list(head.extents)
                if head.extents is not None
                else parent_extents
            )
            return blocks, extents, head.size, head.block_size
        raise CorruptRepository("unknown file manifest type")

    # ---- listing / deletion -------------------------------------------
    def list_versions(self) -> list[VersionInfo]:
        return [
            VersionInfo(r.id, r.created_at, r.note)
            for r in self.index.list_versions()
        ]

    def delete_version(self, version_id: int) -> None:
        try:
            self.index.delete_version(int(version_id))
        except KeyError:
            raise VersionNotFound(f"version {version_id} does not exist") from None

    def _resolve_version(self, version_id: int | str) -> int:
        if isinstance(version_id, str) and version_id == "latest":
            vid = self.index.latest_version_id()
            if vid is None:
                raise VersionNotFound("repository has no versions")
            return vid
        vid = int(version_id)
        if self.index.get_version(vid) is None:
            raise VersionNotFound(f"version {vid} does not exist")
        return vid

    # ---- restore -------------------------------------------------------
    def restore(
        self, version_id: int | str, target_dir: str | os.PathLike
    ) -> RestoreResult:
        op_id = self.index.register_op("restore")
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        target = Path(target_dir).resolve()
        try:
            if target.exists():
                if not target.is_dir() or any(target.iterdir()):
                    raise RestoreFailed(
                        f"restore target must be a new or empty directory: {target}"
                    )
            else:
                target.mkdir(parents=True)

            # Traverse and pin every object of the version, then verify the
            # version row and commit the pins, all in one transaction.  Once
            # committed, no object this restore needs can be reclaimed, even
            # if a concurrent delete removes the version row right after.
            with self.index._lock:
                self.index._conn.execute("BEGIN IMMEDIATE")
                try:
                    vid = self._resolve_version(version_id)
                    row = self.index.get_version(vid)
                    root_id = row.root_id
                    graph = self._pin_version_graph(
                        op_id, root_id, inside_transaction=True
                    )
                    if graph:
                        self.index._conn.executemany(
                            "INSERT OR IGNORE INTO op_objects(op_id, object_id)"
                            " VALUES(?, ?)",
                            ((op_id, oid) for oid in graph),
                        )
                    self.index._conn.execute(
                        "UPDATE ops SET heartbeat=? WHERE op_id=?",
                        (time.time(), op_id),
                    )
                    self.index._conn.execute("COMMIT")
                except BaseException:
                    if self.index._conn.in_transaction:
                        self.index._conn.execute("ROLLBACK")
                    raise

            # No re-basing here: the restore pins the version's whole manifest
            # graph (including delta parents) atomically with the version
            # lookup, and GC treats those pins as roots.  A version deleted
            # mid-restore therefore keeps every object it needs alive.
            result = RestoreResult(version_id=vid)
            affected_by_object: dict[bytes, list[str]] = {}
            created_dirs: list[Path] = [target]
            # Hard-link group (repo-relative primary path) -> member paths.
            link_groups: dict[str, list[str]] = {}

            # Every needed object was pinned above, before this restore could
            # reach a pause point.
            # Phase 2: materialize files (this part honors pause signals).
            # The first pause happens only here: a restore whose target was
            # still empty when it started now holds complete pins, so an
            # interruption at "restore has begun" leaves a usable operation.
            self._restore_tree(
                root_id,
                target,
                Path(""),
                op_id,
                result,
                affected_by_object,
                created_dirs,
                link_groups,
                None,
            )

            # Materialize hard-link groups: restore the first member as a
            # real file, then link every other member to it, so all members
            # share one inode exactly as in the source tree.
            for group, members in link_groups.items():
                primary_rel, primary_entry, primary_bad = members[0]
                primary_dest = target / primary_rel
                if primary_bad is not None:
                    for rel_str, _entry, bad in members:
                        self._mark_affected(
                            bad, rel_str, affected_by_object, result
                        )
                    continue
                primary_dest.parent.mkdir(parents=True, exist_ok=True)
                self._restore_file(
                    primary_entry,
                    primary_dest,
                    primary_rel,
                    op_id,
                    result,
                    affected_by_object,
                )
                if not primary_dest.is_file():
                    # Primary payload was missing/corrupt: all members fail.
                    for rel_str, _entry, _bad in members[1:]:
                        if rel_str not in result.affected:
                            result.affected.append(rel_str)
                    continue
                for rel_str, _entry, _bad in members[1:]:
                    dest = target / rel_str
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        os.link(primary_dest, dest)
                        result.restored.append(rel_str)
                    except OSError as exc:
                        raise RestoreFailed(
                            f"hard link failed for {rel_str}: {exc}"
                        )

            result.restored.sort()
            result.affected = sorted(set(result.affected))
            if result.affected:
                # Remove directories that ended up empty (no recovered files).
                for d in sorted(created_dirs, reverse=True):
                    try:
                        d.rmdir()
                    except OSError:
                        pass
            return result
        finally:
            hb.stop()
            hb.join(timeout=5)
            self.index.finish_op(op_id)

    def _pin_traversal(self, op_id: str, object_ids: list[bytes]) -> None:
        live = [oid for oid in object_ids if oid is not None]
        if live:
            self.index.pin_objects(op_id, live)

    def _pin_version_graph(
        self, op_id: str, root_id: bytes, inside_transaction: bool = False
    ) -> set[bytes]:
        """Collect every object a restore of *root_id* will read.

        That is: every tree/delta/file manifest in the version (a restore
        resolves chains, so it reads the ancestors even when they no longer
        describe any surviving byte), plus the *final* payload blocks of each
        file.  Intermediate blocks superseded by later deltas are neither
        read nor pinned, so a restore of a version deleted mid-flight does
        not resurrect its old history.

        With ``inside_transaction=True`` the ids are only returned (the
        caller inserts them inside the version-lookup transaction, keeping
        the pin set atomic with "the version existed when we started").
        """
        pin: set[bytes] = set()
        queue: list[bytes] = [root_id]
        seen: set[bytes] = set()
        while queue:
            oid = queue.pop()
            if oid in seen:
                continue
            seen.add(oid)
            pin.add(oid)
            try:
                data = self.store.get(oid)
            except (MissingObject, ObjectCorrupt):
                continue
            try:
                manifest = codecs.decode(data)
            except ValueError:
                continue
            if isinstance(manifest, TreeManifest):
                for e in manifest.entries:
                    if e.ref is not None:
                        queue.append(e.ref)
            elif isinstance(manifest, FileManifest):
                pin.update(manifest.blocks)
            elif isinstance(manifest, DeltaManifest):
                queue.append(manifest.parent)
                # Do not pin this delta's change blocks: the final state is
                # resolved below so only surviving blocks are kept.
                head = manifest
                while isinstance(head, DeltaManifest):
                    nxt = head.parent
                    if nxt in seen:
                        break
                    seen.add(nxt)
                    pin.add(nxt)
                    try:
                        parent = codecs.decode(self.store.get(nxt))
                    except (MissingObject, ObjectCorrupt, ValueError):
                        break
                    head = parent
                try:
                    blocks, _extents, _size, _bs = self._materialize(manifest)
                except (MissingObject, ObjectCorrupt, ValueError, CorruptRepository):
                    pass
                else:
                    pin.update(b for b in blocks if b is not None)
        if not inside_transaction:
            self._pin_traversal(op_id, list(pin))
        return pin

    def _restore_tree(
        self,
        tree_id: bytes,
        target: Path,
        rel: Path,
        op_id: str,
        result: RestoreResult,
        affected_by_object: dict[bytes, list[str]],
        created_dirs: list[Path],
        link_groups: dict[str, list[str]],
        inherited_bad: bytes | None,
    ) -> None:
        self._maybe_pause()
        bad_reason = inherited_bad
        tree: TreeManifest | None = None
        if bad_reason is None:
            try:
                tree = codecs.decode(self.store.get(tree_id))
            except (MissingObject, ObjectCorrupt, ValueError):
                bad_reason = tree_id
        if tree is not None:
            self._pin_traversal(
                op_id, [e.ref for e in tree.entries if e.ref is not None]
            )
            entries = tree.entries
        else:
            # The tree itself is unreadable: this directory and everything
            # below it counts as affected.
            self._mark_affected(bad_reason, str(rel) or ".",
                                affected_by_object, result)
            entries = []

        for e in entries:
            rel_path = rel / e.name
            rel_str = str(rel_path)
            dest = target / rel_path
            if e.kind == KIND_DIR:
                if bad_reason is not None:
                    self._mark_affected(bad_reason, rel_str,
                                        affected_by_object, result)
                    continue
                dest.mkdir(parents=True, exist_ok=True)
                created_dirs.append(dest)
                self._restore_tree(
                    e.ref,
                    target,
                    rel_path,
                    op_id,
                    result,
                    affected_by_object,
                    created_dirs,
                    link_groups,
                    None,
                )
            elif e.kind == KIND_SYMLINK:
                if bad_reason is not None:
                    self._mark_affected(bad_reason, rel_str,
                                        affected_by_object, result)
                    continue
                os.symlink(e.link_target, dest)
                result.restored.append(rel_str)
            elif e.kind == KIND_FILE:
                if e.link_group is not None:
                    # Defer every member; the post-pass materializes the
                    # primary and hard-links the rest to it.
                    link_groups.setdefault(e.link_group, []).append(
                        (rel_str, e, bad_reason)
                    )
                    continue
                if bad_reason is not None:
                    self._mark_affected(bad_reason, rel_str,
                                        affected_by_object, result)
                    continue
                self._restore_file(
                    e, dest, rel_str, op_id, result, affected_by_object
                )

    def _restore_file(
        self,
        entry: TreeEntry,
        dest: Path,
        rel_str: str,
        op_id: str,
        result: RestoreResult,
        affected_by_object: dict[bytes, list[str]],
    ) -> None:
        self._maybe_pause()
        # Resolve the whole manifest chain first so every needed object is
        # pinned before any byte is written.
        try:
            head = codecs.decode(self.store.get(entry.ref))
            blocks, extents, size, bs = self._materialize(head)
        except (MissingObject, ObjectCorrupt, ValueError):
            self._mark_affected(entry.ref, rel_str, affected_by_object, result)
            return

        self._pin_traversal(op_id, [b for b in blocks if b is not None])

        fd, tmp_name = tempfile.mkstemp(prefix=".snap-restore-", dir=dest.parent)
        ok = False
        try:
            os.ftruncate(fd, size)
            present = _present_block_map(extents, len(blocks))
            try:
                for i, flag in enumerate(present):
                    if not flag:
                        continue
                    block_id = blocks[i]
                    block_start = i * bs
                    payload = self.store.get(block_id)
                    # Write only allocated byte ranges, preserving real holes
                    # even when extents are not block-aligned.
                    for ex in extents:
                        lo = max(block_start, ex.start)
                        hi = min(block_start + bs, ex.start + ex.length, size)
                        if lo < hi:
                            os.pwrite(
                                fd,
                                payload[lo - block_start : hi - block_start],
                                lo,
                            )
                os.fsync(fd)
                os.fchmod(fd, entry.mode & 0o7777)
            except (MissingObject, ObjectCorrupt) as exc:
                culprit = bytes.fromhex(exc.args[0])
                self._mark_affected(
                    culprit, rel_str, affected_by_object, result
                )
                os.close(fd)
                return
            except OSError as exc:
                # Environmental write failure (e.g. ENOSPC): not payload
                # corruption, so surface it instead of mislabelling the path.
                os.close(fd)
                raise RestoreFailed(
                    f"could not write {rel_str}: {exc}"
                ) from exc
            os.close(fd)
            os.replace(tmp_name, dest)
            ok = True
            result.restored.append(rel_str)
        finally:
            if not ok:
                try:
                    os.unlink(tmp_name)
                except FileNotFoundError:
                    pass

    def _mark_affected(
        self,
        object_id: bytes,
        rel_str: str,
        affected_by_object: dict[bytes, list[str]],
        result: RestoreResult,
    ) -> None:
        paths = affected_by_object.setdefault(object_id, [])
        paths.append(rel_str)
        if rel_str not in result.affected:
            result.affected.append(rel_str)

    # ---- garbage collection -------------------------------------------
    def _rebase_retained_versions(
        self, op_id: str
    ) -> tuple[list[bytes], set[bytes]]:
        """Re-root *every* retained version on full manifests for its target.

        A delta chain is a history of patches.  Once its intermediate
        versions are deleted, the surviving deltas describe only a fraction
        of the content, yet the blocks they superseded are still referenced
        by them.  Re-basing every retained version onto full manifests (one
        per file) makes the retained state exactly the reachable state: the
        blocks only a deleted version used become unreachable and the store
        shrinks to the retained target states plus whatever an in-flight
        operation pinned.  Re-based versions also restore without re-reading
        a chain, which keeps cold restore reads bounded.

        The rewrite is done in one transaction that also inserts the
        reachability set as pins for this operation; a crash can therefore
        never leave a half-rebased repository, and the pins make the very
        first compaction already safe.  Rollback (or a crash) reaps the
        newly packed copies on the next GC, never retained content.
        """
        pending_pins: list[bytes] = []

        def put(data: bytes) -> bytes:
            oid = self.store.put(data)
            pending_pins.append(oid)
            return oid

        versions = self.index.list_versions()
        if not versions:
            return [], set()
        base_pins = set(self.index.all_pinned_ids())

        new_roots: list[bytes] = []
        seen_roots: set[bytes] = set()
        for row in versions:
            if row.root_id in seen_roots:
                new_roots.append(row.root_id)
                continue
            try:
                root_id = self._rebase_tree(row.root_id, Path(""), put)
            except _RebaseError as exc:
                raise GCFailed(
                    "retained version content is unreadable, aborting GC: "
                    + str(exc)
                ) from None
            seen_roots.add(root_id)
            new_roots.append(root_id)

        # Reachability of the re-based roots plus every pinned root.
        live: set[bytes] = set()
        queue: list[tuple[bytes, str]] = []
        for root_id in new_roots:
            queue.append((root_id, "tree"))
        for oid in base_pins:
            queue.append((oid, "unknown"))
        while queue:
            oid, kind = queue.pop()
            if oid in live:
                continue
            live.add(oid)
            if kind == "block":
                continue
            try:
                data = self.store.get(oid)
            except (MissingObject, ObjectCorrupt) as exc:
                raise GCFailed(
                    f"reachable object unreadable during rebase: {exc}"
                ) from None
            self._enqueue_manifest(data, oid, queue, kind)
        live_pins = set(live)

        self.store.flush_packs()
        # Publish the manifests and the new roots together with this
        # operation's pins in a single transaction: a crash can never leave
        # the version table pointing at a manifest whose reachable set was
        # never pinned.
        with self.index._lock:
            self.index._conn.execute("BEGIN IMMEDIATE")
            try:
                self.index._conn.executemany(
                    "INSERT OR IGNORE INTO op_objects(op_id, object_id)"
                    " VALUES(?, ?)",
                    ((op_id, oid) for oid in live_pins),
                )
                for row, root_id in zip(versions, new_roots):
                    if root_id != row.root_id:
                        self.index._conn.execute(
                            "UPDATE versions SET root_id=? WHERE id=?",
                            (root_id, row.id),
                        )
                self.index._conn.execute(
                    "UPDATE ops SET heartbeat=? WHERE op_id=?",
                    (time.time(), op_id),
                )
                self.index._conn.execute("COMMIT")
            except BaseException:
                if self.index._conn.in_transaction:
                    self.index._conn.execute("ROLLBACK")
                raise
        return new_roots, live_pins

    def _rebase_tree(self, tree_id: bytes, rel: Path, put) -> bytes:
        """Emit a tree whose file entries are full manifests of their target."""
        tree: TreeManifest = codecs.decode(self.store.get(tree_id))
        entries: list[TreeEntry] = []
        for e in tree.entries:
            if e.kind == KIND_DIR:
                sub = self._rebase_tree(e.ref, rel / e.name, put)
                entries.append(
                    TreeEntry(e.name, KIND_DIR, e.mode, sub)
                )
            elif e.kind == KIND_FILE:
                try:
                    head = codecs.decode(self.store.get(e.ref))
                    blocks, extents, size, bs = self._materialize(head)
                except (MissingObject, ObjectCorrupt, ValueError) as exc:
                    raise _RebaseError(f"{rel / e.name}: {exc}") from None
                entries.append(
                    TreeEntry(
                        e.name,
                        KIND_FILE,
                        head.mode,
                        put(
                            FileManifest(
                                size=size,
                                mode=head.mode,
                                mtime_ns=head.mtime_ns,
                                block_size=bs,
                                extents=list(extents),
                                blocks=[b for b in blocks if b is not None],
                            ).encode()
                        ),
                        link_group=e.link_group,
                    )
                )
            else:
                entries.append(e)
        return put(TreeManifest(entries).encode())

    def gc(self) -> GCResult:
        res = GCResult()
        res.removed_stale_ops = self.reap_stale_ops()
        op_id = self.index.register_op("gc")
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        try:
            pinned = set(self.index.all_pinned_ids())
            # 1. Every retained version is re-based onto full manifests for
            #    its target state; the new roots are committed in one
            #    transaction together with the pins for this GC operation
            #    (see _rebase_retained_versions).  Delta history that only
            #    the deleted versions needed is therefore no longer
            #    reachable from any retained version.
            roots, _pins = self._rebase_retained_versions(op_id)
            # 2. Union of every retained version's new graph and everything
            #    in-flight operations pinned.  Restores pin exactly the
            #    manifests and the final payload blocks they read, so an
            #    operation on an already-deleted version survives while
            #    everything only reachable through *deleted* ancestors is
            #    collectable.  A pinned object that has since gone missing is
            #    not fatal: its restore reports those paths as affected.
            live: set[bytes] = set()
            queue: list[tuple[bytes, str]] = []
            for root_id in roots:
                queue.append((root_id, "tree"))
            for oid in pinned:
                queue.append((oid, "unknown"))
            while queue:
                self._maybe_pause()
                oid, kind = queue.pop()
                if oid in live:
                    continue
                live.add(oid)
                if kind == "block":
                    continue
                try:
                    data = self.store.get(oid)
                except (MissingObject, ObjectCorrupt):
                    continue
                self._enqueue_manifest(data, oid, queue, kind)

            res.live_objects_before = self.store.count()
            before_bytes = self.store.total_bytes()
            # Rewrite every live object into one immutable, fsynced segment
            # and only then unlink the old segments/loose files.  Segments
            # holding no live object are dropped first (cheap); compacting
            # squeezes the survivors into a single file so per-object file
            # overhead cannot accumulate across generations.
            self.store.drop_dead_segments(live)
            self.store.compact(live, on_stage=self._maybe_pause)
            res.live_objects_after = self.store.count()
            after_bytes = self.store.total_bytes()
            res.reclaimed_objects = max(
                0, res.live_objects_before - res.live_objects_after
            )
            res.reclaimed_bytes = max(0, before_bytes - after_bytes)
            self._cleanup_orphan_tmp()
            self.store.packs.discard_orphan_builds()

            return res
        finally:
            hb.stop()
            hb.join(timeout=5)
            self.index.finish_op(op_id)
            try:
                self.index.compact()
            except sqlite3.Error:
                pass

    def _cleanup_orphan_tmp(self) -> int:
        """Remove staging files left behind by force-killed runs.

        Every object write stages in ``tmp/obj-*`` and every restore uses
        ``.snap-restore-*`` in target dirs (outside the repo); only the
        former live here.  A file in ``tmp/`` can never be a live object, so
        unlinking it is always safe.
        """
        removed = 0
        tmp = self.store.tmp_dir
        for f in tmp.iterdir():
            if f.is_file() and f.name.startswith("obj-"):
                try:
                    f.unlink()
                    removed += 1
                except FileNotFoundError:
                    pass
        return removed

    def _enqueue_manifest(self, data: bytes, oid: bytes, queue, kind: str) -> None:
        try:
            manifest = codecs.decode(data)
        except ValueError:
            if kind == "unknown":
                # Pinned raw block: terminal node, nothing to follow.
                return
            raise CorruptRepository(f"manifest {oid.hex()} cannot be decoded")
        if isinstance(manifest, TreeManifest):
            for e in manifest.entries:
                if e.kind == KIND_DIR:
                    queue.append((e.ref, "tree"))
                elif e.kind == KIND_FILE:
                    queue.append((e.ref, "file"))
        elif isinstance(manifest, FileManifest):
            for bid in manifest.blocks:
                queue.append((bid, "block"))
        elif isinstance(manifest, DeltaManifest):
            queue.append((manifest.parent, "file"))
            for _, bid in manifest.changes:
                if bid is not None:
                    queue.append((bid, "block"))


def _collect_object_ids(store: ObjectStore, root_id: bytes, out: set[bytes]) -> None:
    """Add every object id reachable from *root_id* (read-only, best effort).

    Used to compute the share set before an archive.  Missing/corrupt nodes
    are skipped: they are not shareable, and the restore path reports them.
    """
    queue: list[tuple[bytes, str]] = [(root_id, "tree")]
    while queue:
        oid, kind = queue.pop()
        if oid in out:
            continue
        out.add(oid)
        if kind == "block":
            continue
        try:
            data = store.get(oid)
        except (MissingObject, ObjectCorrupt):
            continue
        try:
            manifest = codecs.decode(data)
        except ValueError:
            continue
        if isinstance(manifest, TreeManifest):
            for e in manifest.entries:
                if e.kind == KIND_DIR:
                    queue.append((e.ref, "tree"))
                elif e.kind == KIND_FILE:
                    queue.append((e.ref, "file"))
        elif isinstance(manifest, FileManifest):
            for bid in manifest.blocks:
                queue.append((bid, "block"))
        elif isinstance(manifest, DeltaManifest):
            queue.append((manifest.parent, "file"))
            for _, bid in manifest.changes:
                if bid is not None:
                    queue.append((bid, "block"))


def _find_file_ref(
    store: ObjectStore, root_id: bytes, rel_str: str
) -> bytes | None:
    """Return the manifest id of file *rel_str* in tree rooted at *root_id*."""
    parts = Path(rel_str).parts
    tree_id = root_id
    for depth, part in enumerate(parts):
        try:
            tree = codecs.decode(store.get(tree_id))
        except (MissingObject, ObjectCorrupt, ValueError):
            return None
        if not isinstance(tree, TreeManifest):
            return None
        found = None
        for e in tree.entries:
            if e.name == part:
                found = e
                break
        if found is None:
            return None
        if depth == len(parts) - 1:
            return found.ref if found.kind == KIND_FILE else None
        if found.kind != KIND_DIR:
            return None
        tree_id = found.ref
    return None
