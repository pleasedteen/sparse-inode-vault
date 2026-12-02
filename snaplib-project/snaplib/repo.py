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
import tempfile
import threading
import time
import uuid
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
from .object_store import MissingObject, ObjectCorrupt, ObjectStore
from . import sparse

BLOCK_SIZE = 4096
HEARTBEAT_INTERVAL = 2.0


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


@dataclass
class InspectionFinding:
    """One missing/corrupt object and every (version, path) it affects."""

    object_id: str
    status: str  # "missing" or "corrupt"
    affected: list[tuple[int, str]] = field(default_factory=list)


@dataclass
class InspectionReport:
    run_id: str
    status: str
    version_ids: list[int]
    total_objects: int = 0
    checked_objects: int = 0
    findings: list[InspectionFinding] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.findings


# Object check status strings persisted in inspection_objects.
_INSPECT_OK = "ok"
_INSPECT_MISSING = "missing"
_INSPECT_CORRUPT = "corrupt"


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
        # Per-object delay inside an inspection's check loop, used by the
        # interruption tests to park the run mid-batch deterministically.
        self._inspect_block_delay = 0.0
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
            prev_map = self._previous_file_map()
            hard_inodes = self._scan_hard_inodes(source)
            # Probe the *source* filesystem: holes are read from there.
            seek_ok = sparse.seek_supported(source)
            root_id = self._archive_tree(
                source, Path(""), op_id, prev_map, pending_pins,
                {}, {}, hard_inodes, seek_ok,
            )
            self._flush_pins(op_id, pending_pins)
            version_id = self.index.insert_version(root_id, note)
            self.index.pin_one(op_id, root_id)
            self.index.checkpoint()
            return version_id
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
        latest = self.index.latest_version_id()
        if latest is None:
            return {}
        row = self.index.get_version(latest)
        out: dict[str, bytes] = {}
        self._collect_file_paths(row.root_id, Path(""), out)
        return out

    def _collect_file_paths(self, tree_id: bytes, rel: Path, out: dict) -> None:
        tree: TreeManifest = codecs.decode(self.store.get(tree_id))
        for e in tree.entries:
            p = rel / e.name
            if e.kind == KIND_DIR:
                self._collect_file_paths(e.ref, p, out)
            elif e.kind == KIND_FILE and e.link_group is None:
                # Only primaries are deltas; hard-linked members reuse ids.
                out[str(p)] = e.ref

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
                    inode_primary, file_ids, hard_inodes, seek_ok,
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
                        seek_ok,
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
                stored_blocks.append(self._put(data, op_id, pending))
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
        return self._put(manifest.encode(), op_id, pending)

    def _maybe_make_delta(
        self,
        current: FileManifest,
        prev_id: bytes,
        op_id: str,
        pending: list[bytes],
    ) -> bytes | None:
        try:
            head = codecs.decode(self.store.get(prev_id))
        except (MissingObject, ObjectCorrupt, ValueError):
            return None
        parent_blocks, parent_extents, parent_size, parent_bs = self._materialize(
            head
        )
        if parent_bs != current.block_size or parent_size != current.size:
            return None
        present = _present_block_map(current.extents, len(parent_blocks))
        current_iter = iter(current.blocks)
        changes: list[tuple[int, bytes | None]] = []
        same = True
        for i, is_present in enumerate(present):
            new_id = next(current_iter) if is_present else None
            old_id = parent_blocks[i]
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
            parent_obj = codecs.decode(self.store.get(head.parent))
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
            # Pin the root and verify the version atomically, so a concurrent
            # delete either loses the race or wins it fully.
            with self.index._lock:
                self.index._conn.execute("BEGIN IMMEDIATE")
                try:
                    vid = self._resolve_version(version_id)
                    row = self.index.get_version(vid)
                    root_id = row.root_id
                    self.index._conn.execute(
                        "INSERT OR IGNORE INTO op_objects(op_id, object_id)"
                        " VALUES(?, ?)",
                        (op_id, root_id),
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

            if target.exists():
                if not target.is_dir() or any(target.iterdir()):
                    raise RestoreFailed(
                        f"restore target must be a new or empty directory: {target}"
                    )
            else:
                target.mkdir(parents=True)

            result = RestoreResult(version_id=vid)
            affected_by_object: dict[bytes, list[str]] = {}
            created_dirs: list[Path] = [target]
            # Hard-link group (repo-relative primary path) -> member paths.
            link_groups: dict[str, list[str]] = {}

            # Phase 1: walk the whole version and pin every object the
            # restore will need *before* any pause point.  A concurrent GC can
            # therefore never remove an object this in-flight restore uses.
            self._pin_version_graph(op_id, root_id)

            # Phase 2: materialize files (this part honors pause signals).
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

    def _pin_version_graph(self, op_id: str, root_id: bytes) -> None:
        """Pin every object reachable from a version root (no pause points).

        Missing/corrupt objects are not fatal here: the restore phase reports
        the affected paths.  Only reachable, readable objects get pinned.
        """
        seen: set[bytes] = set()
        pending: list[bytes] = []
        queue: list[bytes] = [root_id]
        while queue:
            oid = queue.pop()
            if oid in seen:
                continue
            seen.add(oid)
            try:
                data = self.store.get(oid)
            except (MissingObject, ObjectCorrupt):
                continue
            pending.append(oid)
            try:
                manifest = codecs.decode(data)
            except ValueError:
                continue  # raw block: terminal
            if isinstance(manifest, TreeManifest):
                for e in manifest.entries:
                    if e.ref is not None:
                        queue.append(e.ref)
            elif isinstance(manifest, FileManifest):
                pending.extend(manifest.blocks)
            elif isinstance(manifest, DeltaManifest):
                queue.append(manifest.parent)
                pending.extend(b for _, b in manifest.changes if b is not None)
            if len(pending) >= 256:
                self._pin_traversal(op_id, pending)
                pending.clear()
        self._pin_traversal(op_id, pending)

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

    # ---- payload inspection -------------------------------------------
    def inspect(self, run_id: str | None = None, note: str = "") -> InspectionReport:
        """Run (or resume) a payload inspection and return its full report.

        A fresh inspection first snapshots the currently complete versions,
        which *locks the retained set*: later deletions remove the version
        row but the inspection keeps diagnosing that snapshot.  Results are
        persisted per object, so a process killed with SIGKILL can be
        reopened and resumed with the same run id; objects whose result is
        already recorded are skipped.

        While the inspection runs it pins every object still to be checked,
        protecting them from GC; each persisted result releases that
        object's pin, so objects already checked (and used nowhere else)
        become reclaimable before the inspection finishes.
        """
        op_id = self.index.register_op("inspect", note)
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        try:
            if run_id is None:
                run_id = self._start_inspection(op_id, note)
            else:
                row = self.index.get_inspection(run_id)
                if row is None:
                    raise SnapshotError(
                        f"inspection {run_id} does not exist"
                    )
                if row["status"] == "completed":
                    return self.inspection_report(run_id)
            self._enumerate_inspection_refs(op_id, run_id)
            self._check_inspection_objects(op_id, run_id)
            self.index.set_inspection_status(run_id, "completed")
            self.index.checkpoint()
            return self.inspection_report(run_id)
        finally:
            hb.stop()
            hb.join(timeout=5)
            self.index.finish_op(op_id)

    def _start_inspection(self, op_id: str, note: str) -> str:
        """Lock the set of currently complete versions into a new run."""
        rows = self.index.list_versions()
        if not rows:
            raise SnapshotError("cannot inspect: repository has no versions")
        run_id = uuid.uuid4().hex
        self.index.create_inspection(run_id, note=note)
        self.index.add_inspection_versions(
            (run_id, r.id, r.root_id, r.note) for r in rows
        )
        # The roots themselves are GC roots of the inspection graph.
        self.index.pin_objects(op_id, [r.root_id for r in rows])
        return run_id

    def _inspect_pause(self) -> None:
        """Pause point for the check phase.

        Enumeration runs without pausing so that, whenever this method
        parks the inspection, the *entire* referenced graph is already
        persisted in ``inspection_refs`` and pinned in ``op_objects``.
        In the check phase every still-pending object was pinned upfront,
        and each persisted result batch releases its pins, so a concurrent
        GC can reclaim only objects already checked and used nowhere else.
        """
        self._maybe_pause()

    def _enumerate_inspection_refs(self, op_id: str, run_id: str) -> None:
        """Walk every locked version and persist (object, path) edges.

        The walk is crash-tolerant: missing/corrupt manifests are recorded
        as refs anyway (their later check produces the finding), and the
        whole graph is pinned so a concurrent GC cannot reclaim a
        still-to-be-checked object.  Re-running after a kill only adds
        missing rows; already-checked objects lose their pin again.
        """
        ref_rows: list[tuple] = []
        pin_batch: list[bytes] = []

        def flush() -> None:
            if ref_rows:
                self.index.add_inspection_refs(ref_rows)
                ref_rows.clear()
            if pin_batch:
                self.index.pin_objects(op_id, pin_batch)
                pin_batch.clear()

        already_checked = self.index.checked_inspection_ids(run_id)
        for vrow in self.index.list_inspection_versions(run_id):
            vid = int(vrow["version_id"])
            root_id = bytes(vrow["root_id"])
            self._inspect_walk_tree(
                op_id, root_id, Path(""), vid, run_id, ref_rows, pin_batch,
                already_checked,
            )
            flush()

    def _inspect_walk_tree(
        self,
        op_id: str,
        tree_id: bytes,
        rel: Path,
        vid: int,
        run_id: str,
        ref_rows: list[tuple],
        pin_batch: list[bytes],
        already_checked: set[bytes],
    ) -> None:
        rel_str = str(rel) or "."
        ref_rows.append((run_id, vid, tree_id, rel_str))
        if tree_id not in already_checked:
            pin_batch.append(tree_id)
        try:
            tree = codecs.decode(self.store.get(tree_id))
        except (MissingObject, ObjectCorrupt, ValueError):
            # Unreadable directory manifest: nothing below is reachable;
            # the tree object's own check records the finding.
            return
        for e in tree.entries:
            if e.ref is None:
                continue  # symlink: target is inlined, no payload object
            rel_path = rel / e.name
            if e.kind == KIND_DIR:
                self._inspect_walk_tree(
                    op_id, e.ref, rel_path, vid, run_id, ref_rows, pin_batch,
                    already_checked,
                )
            elif e.kind == KIND_FILE:
                self._inspect_walk_file(
                    op_id, e.ref, rel_path, vid, run_id, ref_rows, pin_batch,
                    already_checked,
                )
            # Batch thresholds only flush refs/pins; enumeration itself has
            # no pause point so the whole graph is pinned before any check-
            # phase pause can let GC run.
            if len(ref_rows) >= 256 or len(pin_batch) >= 256:
                if ref_rows:
                    self.index.add_inspection_refs(ref_rows)
                    ref_rows.clear()
                if pin_batch:
                    self.index.pin_objects(op_id, pin_batch)
                    pin_batch.clear()

    def _inspect_walk_file(
        self,
        op_id: str,
        head_id: bytes,
        rel: Path,
        vid: int,
        run_id: str,
        ref_rows: list[tuple],
        pin_batch: list[bytes],
        already_checked: set[bytes],
    ) -> None:
        """Follow a full/delta manifest chain, recording every object id."""
        rel_str = str(rel)
        seen: set[bytes] = set()
        queue: list[bytes] = [head_id]
        while queue:
            oid = queue.pop()
            if oid in seen:
                continue
            seen.add(oid)
            ref_rows.append((run_id, vid, oid, rel_str))
            if oid not in already_checked:
                pin_batch.append(oid)
            if len(ref_rows) >= 256 or len(pin_batch) >= 256:
                if ref_rows:
                    self.index.add_inspection_refs(ref_rows)
                    ref_rows.clear()
                if pin_batch:
                    self.index.pin_objects(op_id, pin_batch)
                    pin_batch.clear()
            try:
                manifest = codecs.decode(self.store.get(oid))
            except (MissingObject, ObjectCorrupt, ValueError):
                continue  # this object's check will produce the finding
            if isinstance(manifest, FileManifest):
                for bid in manifest.blocks:
                    ref_rows.append((run_id, vid, bid, rel_str))
                    if bid not in already_checked:
                        pin_batch.append(bid)
            elif isinstance(manifest, DeltaManifest):
                queue.append(manifest.parent)
                for _, bid in manifest.changes:
                    if bid is not None:
                        ref_rows.append((run_id, vid, bid, rel_str))
                        if bid not in already_checked:
                            pin_batch.append(bid)
            # Tree manifests never appear in a file chain.

    def _check_inspection_objects(self, op_id: str, run_id: str) -> None:
        """Verify every referenced object exactly once; release pins as we go."""
        all_ids = self.index.all_inspection_ref_ids(run_id)
        done = self.index.checked_inspection_ids(run_id)
        # A resumed run must re-protect objects whose result was lost with
        # the killed process's pins.
        pending = sorted(all_ids - done)
        if pending:
            for i in range(0, len(pending), 256):
                self.index.pin_objects(op_id, pending[i : i + 256])
        batch: list[tuple[bytes, str]] = []
        checked_batch: list[bytes] = []
        BATCH = 16
        for oid in pending:
            # Test hook to slow the loop; the object is still pinned from
            # the upfront pinning, so parking here cannot let GC take it.
            if self._inspect_block_delay > 0:
                time.sleep(self._inspect_block_delay)
            try:
                self.store.get(oid)
                status = _INSPECT_OK
            except MissingObject:
                status = _INSPECT_MISSING
            except ObjectCorrupt:
                status = _INSPECT_CORRUPT
            batch.append((oid, status))
            checked_batch.append(oid)
            if len(batch) >= BATCH:
                self._persist_inspection_batch(
                    op_id, run_id, batch, checked_batch
                )
                batch.clear()
                checked_batch.clear()
                # Pause only after this batch's results are persisted and
                # its pins released.  Every object still in ``pending`` was
                # pinned upfront and remains pinned, so a concurrent GC can
                # reclaim only objects already checked and used nowhere
                # else; a block parked here but still referenced by a live
                # version stays reachable through that version's root.
                self._inspect_pause()
        if batch:
            self._persist_inspection_batch(
                op_id, run_id, batch, checked_batch
            )

    def _persist_inspection_batch(
        self,
        op_id: str,
        run_id: str,
        batch: list[tuple[bytes, str]],
        checked_batch: list[bytes],
    ) -> None:
        """Persist results first, then release the pins for these objects."""
        self.index.add_inspection_results(run_id, batch)
        self.index.unpin_objects(op_id, checked_batch)

    def inspection_report(self, run_id: str) -> InspectionReport:
        row = self.index.get_inspection(run_id)
        if row is None:
            raise SnapshotError(f"inspection {run_id} does not exist")
        version_ids = [
            int(r["version_id"])
            for r in self.index.list_inspection_versions(run_id)
        ]
        total = len(self.index.all_inspection_ref_ids(run_id))
        checked = len(self.index.checked_inspection_ids(run_id))
        grouped: dict[bytes, InspectionFinding] = {}
        for f in self.index.inspection_findings(run_id):
            oid = bytes(f["object_id"])
            finding = grouped.get(oid)
            if finding is None:
                finding = InspectionFinding(
                    object_id=oid.hex(), status=f["status"]
                )
                grouped[oid] = finding
            finding.affected.append((int(f["version_id"]), f["rel_path"]))
        findings = sorted(grouped.values(), key=lambda x: x.object_id)
        for f in findings:
            f.affected.sort()
        return InspectionReport(
            run_id=run_id,
            status=row["status"],
            version_ids=version_ids,
            total_objects=total,
            checked_objects=checked,
            findings=findings,
        )

    # ---- garbage collection -------------------------------------------
    def gc(self) -> GCResult:
        res = GCResult()
        res.removed_stale_ops = self.reap_stale_ops()
        op_id = self.index.register_op("gc")
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        try:
            # ``live`` is the protection set (version-reachable objects plus
            # every live op pin); ``visited`` only deduplicates the graph
            # traversal.  They must stay separate: a pinned object still has
            # to be *walked* so its children become reachable, otherwise a
            # partially-pinned graph (e.g. an inspection that releases pins
            # block by block) would orphan objects a retained version uses.
            live: set[bytes] = set(self.index.all_pinned_ids())
            visited: set[bytes] = set()
            queue: list[tuple[bytes, str]] = []
            for row in self.index.list_versions():
                queue.append((row.root_id, "tree"))
            # Pinned objects have no statically known type; classify on read.
            for oid in list(live):
                queue.append((oid, "unknown"))

            while queue:
                self._maybe_pause()
                oid, kind = queue.pop()
                if oid in visited:
                    continue
                visited.add(oid)
                live.add(oid)
                if kind == "block":
                    continue
                try:
                    data = self.store.get(oid)
                except MissingObject as exc:
                    raise GCFailed(
                        f"reachable object missing, aborting GC: {exc}"
                    ) from None
                except ObjectCorrupt as exc:
                    raise GCFailed(
                        f"reachable object corrupt, aborting GC: {exc}"
                    ) from None
                self._enqueue_manifest(data, oid, queue, kind)

            res.live_objects_before = self.store.count()
            for oid in self.store.all_ids():
                self._maybe_pause()
                if oid in live:
                    continue
                path = self.store._path(oid)
                try:
                    size = path.stat().st_size
                except FileNotFoundError:
                    continue
                if self.store.delete(oid):
                    res.reclaimed_objects += 1
                    res.reclaimed_bytes += size
            res.live_objects_after = self.store.count()
            self._cleanup_orphan_tmp()
            self.index.checkpoint()
            return res
        finally:
            hb.stop()
            hb.join(timeout=5)
            self.index.finish_op(op_id)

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
