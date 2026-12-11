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
from dataclasses import dataclass, field, replace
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
        """Pin exactly the objects a restore of *root_id* will read.

        Delta chains are resolved the same way the restore itself resolves
        them, so a block that an ancestor manifest once referenced but a
        later change superseded is *not* pinned: restoring this version can
        never read it.  Missing/corrupt objects are not fatal here — the
        restore phase reports the affected paths; we fall back to structural
        pinning for whatever could not be resolved.
        """
        pending: list[bytes] = []
        seen: set[bytes] = set()

        def flush() -> None:
            if pending:
                self._pin_traversal(op_id, pending)
                pending.clear()

        def add(oid: bytes | None) -> None:
            if oid is not None and oid not in seen:
                seen.add(oid)
                pending.append(oid)
                if len(pending) >= 256:
                    flush()

        def walk_tree(tree_id: bytes) -> None:
            add(tree_id)
            try:
                tree = codecs.decode(self.store.get(tree_id))
            except (MissingObject, ObjectCorrupt, ValueError):
                self._pin_graph_structural(op_id, tree_id)
                return
            if not isinstance(tree, TreeManifest):
                return
            for e in tree.entries:
                if e.ref is None:
                    continue
                if e.kind == KIND_DIR:
                    walk_tree(e.ref)
                elif e.kind == KIND_FILE:
                    walk_file(e.ref)

        def walk_file(head_id: bytes) -> None:
            if head_id in seen:
                return
            self._pin_file_graph(head_id, add)

        walk_tree(root_id)
        flush()

    def _pin_file_graph(self, head_id: bytes, add) -> None:
        """Pin one file head: every manifest on its delta chain plus the
        *resolved* block ids the restore will actually read.

        A block superseded by a later delta change is never pinned, because
        restoring this version can never read it.  The chain is decoded in a
        single pass (each object read exactly once) and the final block list
        is folded from the in-memory manifests, so pinning costs no extra
        object-store reads.  On any unreadable object the whole subtree is
        pinned structurally instead, so GC cannot remove something the
        (failing) restore might still touch.
        """
        chain: list[tuple[bytes, object]] = []
        cur_id = head_id
        try:
            while True:
                manifest = codecs.decode(self.store.get(cur_id))
                if isinstance(manifest, FileManifest):
                    chain.append((cur_id, manifest))
                    break
                if isinstance(manifest, DeltaManifest):
                    chain.append((cur_id, manifest))
                    cur_id = manifest.parent
                    continue
                # Unexpected manifest type: conservatively pin everything.
                self._pin_graph_structural(op_id=None, root_id=head_id,
                                           sink=add)
                return
        except (MissingObject, ObjectCorrupt, ValueError):
            self._pin_graph_structural(op_id=None, root_id=head_id, sink=add)
            return

        # Fold the chain (tail = full manifest first) entirely in memory.
        full = chain[-1][1]
        nblocks = (full.size + full.block_size - 1) // full.block_size
        blocks: list[bytes | None] = [None] * nblocks
        present = _present_block_map(full.extents, nblocks)
        it = iter(full.blocks)
        for i, flag in enumerate(present):
            if flag:
                blocks[i] = next(it)
        for _id, delta in reversed(chain[:-1]):
            for index, new_id in delta.changes:
                blocks[index] = new_id

        for cid, _manifest in chain:
            add(cid)
        for bid in blocks:
            add(bid)

    def _pin_graph_structural(self, op_id, root_id: bytes, sink=None) -> None:
        """Pin every object structurally reachable from *root_id*.

        Used as the conservative fallback when a manifest in the version
        graph cannot be read: over-pinning is safe (GC only reclaims less),
        while under-pinning could delete a payload the restore still needs.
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
            if sink is not None:
                sink(oid)
            else:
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
                queue.extend(manifest.blocks)
            elif isinstance(manifest, DeltaManifest):
                queue.append(manifest.parent)
                queue.extend(b for _, b in manifest.changes if b is not None)
            if sink is None and len(pending) >= 256:
                self._pin_traversal(op_id, pending)
                pending.clear()
        if sink is None:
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

    # ---- garbage collection -------------------------------------------
    def _compact_version(
        self,
        version_id: int,
        root_id: bytes,
        compacted_files: dict[bytes, bytes],
        gc_pins: list[bytes],
    ) -> bytes:
        """Rewrite one version so every file head is a self-contained
        full manifest (no delta parents).

        New objects are written to the store, pinned by the GC operation and
        immediately made reachable from the version row, so an interruption
        between compaction and the deletion sweep cannot orphan them.
        """
        new_root = self._compact_tree(root_id, compacted_files, gc_pins)
        if new_root != root_id:
            self.index.update_version_root(version_id, new_root)
        return new_root

    def _compact_tree(
        self,
        tree_id: bytes,
        compacted_files: dict[bytes, bytes],
        gc_pins: list[bytes],
    ) -> bytes:
        tree = codecs.decode(self.store.get(tree_id))
        changed = False
        new_entries: list[TreeEntry] = []
        for e in tree.entries:
            if e.kind == KIND_DIR and e.ref is not None:
                new_ref = self._compact_tree(e.ref, compacted_files, gc_pins)
                if new_ref != e.ref:
                    changed = True
                    e = replace(e, ref=new_ref)
            elif e.kind == KIND_FILE and e.ref is not None:
                new_ref = self._compact_file(e.ref, compacted_files, gc_pins)
                if new_ref != e.ref:
                    changed = True
                    e = replace(e, ref=new_ref)
            new_entries.append(e)
        if not changed:
            return tree_id
        new_id = self.store.put(TreeManifest(new_entries).encode())
        gc_pins.append(new_id)
        return new_id

    def _compact_file(
        self,
        head_id: bytes,
        compacted_files: dict[bytes, bytes],
        gc_pins: list[bytes],
    ) -> bytes:
        cached = compacted_files.get(head_id)
        if cached is not None:
            return cached
        head = codecs.decode(self.store.get(head_id))
        if isinstance(head, FileManifest):
            # Already self-contained: nothing to rewrite.
            compacted_files[head_id] = head_id
            return head_id
        if not isinstance(head, DeltaManifest):
            compacted_files[head_id] = head_id
            return head_id
        blocks, extents, size, block_size = self._materialize(head)
        full = FileManifest(
            size=size,
            mode=head.mode,
            mtime_ns=head.mtime_ns,
            block_size=block_size,
            extents=extents,
            blocks=[b for b in blocks if b is not None],
        )
        new_id = self.store.put(full.encode())
        compacted_files[head_id] = new_id
        # Pinned by the GC op; the version's root-closure traversal also
        # reaches the new manifest and every block it references.
        gc_pins.append(new_id)
        return new_id

    def gc(self) -> GCResult:
        res = GCResult()
        res.removed_stale_ops = self.reap_stale_ops()
        op_id = self.index.register_op("gc")
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        try:
            # Objects the GC itself writes while compacting are pinned too.
            gc_pins: list[bytes] = []

            # Delta-chain compaction.  A version deletion marks this as due:
            # surviving versions can otherwise chain into manifests whose
            # payload blocks belong only to deleted versions, making them
            # unreclaimable.  Rewriting their heads as full manifests breaks
            # those chains before reachability analysis.
            if self.index.compaction_due():
                versions = self.index.list_versions()
                compacted_files: dict[bytes, bytes] = {}
                for row in versions:
                    self._maybe_pause()
                    self._compact_version(
                        row.id, row.root_id, compacted_files, gc_pins,
                    )
                self.index.clear_compaction_due()
            if gc_pins:
                self.index.pin_objects(op_id, gc_pins)

            # Two distinct kinds of GC roots:
            #   * operation pins are an explicit, *complete* enumeration of
            #     every object an in-flight op will read, so each pinned id is
            #     kept but treated as a terminal root — its references are not
            #     derived here (precise restore pinning omits blocks that a
            #     delta superseded, which the pinning op can never read);
            #   * version roots are traversed with full graph closure so every
            #     object a retained version can reach is kept.
            pinned = set(self.index.all_pinned_ids())
            live: set[bytes] = set(pinned)

            queue: list[tuple[bytes, str]] = []
            for row in self.index.list_versions():
                queue.append((row.root_id, "tree"))

            # ``traversed`` marks version-reachable nodes whose outgoing
            # references have already been enumerated.  A pinned object that
            # is also version-reachable is still traversed (the retained
            # version's closure must be complete); a pinned object that no
            # retained version reaches stays a terminal root.
            traversed: set[bytes] = set()
            while queue:
                self._maybe_pause()
                oid, kind = queue.pop()
                if oid in traversed:
                    continue
                traversed.add(oid)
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
