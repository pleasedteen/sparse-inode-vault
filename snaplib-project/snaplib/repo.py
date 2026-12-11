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
# Pin records are stored as compact 32-byte-id batches.  Larger batches keep
# the number of SQLite/WAL transactions low during a large image archive while
# still bounding the in-memory pending list.
PIN_BATCH_LIMIT = 1024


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
    compacted_versions: int = 0
    compacted_file_heads: int = 0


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
                        "DELETE FROM op_pin_batches WHERE op_id=?", (op_id,)
                    )
                    self.index._conn.execute(
                        "DELETE FROM ops WHERE op_id=?", (op_id,)
                    )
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
        if len(pending) >= PIN_BATCH_LIMIT:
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

    # ---- delta-chain compaction for GC -------------------------------
    def _resolve_file_chain(self, head_id: bytes) -> dict:
        """Resolve a full/delta chain and retain its terminal full base.

        Unlike :meth:`_materialize`, this also returns the per-block ids of the
        terminal ``FileManifest`` so a chain can be collapsed into one cumulative
        delta against that stable base.
        """
        head = codecs.decode(self.store.get(head_id))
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
            return {
                "blocks": blocks,
                "extents": list(head.extents),
                "base_extents": list(head.extents),
                "base_blocks": blocks,
                "size": head.size,
                "block_size": head.block_size,
                "mode": head.mode,
                "mtime_ns": head.mtime_ns,
                "base_id": head_id,
            }
        if isinstance(head, DeltaManifest):
            parent = self._resolve_file_chain(head.parent)
            if parent["block_size"] != head.block_size or parent["size"] != head.size:
                raise CorruptRepository("delta chain size mismatch")
            blocks = list(parent["blocks"])
            for index, new_id in head.changes:
                if index >= len(blocks):
                    raise CorruptRepository("delta change out of range")
                blocks[index] = new_id
            extents = (
                list(head.extents)
                if head.extents is not None
                else parent["extents"]
            )
            return {
                "blocks": blocks,
                "extents": extents,
                "base_extents": parent["base_extents"],
                "base_blocks": parent["base_blocks"],
                "size": head.size,
                "block_size": head.block_size,
                "mode": head.mode,
                "mtime_ns": head.mtime_ns,
                "base_id": parent["base_id"],
            }
        raise CorruptRepository("unknown file manifest type")

    def _delta_chain_has_repeated_changes(self, head_id: bytes) -> bool:
        """Return True if one block index is rewritten by multiple chain deltas.

        Distinct-page delta chains (the ordinary incremental backup case) are
        already storage-efficient and must not be rewritten by GC.  Repeated
        overwrite of the same range creates obsolete intermediate generations;
        collapsing that chain lets GC reclaim their payloads and manifests.
        """
        counts: dict[int, int] = {}

        def walk(object_id: bytes) -> bool:
            manifest = codecs.decode(self.store.get(object_id))
            if isinstance(manifest, FileManifest):
                return False
            if not isinstance(manifest, DeltaManifest):
                raise CorruptRepository("unknown file manifest type")
            repeated = walk(manifest.parent)
            for index, _new_id in manifest.changes:
                counts[index] = counts.get(index, 0) + 1
                if counts[index] > 1:
                    repeated = True
            return repeated

        return walk(head_id)

    def _compact_file_head(self, head_id: bytes) -> tuple[bytes, bool]:
        """Return a compact head id for one repeatedly-overwritten file chain.

        A full manifest is already a stable base.  A chain with repeated block
        overwrites is collapsed to one cumulative delta whose parent is the
        terminal full manifest.  This removes intermediate generations while
        preserving the exact final block map and sparse layout.  Ordinary
        chains where each delta changes fresh pages are left intact.
        """
        head = codecs.decode(self.store.get(head_id))
        if isinstance(head, FileManifest):
            return head_id, False
        if not isinstance(head, DeltaManifest):
            raise CorruptRepository("unknown file manifest type")
        if not self._delta_chain_has_repeated_changes(head_id):
            return head_id, False

        state = self._resolve_file_chain(head_id)
        base_blocks = state["base_blocks"]
        changes: list[tuple[int, bytes | None]] = []
        for index, final_id in enumerate(state["blocks"]):
            if final_id != base_blocks[index]:
                changes.append((index, final_id))

        same_extents = [
            (e.start, e.length) for e in state["extents"]
        ] == [(e.start, e.length) for e in state["base_extents"]]
        if not changes and same_extents:
            # Content is identical to the terminal base; the tree entry still
            # carries the current mode for restoration.
            return state["base_id"], True

        compact = DeltaManifest(
            size=state["size"],
            mode=state["mode"],
            mtime_ns=state["mtime_ns"],
            block_size=state["block_size"],
            parent=state["base_id"],
            extents=None if same_extents else state["extents"],
            changes=changes,
        )
        return self.store.put(compact.encode()), True

    def _compact_tree(
        self, tree_id: bytes, file_id_map: dict[bytes, bytes], stats: list[int]
    ) -> bytes:
        """Rewrite a tree, replacing compacted file-head references."""
        tree = codecs.decode(self.store.get(tree_id))
        entries: list[TreeEntry] = []
        changed = False
        for entry in tree.entries:
            if entry.kind == KIND_DIR:
                new_ref = self._compact_tree(entry.ref, file_id_map, stats)
                if new_ref != entry.ref:
                    changed = True
                entries.append(replace(entry, ref=new_ref))
            elif entry.kind == KIND_FILE and entry.ref is not None:
                old_id = entry.ref
                new_id = file_id_map.get(old_id)
                if new_id is None:
                    new_id, was_delta = self._compact_file_head(old_id)
                    file_id_map[old_id] = new_id
                    if was_delta:
                        stats[1] += 1
                if new_id != old_id:
                    changed = True
                entries.append(replace(entry, ref=new_id))
            else:
                entries.append(entry)
        if not changed:
            return tree_id
        return self.store.put(TreeManifest(entries).encode())

    def _compact_version_chains(self, result: GCResult) -> None:
        """Compact committed version graphs before reachability analysis.

        Rewritten roots are committed in SQLite before the deletion pass.
        Objects still needed by a live paused operation remain in
        ``op_pin_batches`` and therefore stay in the GC live set.  A version
        whose graph is unreadable is left untouched; the normal GC traversal
        reports the missing reachable object.
        """
        stats = [0, 0]  # versions rewritten, file heads compacted
        for row in self.index.list_versions():
            try:
                new_root = self._compact_tree(row.root_id, {}, stats)
            except (MissingObject, ObjectCorrupt, ValueError, CorruptRepository):
                continue
            if new_root != row.root_id:
                self.index.update_version_root(row.id, new_root)
                stats[0] += 1
        result.compacted_versions += stats[0]
        result.compacted_file_heads += stats[1]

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
                        "INSERT INTO op_pin_batches(op_id, object_ids)"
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

    # ---- garbage collection -------------------------------------------
    def gc(self) -> GCResult:
        res = GCResult()
        res.removed_stale_ops = self.reap_stale_ops()
        op_id = self.index.register_op("gc")
        hb = _Heartbeat(self.index, op_id)
        hb.start()
        try:
            # Collapse long delta chains first so repeated overwrite
            # generations can become unreachable and be reclaimed below.
            self._compact_version_chains(res)
            live: set[bytes] = set(self.index.all_pinned_ids())
            queue: list[tuple[bytes, str]] = []
            for row in self.index.list_versions():
                queue.append((row.root_id, "tree"))
            # Pinned objects have no statically known type; classify on read.
            for oid in list(live):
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
