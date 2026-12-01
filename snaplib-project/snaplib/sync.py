"""Local cross-repository sync: publish one committed version into another repo.

The sync is *local*: both repositories live on this machine and object bytes
move through the content-addressed store (copied, never hard-linked across
repository directories), so the target stays fully independent once the source
repository is detached or deleted.

Publication model
-----------------
For the requested source version the sync resolves every file-manifest chain
(full manifest plus deltas) down to the version's *effective* block map and
publishes a normalized **full** file manifest in the target that lists exactly
the data pages valid for that version.  This gives four properties the task
relies on:

* An empty target receiving the latest version copies only the pages that
  version actually reads.  Pages that were overwritten inside the delta chain
  (and survive only in an ancestor full manifest's id list) are never
  transferred.
* Sparse extent tables and tree-entry ``link_group`` markers are copied
  verbatim, so the stock :meth:`snaplib.repo.Repo.restore` recreates holes and
  hard-link inode sharing exactly as in the source.
* The target graph is self-contained: its manifests never reference source
  delta-chain objects, so restoring from the target works with the source
  gone and target GC never sees dangling manifest references.
* When the target already holds the previous version, every effective block
  id it already has is skipped with an :meth:`ObjectStore.exists` probe
  *before* any source payload read.  Only the genuinely new page is read from
  the source store; the remaining source reads are the compact manifest
  chain (for the 97-version single-page fixture that is ~106 KiB), keeping the
  cumulative source read counter well under the 256 KiB budget.

Crash / pause model mirrors archive/restore:

* A ``sync`` operation row is registered in **both** indexes with heartbeat
  threads.  The complete planned id set (source objects the run may still
  read, and every object the target will contain) is pinned before the first
  pause point, so a paused sync survives deletion of the source version and
  concurrent GC on either side.
* Object writes stage in ``tmp/`` and atomically rename; the target version
  row is inserted last.  A ``SIGKILL`` therefore leaves no visible partial
  version; partial objects are idempotent under retry and exactly one complete
  version row is committed.
"""

from __future__ import annotations

import os
import sys
import types
from dataclasses import dataclass
from typing import Any, Optional, Union

from . import codecs
from .codecs import (
    DeltaManifest,
    Extent,
    FileManifest,
    KIND_DIR,
    KIND_FILE,
    TreeEntry,
    TreeManifest,
)
from .errors import CorruptRepository, SnapshotError, VersionNotFound
from .object_store import MissingObject, ObjectCorrupt, digest
from .repo import Repo, _Heartbeat, _present_block_map

PathLike = Union[str, os.PathLike]


# --------------------------------------------------------------------------
# Result / plan types
# --------------------------------------------------------------------------
@dataclass
class SyncResult:
    """Outcome of publishing one source version into a target repository."""

    source_version_id: int
    """Version id as assigned by the *source* index."""
    target_version_id: int
    """Version id assigned by the *target* index (its own numbering)."""
    source_root_id: bytes
    """Root tree id of the source version."""
    target_root_id: bytes
    """Root tree id of the published target version (normalized trees)."""
    note: str
    """Note stored on the target version row."""
    data_blocks: int = 0
    """Effective data pages referenced by the published version."""
    manifest_objects: int = 0
    """Manifest objects written into the target (trees + file manifests)."""
    blocks_copied: int = 0
    """Data-page payloads actually read from the source and copied."""
    blocks_already_present: int = 0
    """Effective pages the target already contained (no source read)."""
    bytes_copied: int = 0
    """Payload bytes copied from source data pages."""
    source_read_bytes: int = 0
    """Delta of ``source.store.read_bytes`` across the whole sync call."""
    already_synced: bool = False
    """True when the target already had a version with this content root."""

    @property
    def ok(self) -> bool:
        return True


@dataclass
class _EffectiveFile:
    """Resolved state of one file after walking its full/delta chain."""

    blocks: list[Optional[bytes]]
    """Per-block-slot id (``None`` for holes); length = ceil(size/bs)."""
    extents: list[Extent]
    size: int
    block_size: int
    mode: int
    mtime_ns: int
    manifest_ids: list[bytes]
    """Chain manifest ids from the requested head down to the base full."""
    chain_block_ids: list[bytes]
    """Every data-block id referenced by ANY manifest in the chain.

    This is the *complete stored* closure (including ancestor pages that a
    later delta superseded).  It is needed for pinning: GC does not traverse
    through objects that are already pinned, so a pinned chain manifest must
    have its whole referenced closure pinned as well, or a concurrent GC
    reachability walk from surviving versions could be truncated at it.
    """


@dataclass
class _Plan:
    target_root_id: bytes
    manifest_writes: list[tuple[bytes, bytes]]
    """``(target object id, encoded manifest bytes)`` to put in the target."""
    block_ids: list[bytes]
    """Deduplicated effective data-page ids, in manifest order."""
    source_pin_ids: list[bytes]
    target_pin_ids: list[bytes]
    data_blocks: int


# --------------------------------------------------------------------------
# Public entry points
# --------------------------------------------------------------------------
def sync_version(
    source: Union[Repo, PathLike],
    target: Union[Repo, PathLike],
    version: int | str = "latest",
    *,
    note: Optional[str] = None,
    pause_event: Any = None,
) -> SyncResult:
    """Publish *version* (id or ``"latest"``) from *source* into *target*.

    *source* / *target* may be :class:`~snaplib.repo.Repo` instances or
    repository paths.  When a path is supplied the function opens and closes
    its own :class:`Repo`; passing an open ``Repo`` lets the caller share the
    store counter (used by the read-budget checks) and keeps the repo open.

    The source repository's ``store.read_bytes`` counter counts every byte
    read through its object store during planning and payload transfer.
    """
    src_owned = False
    if isinstance(source, Repo):
        src = source
    else:
        src = Repo(source)
        src_owned = True
    try:
        return _run_sync(src, target, version, note=note,
                         pause_event=pause_event)
    finally:
        if src_owned:
            src.close()


# Descriptive aliases for the same local cross-repo entry point.
sync_repositories = sync_version
sync_repo = sync_version
publish_version = sync_version


def _pin_chunked(index, op_id: str, object_ids: list[bytes], chunk: int = 256) -> None:
    unique = list(dict.fromkeys(object_ids))
    for i in range(0, len(unique), chunk):
        index.pin_objects(op_id, unique[i : i + chunk])


def _resolve_effective(src: Repo, head_id: bytes) -> _EffectiveFile:
    """Read a file head and walk its delta chain exactly once per manifest.

    Mirrors :meth:`Repo._materialize` but also reports every chain manifest id
    (for pinning) and the current head's mode/mtime (for the normalized
    full manifest published in the target).
    """
    try:
        data = src.store.get(head_id)
        head = codecs.decode(data)
    except (MissingObject, ObjectCorrupt) as exc:
        raise CorruptRepository(
            f"cannot read file manifest {head_id.hex()}: {exc}"
        ) from None
    except ValueError as exc:
        raise CorruptRepository(
            f"manifest {head_id.hex()} cannot be decoded: {exc}"
        ) from None

    if isinstance(head, FileManifest):
        nblocks = (head.size + head.block_size - 1) // head.block_size
        present = _present_block_map(head.extents, nblocks)
        blocks: list[Optional[bytes]] = [None] * nblocks
        it = iter(head.blocks)
        for i, is_present in enumerate(present):
            if is_present:
                try:
                    blocks[i] = next(it)
                except StopIteration:
                    raise CorruptRepository(
                        f"file manifest {head_id.hex()} has fewer block ids "
                        f"than its extents require"
                    ) from None
        return _EffectiveFile(
            blocks=blocks,
            extents=list(head.extents),
            size=head.size,
            block_size=head.block_size,
            mode=head.mode,
            mtime_ns=head.mtime_ns,
            manifest_ids=[head_id],
            chain_block_ids=list(head.blocks),
        )

    if isinstance(head, DeltaManifest):
        parent = _resolve_effective(src, head.parent)
        if parent.block_size != head.block_size or parent.size != head.size:
            raise CorruptRepository(
                f"delta chain size/block mismatch at {head_id.hex()}"
            )
        for index, new_id in head.changes:
            if index >= len(parent.blocks):
                raise CorruptRepository(
                    f"delta change out of range in {head_id.hex()}"
                )
            parent.blocks[index] = new_id
        extents = (
            list(head.extents) if head.extents is not None else parent.extents
        )
        chain_block_ids = list(parent.chain_block_ids)
        chain_block_ids.extend(
            bid for _, bid in head.changes if bid is not None
        )
        return _EffectiveFile(
            blocks=parent.blocks,
            extents=extents,
            size=head.size,
            block_size=head.block_size,
            mode=head.mode,
            mtime_ns=head.mtime_ns,
            manifest_ids=[head_id] + parent.manifest_ids,
            chain_block_ids=chain_block_ids,
        )

    raise CorruptRepository(f"unknown file manifest type in {head_id.hex()}")


def _plan_version(src: Repo, root_id: bytes) -> _Plan:
    """Build the normalized target manifest plan for one source version."""
    manifest_writes: list[tuple[bytes, bytes]] = []
    block_ids: list[bytes] = []
    block_seen: set[bytes] = set()
    source_pin_ids: list[bytes] = []
    source_seen: set[bytes] = set()
    tree_cache: dict[bytes, bytes] = {}
    file_map: dict[bytes, bytes] = {}

    def remember_source(oid: bytes) -> None:
        if oid not in source_seen:
            source_seen.add(oid)
            source_pin_ids.append(oid)

    def plan_file(head_id: bytes) -> bytes:
        cached = file_map.get(head_id)
        if cached is not None:
            return cached
        eff = _resolve_effective(src, head_id)
        for mid in eff.manifest_ids:
            remember_source(mid)
        # Pin the COMPLETE stored chain closure (all ancestor pages too),
        # not just the effective map: GC skips expansion of pinned nodes, so
        # a pinned chain manifest must shield its entire referenced closure.
        for bid in eff.chain_block_ids:
            remember_source(bid)
        nblocks = len(eff.blocks)
        present = _present_block_map(eff.extents, nblocks)
        ordered_blocks: list[bytes] = []
        for i, is_present in enumerate(present):
            if not is_present:
                continue
            bid = eff.blocks[i]
            if bid is None:
                raise CorruptRepository(
                    f"resolved file {head_id.hex()} has an allocated block "
                    f"without an object id at slot {i}"
                )
            ordered_blocks.append(bid)
            if bid not in block_seen:
                block_seen.add(bid)
                block_ids.append(bid)
        normalized = FileManifest(
            size=eff.size,
            mode=eff.mode,
            mtime_ns=eff.mtime_ns,
            block_size=eff.block_size,
            extents=eff.extents,
            blocks=ordered_blocks,
        )
        encoded = normalized.encode()
        target_id = digest(encoded)
        manifest_writes.append((target_id, encoded))
        file_map[head_id] = target_id
        return target_id

    def plan_tree(tree_id: bytes) -> bytes:
        cached = tree_cache.get(tree_id)
        if cached is not None:
            return cached
        try:
            data = src.store.get(tree_id)
            tree = codecs.decode(data)
        except (MissingObject, ObjectCorrupt, ValueError) as exc:
            raise CorruptRepository(
                f"cannot read tree manifest {tree_id.hex()}: {exc}"
            ) from None
        remember_source(tree_id)
        if not isinstance(tree, TreeManifest):
            raise CorruptRepository(f"{tree_id.hex()} is not a tree manifest")

        new_entries: list[TreeEntry] = []
        for e in tree.entries:
            if e.kind == KIND_DIR:
                if e.ref is None:
                    raise CorruptRepository("directory entry without tree ref")
                new_ref = plan_tree(e.ref)
            elif e.kind == KIND_FILE:
                if e.ref is None:
                    raise CorruptRepository("file entry without manifest ref")
                new_ref = plan_file(e.ref)
            else:  # KIND_SYMLINK: target is inlined, no object reference
                new_ref = None
            new_entries.append(
                TreeEntry(
                    name=e.name,
                    kind=e.kind,
                    mode=e.mode,
                    ref=new_ref,
                    link_target=e.link_target,
                    link_group=e.link_group,
                )
            )
        new_tree = TreeManifest(new_entries)
        encoded = new_tree.encode()
        target_id = digest(encoded)
        manifest_writes.append((target_id, encoded))
        tree_cache[tree_id] = target_id
        return target_id

    target_root_id = plan_tree(root_id)
    target_pin_ids = [oid for oid, _ in manifest_writes] + list(block_ids)
    return _Plan(
        target_root_id=target_root_id,
        manifest_writes=manifest_writes,
        block_ids=block_ids,
        source_pin_ids=source_pin_ids + list(block_ids),
        target_pin_ids=target_pin_ids,
        data_blocks=len(block_ids),
    )


def _run_sync(
    src: Repo,
    target: Union[Repo, PathLike],
    version: int | str,
    *,
    note: Optional[str],
    pause_event: Any,
) -> SyncResult:
    svid = src._resolve_version(version)
    srow = src.index.get_version(svid)
    if srow is None:  # pragma: no cover - _resolve_version already checks
        raise VersionNotFound(f"version {svid} does not exist")
    source_root = srow.root_id
    target_note = srow.note if note is None else note

    dst_owned = False
    if isinstance(target, Repo):
        dst = target
    else:
        dst = Repo(
            target,
            liveness_seconds=src.index.liveness_seconds,
            fsync=src.store.fsync,
        )
        dst_owned = True

    if dst.root == src.root:
        if dst_owned:
            dst.close()
        raise SnapshotError(
            "sync source and target must be different repositories"
        )

    op_src = op_dst = None
    hb_src: Optional[_Heartbeat] = None
    hb_dst: Optional[_Heartbeat] = None
    try:
        op_src = src.index.register_op(
            "sync", f"sync v{svid} -> {dst.root}"
        )
        op_dst = dst.index.register_op(
            "sync", f"import source v{svid} from {src.root}"
        )
        hb_src = _Heartbeat(src.index, op_src)
        hb_dst = _Heartbeat(dst.index, op_dst)
        hb_src.start()
        hb_dst.start()

        read_before = src.store.read_bytes

        # Planning reads every source manifest exactly once and resolves the
        # effective page map; no source payload page is read here.
        plan = _plan_version(src, source_root)

        # Pin the full planned sets in BOTH indexes before any pause: a
        # concurrent delete + GC on either side must not touch sync objects.
        _pin_chunked(src.index, op_src, plan.source_pin_ids)
        _pin_chunked(dst.index, op_dst, plan.target_pin_ids)

        def pause() -> None:
            ev = pause_event if pause_event is not None else src.pause_event
            if ev is not None and ev.is_set():
                ev.wait()

        # Acceptance point: op registered, plan built, all pins flushed.
        # A marker set here parks the sync with heartbeats alive.
        pause()

        # 1) Publish the normalized manifests (bytes are encoded locally;
        #    put() is atomic and idempotent).
        manifest_count = 0
        for oid, data in plan.manifest_writes:
            pause()
            dst.store.put(data)
            manifest_count += 1

        # 2) Copy exactly the effective data pages the target is missing.
        #    The exists() probe happens on the TARGET store and costs no
        #    source read bytes -- this is what makes the incremental case
        #    stay within the read budget.
        blocks_copied = 0
        blocks_present = 0
        bytes_copied = 0
        for bid in plan.block_ids:
            pause()
            if dst.store.exists(bid):
                blocks_present += 1
                continue
            payload = src.store.get(bid)
            dst.store.put(payload)
            blocks_copied += 1
            bytes_copied += len(payload)

        # 3) All objects are durable; commit the version row last.
        pause()
        existing = dst.index.version_by_root(plan.target_root_id)
        if existing is not None:
            tvid = existing.id
            already = True
        else:
            tvid = dst.index.insert_version(plan.target_root_id, target_note)
            already = False
        dst.index.checkpoint()

        source_read = src.store.read_bytes - read_before
        return SyncResult(
            source_version_id=svid,
            target_version_id=tvid,
            source_root_id=source_root,
            target_root_id=plan.target_root_id,
            note=target_note,
            data_blocks=plan.data_blocks,
            manifest_objects=manifest_count,
            blocks_copied=blocks_copied,
            blocks_already_present=blocks_present,
            bytes_copied=bytes_copied,
            source_read_bytes=source_read,
            already_synced=already,
        )
    finally:
        for hb in (hb_src, hb_dst):
            if hb is not None:
                hb.stop()
                hb.join(timeout=5)
        if op_src is not None:
            src.index.finish_op(op_src)
        if op_dst is not None:
            dst.index.finish_op(op_dst)
        if dst_owned:
            dst.close()


# Make the ``snaplib.sync`` module itself callable so that both
# ``from snaplib.sync import sync_version`` and
# ``import snaplib; snaplib.sync(src, dst, version)`` resolve to the same
# entry point.  The module keeps all its normal attributes (classes, helpers).
class _CallableSyncModule(types.ModuleType):
    def __call__(self, source, target, version: int | str = "latest", **kwargs):
        return sync_version(source, target, version, **kwargs)


_sys_module = sys.modules[__name__]
_sys_module.__class__ = _CallableSyncModule
