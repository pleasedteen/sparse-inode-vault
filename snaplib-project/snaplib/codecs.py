"""Compact, dependency-free binary encoding for snapshot manifests.

All multi-byte integers are little-endian.  Manifests are content-addressed:
the object id is the BLAKE2b-256 digest of exactly the bytes produced here,
so decoding must round-trip byte-for-byte.

Layout
------
* File (full)   ``b'F\\x01'`` + header + extents + block ids
* File (delta)  ``b'D\\x01'`` + header + parent id + changes
* Tree          ``b'T\\x01'`` + version + entry records

Raw data blocks have no codec of their own; their bytes are stored verbatim
and hashed directly.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Optional

MAGIC_FILE_FULL = b"F\x01"
MAGIC_FILE_DELTA = b"D\x01"
MAGIC_TREE = b"T\x01"
CODEC_VERSION = 1

# Entry kinds inside a tree.
KIND_FILE = 1
KIND_DIR = 2
KIND_SYMLINK = 3


@dataclass
class Extent:
    """A run of *allocated* bytes [start, start+length).

    Everything between two extents (or beyond the last one) is a hole: reading
    it yields zeroes but occupies no payload blocks.
    """

    start: int
    length: int


@dataclass
class FileManifest:
    """Full description of one regular file."""

    size: int
    mode: int
    mtime_ns: int
    block_size: int
    extents: list[Extent] = field(default_factory=list)
    # One BLAKE2b-256 digest (32 bytes) per 4 KiB block; holes are also
    # represented by extents, so blocks inside allocated runs always have an
    # id (zero blocks hash like any other content).
    blocks: list[bytes] = field(default_factory=list)

    def encode(self) -> bytes:
        out = bytearray()
        out += MAGIC_FILE_FULL
        out += bytes([CODEC_VERSION])
        out += struct.pack(
            "<QIIQ", self.size, self.mode & 0xFFFFFFFF, self.block_size, self.mtime_ns
        )
        out += struct.pack("<I", len(self.extents))
        for ex in self.extents:
            out += struct.pack("<QQ", ex.start, ex.length)
        out += struct.pack("<I", len(self.blocks))
        for b in self.blocks:
            if len(b) != 32:
                raise ValueError("block ids must be 32-byte digests")
            out += b
        return bytes(out)


@dataclass
class DeltaManifest:
    """Changes relative to a parent (full or delta) file manifest.

    A version that only overwrites a handful of pages stores one change per
    page instead of a full 2 KiB-entry block list, keeping index growth tiny.
    ``extents`` is ``None`` when the allocated (hole) layout is identical to
    the parent's — the common overwrite case, which costs zero extent bytes.
    """

    size: int
    mode: int
    mtime_ns: int
    block_size: int
    parent: bytes
    extents: Optional[list[Extent]]
    # (block index, new block id or None).  None means the block became a hole.
    changes: list[tuple[int, Optional[bytes]]]

    def encode(self) -> bytes:
        out = bytearray()
        out += MAGIC_FILE_DELTA
        out += bytes([CODEC_VERSION])
        out += struct.pack(
            "<QIIQ", self.size, self.mode & 0xFFFFFFFF, self.block_size, self.mtime_ns
        )
        if len(self.parent) != 32:
            raise ValueError("parent id must be a 32-byte digest")
        out += self.parent
        if self.extents is None:
            out += b"\x00"  # extents inherited from parent
        else:
            out += b"\x01"
            out += struct.pack("<I", len(self.extents))
            for ex in self.extents:
                out += struct.pack("<QQ", ex.start, ex.length)
        out += struct.pack("<I", len(self.changes))
        for index, block_id in self.changes:
            if block_id is None:
                out += struct.pack("<I?", index, False)
            else:
                if len(block_id) != 32:
                    raise ValueError("block ids must be 32-byte digests")
                out += struct.pack("<I?", index, True) + block_id
        return bytes(out)


@dataclass
class TreeEntry:
    name: str
    kind: int  # KIND_FILE / KIND_DIR / KIND_SYMLINK
    mode: int
    # File -> manifest id, dir -> tree id, symlink -> None (target inlined).
    ref: Optional[bytes]
    link_target: Optional[str] = None
    # Set for every regular file that participates in a hard-link group.
    link_group: Optional[str] = None


@dataclass
class TreeManifest:
    entries: list[TreeEntry] = field(default_factory=list)

    def encode(self) -> bytes:
        out = bytearray()
        out += MAGIC_TREE
        out += bytes([CODEC_VERSION])
        out += struct.pack("<I", len(self.entries))
        for e in self.entries:
            name_b = e.name.encode("utf-8")
            if b"\x00" in name_b or b"/" in name_b:
                raise ValueError(f"invalid tree entry name: {e.name!r}")
            out += struct.pack("<HI", len(name_b), e.kind)
            out += name_b
            out += struct.pack("<I", e.mode & 0xFFFFFFFF)
            out += e.ref if e.ref is not None else b"\x00" * 32
            target_b = (e.link_target or "").encode("utf-8")
            group_b = (e.link_group or "").encode("utf-8")
            out += struct.pack("<HH", len(target_b), len(group_b))
            out += target_b + group_b
        return bytes(out)


def _read_exact(buf: bytes, offset: int, n: int) -> bytes:
    if offset + n > len(buf):
        raise ValueError("truncated manifest")
    return buf[offset : offset + n]


def decode(data: bytes):
    if len(data) < 3:
        raise ValueError("manifest too short")
    magic, version = data[:2], data[2]
    if version != CODEC_VERSION:
        raise ValueError(f"unsupported codec version {version}")
    if magic == MAGIC_FILE_FULL:
        return _decode_file(data)
    if magic == MAGIC_FILE_DELTA:
        return _decode_delta(data)
    if magic == MAGIC_TREE:
        return _decode_tree(data)
    raise ValueError(f"unknown manifest magic {magic!r}")


def _decode_file(data: bytes) -> FileManifest:
    off = 3
    size, mode, block_size, mtime_ns = struct.unpack_from("<QIIQ", data, off)
    off += 24
    (n_extents,) = struct.unpack_from("<I", data, off)
    off += 4
    extents = []
    for _ in range(n_extents):
        start, length = struct.unpack_from("<QQ", data, off)
        off += 16
        extents.append(Extent(start, length))
    (n_blocks,) = struct.unpack_from("<I", data, off)
    off += 4
    blocks = []
    for _ in range(n_blocks):
        blocks.append(_read_exact(data, off, 32))
        off += 32
    if off != len(data):
        raise ValueError("trailing bytes in file manifest")
    return FileManifest(size, mode, mtime_ns, block_size, extents, blocks)


def _decode_delta(data: bytes) -> DeltaManifest:
    off = 3
    size, mode, block_size, mtime_ns = struct.unpack_from("<QIIQ", data, off)
    off += 24
    parent = _read_exact(data, off, 32)
    off += 32
    (flag,) = struct.unpack_from("<B", data, off)
    off += 1
    extents = None
    if flag:
        (n_extents,) = struct.unpack_from("<I", data, off)
        off += 4
        extents = []
        for _ in range(n_extents):
            start, length = struct.unpack_from("<QQ", data, off)
            off += 16
            extents.append(Extent(start, length))
    (n_changes,) = struct.unpack_from("<I", data, off)
    off += 4
    changes = []
    for _ in range(n_changes):
        index, present = struct.unpack_from("<I?", data, off)
        off += 5
        if present:
            block_id = _read_exact(data, off, 32)
            off += 32
        else:
            block_id = None
        changes.append((index, block_id))
    if off != len(data):
        raise ValueError("trailing bytes in delta manifest")
    return DeltaManifest(size, mode, mtime_ns, block_size, parent, extents, changes)


def _decode_tree(data: bytes) -> TreeManifest:
    off = 3
    (n_entries,) = struct.unpack_from("<I", data, off)
    off += 4
    entries = []
    for _ in range(n_entries):
        name_len, kind = struct.unpack_from("<HI", data, off)
        off += 6
        name = _read_exact(data, off, name_len).decode("utf-8")
        off += name_len
        (mode,) = struct.unpack_from("<I", data, off)
        off += 4
        ref = _read_exact(data, off, 32)
        off += 32
        target_len, group_len = struct.unpack_from("<HH", data, off)
        off += 4
        link_target = _read_exact(data, off, target_len).decode("utf-8")
        off += target_len
        link_group = _read_exact(data, off, group_len).decode("utf-8")
        off += group_len
        entries.append(
            TreeEntry(
                name=name,
                kind=kind,
                mode=mode,
                ref=None if ref == b"\x00" * 32 else ref,
                link_target=link_target or None,
                link_group=link_group or None,
            )
        )
    if off != len(data):
        raise ValueError("trailing bytes in tree manifest")
    return TreeManifest(entries)
