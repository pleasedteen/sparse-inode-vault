"""Sparse-file detection with a runtime capability probe.

Most Linux filesystems (ext4, xfs, tmpfs, overlayfs) implement
``SEEK_DATA``/``SEEK_HOLE`` correctly.  Some user-space/network mounts do not:
they report an entirely sparse file as one giant data extent.  Trusting that
would turn every hole into stored zero bytes, breaking both dedup and the
sparse-restore guarantees.

On opening a repository we therefore create a tiny probe file *on the same
filesystem as the data* and check whether ``SEEK_DATA`` reports its hole.  If
it does not, :func:`scan_extents` falls back to scanning block content,
treating all-zero 4 KiB blocks as holes.  Content that is genuinely zero but
allocated is then restored as a hole, which is byte-identical on read and
still sparse; the only loss is the distinction between "written zero" and
"never written", which no POSIX read can observe anyway.
"""

from __future__ import annotations

import errno
import os
import tempfile
from pathlib import Path

from .codecs import Extent

BLOCK = 4096
_seek_data = getattr(os, "SEEK_DATA", 3)
_seek_hole = getattr(os, "SEEK_HOLE", 4)


def seek_supported(directory: str | os.PathLike) -> bool:
    """True if SEEK_DATA/SEEK_HOLE report real holes on this filesystem.

    The probe mimics a VM image: a large (256 MiB) file with many small
    scattered writes and big gaps.  Some mounts answer correctly for a file
    with one contiguous write but aggressively preallocate around *scattered*
    writes and then report the preallocated zero regions as data — exactly the
    pattern that would silently destroy dedup and sparse restore.
    """
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".snap-probe-", dir=directory)
    try:
        probe_size = 256 * 1024 * 1024
        nblocks = probe_size // BLOCK
        os.ftruncate(fd, probe_size)
        # 128 scattered pages, well separated across the whole file.
        step = max(1, nblocks // 128)
        chosen = list(range(step // 2, nblocks, step))[:128]
        for block in chosen:
            os.pwrite(fd, b"x" * BLOCK, block * BLOCK)
        try:
            os.fsync(fd)
        except OSError:
            pass
        try:
            data = os.lseek(fd, 0, _seek_data)
        except OSError as exc:
            if exc.errno == errno.ENXIO:
                return False
            return False
        # Sum everything SEEK considers data; honest filesystems report only
        # the 128 written pages (~0.5 MiB), preallocating ones report far more.
        total_data = 0
        pos = 0
        while pos < probe_size:
            try:
                d = os.lseek(fd, pos, _seek_data)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    break
                raise
            if d >= probe_size:
                break
            h = os.lseek(fd, d, _seek_hole)
            h = min(h, probe_size)
            total_data += h - d
            pos = h
        return total_data <= 2 * len(chosen) * BLOCK
    except OSError:
        return False
    finally:
        os.close(fd)
        try:
            os.unlink(name)
        except FileNotFoundError:
            pass


def scan_extents_seek(fd: int, size: int) -> list[Extent]:
    extents: list[Extent] = []
    pos = 0
    while pos < size:
        try:
            data = os.lseek(fd, pos, _seek_data)
        except OSError as exc:
            if exc.errno == errno.ENXIO:
                break
            raise
        if data >= size:
            break
        try:
            hole = os.lseek(fd, data, _seek_hole)
        except OSError as exc:
            if exc.errno == errno.ENXIO:
                hole = size
            else:
                raise
        hole = min(hole, size)
        extents.append(Extent(data, hole - data))
        pos = hole
    return extents


def scan_extents_zeros(fd: int, size: int) -> list[Extent]:
    """Fallback: a 4 KiB block is a hole iff every byte is zero.

    Reads in 1 MiB chunks (not one syscall per block) so even a 2 GiB file on
    a filesystem with broken SEEK_DATA stays reasonably fast.
    """
    extents: list[Extent] = []
    zero_block = b"\x00" * BLOCK
    run_start = -1
    offset = 0
    while offset < size:
        chunk = os.pread(fd, min(1024 * 1024, size - offset), offset)
        if not chunk:
            break
        for i in range(0, len(chunk), BLOCK):
            block = chunk[i : i + BLOCK]
            is_zero = block == zero_block[: len(block)]
            block_off = offset + i
            if not is_zero:
                if run_start < 0:
                    run_start = block_off
            elif run_start >= 0:
                extents.append(Extent(run_start, block_off - run_start))
                run_start = -1
        offset += len(chunk)
    if run_start >= 0:
        extents.append(Extent(run_start, size - run_start))
    return extents


def scan_extents(fd: int, size: int, seek_ok: bool) -> list[Extent]:
    if seek_ok:
        return scan_extents_seek(fd, size)
    return scan_extents_zeros(fd, size)
