"""Regression for the long-report-reader / rolling 16-version scenario.

Run::

    python3 tests/rqq_scenario.py [N_VERSIONS] [WORK_DIR]

It reproduces the issue described in the task:

* a 64 MiB logical image with 4 MiB allocated data;
* 16 consecutive versions overwrite the same 256 KiB segment;
* each successful archive deletes the previous version;
* a read-only SQLite report transaction stays open on the first snapshot;
* a restore of version 1 is paused while GC runs;
* GC must finish, keep the whole file-backed repository at or below 6 MiB,
  preserve the first snapshot/report and the paused restore, and leave a
  fully restorable last version after reopening.

The script uses only the standard library and the project's own package.
"""

from __future__ import annotations

import os
import random
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from snaplib import Repo  # noqa: E402
from snaplib import codecs  # noqa: E402
from snaplib.object_store import ObjectStore  # noqa: E402
from snaplib.repo import FilePauseEvent  # noqa: E402

MIB = 1024 ** 2
KIB = 1024
LOGICAL_SIZE = 64 * MIB
WRITTEN_SIZE = 4 * MIB
SEGMENT_OFFSET = WRITTEN_SIZE - 256 * KIB
SEGMENT_LENGTH = 256 * KIB
DEFAULT_N = 16
SEED = 20261211


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += (Path(root) / name).stat().st_size
    return total


class TrackedPause(FilePauseEvent):
    def __init__(self, marker: Path):
        super().__init__(marker)
        self.reached = threading.Event()

    def wait(self, poll: float = 0.1) -> None:
        self.reached.set()
        super().wait(poll)


def create_initial_source(src: Path) -> tuple[Path, bytes, random.Random]:
    shutil.rmtree(src, ignore_errors=True)
    (src / "images").mkdir(parents=True)
    img = src / "images" / "disk.img"
    rng = random.Random(SEED)
    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, LOGICAL_SIZE)
        os.pwrite(fd, rng.randbytes(WRITTEN_SIZE), 0)
        os.fsync(fd)
    finally:
        os.close(fd)
    first_segment = img.read_bytes()[
        SEGMENT_OFFSET : SEGMENT_OFFSET + SEGMENT_LENGTH
    ]
    return img, first_segment, rng


def run(n_versions: int, work: Path) -> int:
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    src = work / "source"
    repo_dir = work / "repo"
    marker = work / "PAUSE"
    v1_out = work / "restore-v1"
    last_out = work / "restore-last"

    img, first_segment, rng = create_initial_source(src)
    generations = {1: first_segment}

    main_repo = Repo(repo_dir, fsync=False)
    v1 = main_repo.archive(src, note="first")
    assert v1 == 1, v1
    print(f"v1 archived; repo={dir_bytes(repo_dir) / MIB:.3f} MiB", flush=True)

    marker.touch()
    pause = TrackedPause(marker)
    restore_result: dict = {}
    restore_error: list[BaseException] = []

    def paused_restore() -> None:
        try:
            with Repo(repo_dir, fsync=False, pause_event=pause) as repo:
                restore_result["result"] = repo.restore(v1, v1_out)
        except BaseException as exc:  # noqa: BLE001
            restore_error.append(exc)

    restore_thread = threading.Thread(target=paused_restore, daemon=True)
    restore_thread.start()
    if not pause.reached.wait(15):
        raise RuntimeError("paused restore did not reach its pause point")
    time.sleep(0.2)

    report = sqlite3.connect(str(repo_dir / "index.db"), isolation_level=None)
    report.execute("PRAGMA query_only=ON")
    report.execute("BEGIN")
    report_rows = report.execute(
        "SELECT id, root_id, note FROM versions ORDER BY id"
    ).fetchall()
    snapshot = [(int(row[0]), bytes(row[1]), row[2]) for row in report_rows]
    assert [version_id for version_id, _root, _note in snapshot] == [v1]
    root1_id = snapshot[0][1]
    print("report holds snapshot:", [(v, note) for v, _r, note in snapshot], flush=True)

    for version in range(2, n_versions + 1):
        segment = rng.randbytes(SEGMENT_LENGTH)
        generations[version] = segment
        fd = os.open(img, os.O_RDWR)
        try:
            os.pwrite(fd, segment, SEGMENT_OFFSET)
            os.fsync(fd)
        finally:
            os.close(fd)

        vid = main_repo.archive(src, note=f"v{version}")
        assert vid == version, (vid, version)
        main_repo.delete_version(version - 1)

    assert [v.id for v in main_repo.list_versions()] == [n_versions]
    assert report.execute("SELECT id FROM versions ORDER BY id").fetchall() == [(v1,)]
    print("rolling archive/delete complete; report snapshot is still v1", flush=True)

    gc_repo = Repo(repo_dir, fsync=False)
    gc = gc_repo.gc()
    size_after_gc = dir_bytes(repo_dir)
    print(f"GC: {gc}", flush=True)
    print(
        f"repository size while readers remain active: "
        f"{size_after_gc} bytes ({size_after_gc / MIB:.4f} MiB)",
        flush=True,
    )
    if size_after_gc > 6 * MIB:
        print("FAIL: repository exceeds 6 MiB", file=sys.stderr)
        return 1

    # The old report transaction can still decode the first version's root.
    store = ObjectStore(repo_dir, fsync=False)
    root1 = codecs.decode(store.get(root1_id))
    images_entry = next(e for e in root1.entries if e.name == "images")
    images_tree = codecs.decode(store.get(images_entry.ref))
    disk_entry = next(e for e in images_tree.entries if e.name == "disk.img")
    codecs.decode(store.get(disk_entry.ref))

    marker.unlink()
    pause.clear()
    restore_thread.join(timeout=30)
    assert not restore_thread.is_alive(), "paused restore did not finish"
    assert not restore_error, restore_error
    result_v1 = restore_result["result"]
    assert result_v1.ok, result_v1.affected
    restored_v1_image = v1_out / "images" / "disk.img"
    assert restored_v1_image.stat().st_size == LOGICAL_SIZE
    got_v1 = restored_v1_image.read_bytes()[
        SEGMENT_OFFSET : SEGMENT_OFFSET + SEGMENT_LENGTH
    ]
    assert got_v1 == first_segment, "paused restore did not recover first version"
    print("paused restore recovered exact v1 segment", flush=True)

    report.close()
    gc_repo.close()
    main_repo.close()

    with Repo(repo_dir, fsync=False) as reopened:
        rows = reopened.list_versions()
        assert [v.id for v in rows] == [n_versions], rows
        last_result = reopened.restore("latest", last_out)
        assert last_result.ok, last_result.affected
        last_image = last_out / "images" / "disk.img"
        assert last_image.stat().st_size == LOGICAL_SIZE
        got_last = last_image.read_bytes()[
            SEGMENT_OFFSET : SEGMENT_OFFSET + SEGMENT_LENGTH
        ]
        assert got_last == generations[n_versions], "last version content mismatch"
    print("reopened repository lists and restores the last version exactly", flush=True)
    print("RQQ_SCENARIO_PASS", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    n_versions = int(argv[0]) if argv else DEFAULT_N
    if len(argv) > 1:
        work = Path(argv[1])
    else:
        work = Path(tempfile.mkdtemp(prefix="snaplib-rqq-", dir="/tmp"))
    print(f"work directory: {work}", flush=True)
    return run(n_versions, work)


if __name__ == "__main__":
    raise SystemExit(main())
