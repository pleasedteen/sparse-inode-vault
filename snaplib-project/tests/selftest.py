"""End-to-end self test for snaplib, runnable with no third-party packages.

Run::

    python3 -m tests.selftest            # or: python tests/selftest.py

It builds the bundled sparse-image fixture (2 GiB logical, 8 MiB written),
archives 97 versions and verifies, with readable output:

  1. normal restore: bytes, logical size, sparse holes and hard links;
  2. storage budgets (first version <= 10 MiB, all versions +<= 2 MiB);
  3. corruption isolation (affected paths listed, only complete files left);
  4. concurrent GC while archive/restore are paused (pinned objects survive,
     deleted-version-only objects are reclaimed);
  5. process interruption (only complete versions visible, GC resumes).

The whole run targets an 80-second wall-clock budget.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from snaplib import Repo, VersionNotFound  # noqa: E402
from snaplib import fixtures  # noqa: E402
from snaplib import sparse  # noqa: E402

MIB = 1024 ** 2
N_VERSIONS = fixtures.N_FOLLOW_UP_VERSIONS + 1  # 97
TIME_BUDGET_S = 80.0
RESULTS: list[tuple[bool, str, str]] = []
START = time.time()
# Set in main(): whether the work filesystem reports real sparse holes.
SEEK_OK = True


# --------------------------------------------------------------------------
# Reporting helpers
# --------------------------------------------------------------------------
def check(ok: bool, name: str, detail: str = "") -> bool:
    RESULTS.append((bool(ok), name, detail))
    tag = "PASS" if ok else "FAIL"
    line = f"  [{tag}] {name}"
    if detail:
        line += f"  ({detail})"
    print(line, flush=True)
    return ok


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            total += (Path(root) / f).stat().st_size
    return total


def verify_tree(restored: Path, reference: Path, label: str) -> bool:
    """Compare two trees: content (allocated regions + holes), links, modes."""
    ok = True

    def walk(rel: str) -> None:
        nonlocal ok
        a, b = reference / rel, restored / rel
        if rel:
            if not b.exists() and not b.is_symlink():
                ok &= check(False, f"{label}: path present {rel}")
                return
        for entry in sorted(os.listdir(a)):
            sub = f"{rel}/{entry}" if rel else entry
            ra, rb = a / entry, b / entry
            if ra.is_symlink():
                ok &= check(
                    os.readlink(rb) == os.readlink(ra),
                    f"{label}: symlink target {sub}",
                    os.readlink(rb),
                )
                continue
            if ra.is_dir():
                ok &= check(rb.is_dir(), f"{label}: directory {sub}")
                walk(sub)
                continue
            sa, sb = ra.stat(), rb.stat()
            ok &= check(sb.st_size == sa.st_size,
                        f"{label}: logical size {sub}",
                        f"{sb.st_size} == {sa.st_size}")
            ok &= check((sb.st_mode & 0o7777) == (sa.st_mode & 0o7777),
                        f"{label}: mode {sub}")
            # Sparse holes: identical allocated extent layout.
            with open(ra, "rb") as fa, open(rb, "rb") as fb:
                ea = sparse.scan_extents(fa.fileno(), sa.st_size, SEEK_OK)
                eb = sparse.scan_extents(fb.fileno(), sb.st_size, SEEK_OK)
            ok &= check(
                [(e.start, e.length) for e in eb]
                == [(e.start, e.length) for e in ea],
                f"{label}: sparse extents {sub}",
                f"{len(eb)} extents",
            )
            # Bytes inside every allocated region must match exactly.
            with open(ra, "rb") as fa, open(rb, "rb") as fb:
                for ex in ea:
                    fa.seek(ex.start)
                    fb.seek(ex.start)
                    remaining = ex.length
                    match = True
                    while remaining:
                        chunk = min(1024 * 1024, remaining)
                        if fa.read(chunk) != fb.read(chunk):
                            match = False
                            break
                        remaining -= chunk
                    if not match:
                        ok = False
                    ok &= check(match, f"{label}: byte content {sub}",
                                f"extent@{ex.start:#x}")
            # Hard-link relationship.
            ok &= check(sb.st_nlink == sa.st_nlink,
                        f"{label}: hard-link count {sub}",
                        f"nlink={sb.st_nlink}")

    walk("")
    return ok


# --------------------------------------------------------------------------
# Build a reference tree for an arbitrary version (independent regeneration)
# --------------------------------------------------------------------------
def build_reference(work: Path, version: int, seed: int = 20261201) -> Path:
    ref = work / f"reference-v{version}"
    shutil.rmtree(ref, ignore_errors=True)
    state = fixtures.create_source(ref, seed=seed)
    for v in range(2, version + 1):
        fixtures.apply_version_change(ref, v, state, seed=seed)
    return ref


# --------------------------------------------------------------------------
# Main scenario
# --------------------------------------------------------------------------
def pick_work_dir() -> Path:
    """Choose a directory whose filesystem reports sparse holes correctly.

    Some mounted filesystems (certain virtiofs/network mounts) preallocate
    around scattered writes and then claim the zero regions as data.  Prefer
    the project dir, but fall back to /tmp and /dev/shm so the sparse
    guarantees can actually be exercised.  Repositories hold only ~10 MiB of
    unique data, so 64 MiB free is ample headroom.
    """
    candidates = [
        Path(__file__).resolve().parent.parent / "_selftest_work",
        Path("/tmp") / "snaplib-selftest",
        Path("/dev/shm") / "snaplib-selftest",
    ]
    for cand in candidates:
        try:
            cand.parent.mkdir(parents=True, exist_ok=True)
            if sparse.seek_supported(cand.parent):
                usage = shutil.disk_usage(cand.parent)
                if usage.free > 64 * MIB:
                    return cand
        except OSError:
            continue
    # Nothing better: use the project dir and rely on the zero-scan fallback.
    return candidates[0]


def main() -> int:
    work = pick_work_dir()
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    source = work / "source"
    repo_dir = work / "repo"
    seed = 20261201
    seek_ok = sparse.seek_supported(work)
    global SEEK_OK
    SEEK_OK = seek_ok
    print(f"  work directory: {work}", flush=True)
    print(f"  SEEK_DATA/SEEK_HOLE reports real holes: {seek_ok}", flush=True)

    section(f"0. fixture: 2 GiB sparse image, 8 MiB random data, "
            f"{N_VERSIONS - 1} single-page overwrites")
    state = fixtures.create_source(source, seed=seed)
    img = source / fixtures.IMAGE_REL
    st = img.stat()
    check(st.st_size == fixtures.IMAGE_LOGICAL_SIZE,
          "image logical size is 2 GiB", f"{st.st_size / MIB:.0f} MiB")
    check(st.st_blocks * 512 <= 9 * MIB,
          "image stays sparse on disk",
          f"{st.st_blocks * 512 / MIB:.2f} MiB allocated")
    print(f"  fixture created in {time.time() - START:.1f}s", flush=True)

    # ------------------------------------------------------------------
    section("1. archive 97 versions with delta chains")
    with Repo(repo_dir, fsync=False) as repo:
        t0 = time.time()
        v1 = repo.archive(source, note="v1-base")
        size_after_v1 = dir_bytes(repo_dir)
        for v in range(2, N_VERSIONS + 1):
            fixtures.apply_version_change(source, v, state, seed=seed)
            repo.archive(source, note=f"v{v}")
        archive_s = time.time() - t0
        versions = repo.list_versions()
        check(len(versions) == N_VERSIONS,
              "all 97 versions committed", f"{len(versions)} versions")
        check(v1 == 1, "first version id is 1", str(v1))
        check(size_after_v1 <= 10 * MIB,
              "first version repository <= 10 MiB (index included)",
              f"{size_after_v1 / MIB:.2f} MiB")
        size_all = dir_bytes(repo_dir)
        check(size_all - size_after_v1 <= 2 * MIB,
              "all versions add <= 2 MiB over first version",
              f"+{(size_all - size_after_v1) / MIB:.3f} MiB")
        print(f"  archive phase took {archive_s:.1f}s", flush=True)

    # ------------------------------------------------------------------
    section("2. normal restore: bytes, holes, hard links, symlinks, modes")
    # Verify each version against an independently regenerated reference,
    # deleting both trees immediately to keep peak disk usage small.
    for vid in (1, N_VERSIONS // 2, N_VERSIONS):
        ref = build_reference(work, vid, seed)
        out = work / f"restored-v{vid}"
        with Repo(repo_dir, fsync=False) as repo:
            res = repo.restore(vid, out)
        check(res.ok, f"v{vid} restore reports no affected paths",
              f"{len(res.affected)} affected")
        verify_tree(out, ref, f"v{vid}")
        if vid == N_VERSIONS:
            # Keep the last tree around for the inode/symlink checks below.
            rlast = out
        else:
            shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(ref, ignore_errors=True)

    # Hard links must share an inode after restore, not just nlink counts.
    ino1 = (rlast / "config/vm.conf").stat().st_ino
    ino2 = (rlast / "config/link-to-vm.conf").stat().st_ino
    check(ino1 == ino2, "hard-linked files share one inode after restore")
    check((rlast / "config/magic").is_symlink(), "symlink recreated")
    shutil.rmtree(rlast, ignore_errors=True)

    # ------------------------------------------------------------------
    section("3. cold-start read budget for the last version")
    cold_out = work / "restored-cold"
    with Repo(repo_dir, fsync=False) as repo:
        repo.store.reset_counter()
        res = repo.restore(N_VERSIONS, cold_out)
        read_budget = repo.store.read_bytes
    check(res.ok, "cold restore succeeds")
    # 8 MiB payload + up to 96 compact deltas (>= 33 bytes each) + the
    # file/tree manifests read after a GC has compacted the history.
    check(read_budget <= int(8.5 * MIB),
          "cold restore reads <= 8.5 MiB (verification included)",
          f"{read_budget / MIB:.3f} MiB")
    shutil.rmtree(cold_out, ignore_errors=True)

    # ------------------------------------------------------------------
    section("4. corruption isolation")
    corrupt_repo = work / "repo-corrupt"
    shutil.copytree(repo_dir, corrupt_repo)
    with Repo(corrupt_repo, fsync=False) as repo:
        # Locate one payload block of settings.ini and one of the big image.
        from snaplib import codecs
        latest = repo.index.latest_version_id()
        root_id = repo.index.get_version(latest).root_id

        def find_file_manifest(tree_id: bytes, target: str):
            tree = codecs.decode(repo.store.get(tree_id))
            for e in tree.entries:
                if e.kind == codecs.KIND_DIR:
                    got = find_file_manifest(e.ref, target)
                    if got:
                        return got
                elif e.kind == codecs.KIND_FILE and e.name == target:
                    return e.ref
            return None

        settings_mid = find_file_manifest(root_id, "settings.ini")
        head = codecs.decode(repo.store.get(settings_mid))
        settings_block = head.blocks[0]

        disk_mid = find_file_manifest(root_id, "disk.img")
        blocks, _, _, _ = repo._materialize(
            codecs.decode(repo.store.get(disk_mid))
        )
        image_block = next(b for b in blocks if b is not None)

    # (a) byte corruption of the settings payload -> settings + its hard links
    repo.store.flip_packed_byte(settings_block)
    # (b) outright deletion of one image payload block
    repo.store.delete(image_block)
    repo.store.invalidate_cache()

    with Repo(corrupt_repo, fsync=False) as repo:
        res = repo.restore(N_VERSIONS, work / "restored-corrupt")
    affected = set(res.affected)
    check(not res.ok, "corrupt restore reports failures")
    check("config/settings.ini" in affected,
          "corrupt small file listed as affected")
    check("images/disk.img" in affected,
          "image with missing block listed as affected")
    check("config/vm.conf" not in affected and "config/magic" not in affected,
          "unaffected files still recovered")
    left = sorted(
        str(p.relative_to(work / "restored-corrupt"))
        for p in (work / "restored-corrupt").rglob("*")
        if p.is_file() and not p.is_symlink()
    )
    check("config/settings.ini" not in left
          and "images/disk.img" not in left,
          "target directory contains only fully recovered files",
          f"{len(left)} files left")
    check("config/vm.conf" in left, "healthy file present in target")
    # Another version on the same damaged repo must isolate the failure
    # (reporting affected paths) rather than crashing.  When the damaged block
    # is shared across versions this also demonstrates content dedup.
    with Repo(corrupt_repo, fsync=False) as repo:
        res1 = repo.restore(1, work / "restored-corrupt-v1")
    check(
        isinstance(res1.affected, list) and not res1.ok,
        "other versions on the damaged repo isolate failures without crashing",
        f"{len(res1.affected)} affected, "
        f"{len(res1.restored)} recovered",
    )
    shutil.rmtree(work / "restored-corrupt", ignore_errors=True)
    shutil.rmtree(work / "restored-corrupt-v1", ignore_errors=True)
    shutil.rmtree(corrupt_repo, ignore_errors=True)

    # ------------------------------------------------------------------
    section("5. concurrent GC while archive/restore are paused")
    # 5a. GC cannot touch objects a paused restore needs.
    pause_marker = work / "PAUSE"
    pause_marker.touch()

    def paused_restore() -> None:
        with Repo(repo_dir, fsync=False, pause_marker=pause_marker) as r:
            r.restore(N_VERSIONS, work / "restored-paused")

    t = threading.Thread(target=paused_restore, daemon=True)
    t.start()
    time.sleep(2.0)  # let pinning complete and the restore reach its pause
    # Snapshot every object the paused restore pinned, and every object the
    # version actually needs, before GC runs.
    with Repo(repo_dir, fsync=False) as r:
        pins = set(r.index.all_pinned_ids())
        root97 = r.index.get_version(N_VERSIONS).root_id
        needed = r._pin_version_graph("probe", root97)
    with Repo(repo_dir, fsync=False) as r:
        before = r.store.count()
        gc1 = r.gc()
        after = r.store.count()
        missing = [
            oid.hex() for oid in needed if not r.store.exists(oid)
        ]
    # A paused restore pins exactly the manifests and the *final* payload
    # blocks it reads; intermediate patch states of a deleted version are
    # collectable.  What matters is that nothing the restore reads is lost.
    check(not missing and pins & needed,
          "GC keeps every object the paused restore reads",
          f"{gc1.reclaimed_objects} superseded objects reclaimed, "
          f"{len(missing)} needed objects lost, {len(pins)} pinned")

    # Delete the very version being restored while it is paused.  The
    # in-flight restore holds pins and must still finish against the old
    # version; only *new* restore attempts are refused.
    with Repo(repo_dir, fsync=False) as r:
        r.delete_version(N_VERSIONS)
        check(N_VERSIONS not in [v.id for v in r.list_versions()],
              "version deleted mid-restore leaves the listing immediately")
        # The version row is gone, but the paused restore still pins every
        # object it needs: GC must not reclaim them yet.
        gc_during = r.gc()
        with Repo(repo_dir, fsync=False) as r2:
            lost = [
                oid.hex() for oid in needed if not r2.store.exists(oid)
            ]
        check(not lost,
              "GC cannot reclaim any object the paused, deleted-version "
              "restore still reads",
              f"{gc_during.reclaimed_objects} objects reclaimed, "
              f"{len(lost)} needed lost")
    pause_marker.unlink()
    t.join(timeout=30)
    check(not t.is_alive(), "paused restore completes after resume + delete")
    ref_paused = build_reference(work, N_VERSIONS, seed)
    verify_tree(work / "restored-paused", ref_paused, "paused-restore")
    shutil.rmtree(ref_paused, ignore_errors=True)
    shutil.rmtree(work / "restored-paused", ignore_errors=True)
    with Repo(repo_dir, fsync=False) as r:
        try:
            r.restore(N_VERSIONS, work / "must-not-exist")
            refuse_ok = False
        except VersionNotFound:
            refuse_ok = True
        check(refuse_ok,
              "a new restore of the deleted version is now refused")
        # Once the restore has finished, its pins are gone and the deleted
        # version's exclusive objects are finally collectable.
        gc_after = r.gc()
        check(gc_after.reclaimed_objects > 0,
              "after the restore ends, GC reclaims the deleted version",
              f"{gc_after.reclaimed_objects} objects")

    # 5b. Delete an old version, then GC: exclusive objects get reclaimed,
    #     shared objects stay (later versions still reference them).
    with Repo(repo_dir, fsync=False) as r:
        # Add a version containing a unique, never-again-referenced file so
        # that deletion frees a clearly measurable amount of payload.
        unique_dir = work / "unique-src"
        (unique_dir / "data").mkdir(parents=True)
        unique_blob = os.urandom(1 * MIB)
        (unique_dir / "data" / "exclusive.bin").write_bytes(unique_blob)
        unique_vid = r.archive(unique_dir, note="exclusive")
        shutil.rmtree(unique_dir, ignore_errors=True)
        before_payload = r.store.total_bytes()
        r.delete_version(unique_vid)
        # Also delete version 1 to exercise shared-vs-exclusive accounting.
        r.delete_version(1)
        listed = [v.id for v in r.list_versions()]
        check(1 not in listed and unique_vid not in listed,
              "deleted versions disappear immediately")
        try:
            r.restore(1, work / "should-not-exist")
            deleted_blocked = False
        except VersionNotFound:
            deleted_blocked = True
        check(deleted_blocked, "deleted version can no longer be restored")
        gc2 = r.gc()
        after_payload = r.store.total_bytes()
        check(gc2.reclaimed_objects > 0,
              "GC reclaims objects exclusive to deleted versions",
              f"{gc2.reclaimed_objects} objects, "
              f"{gc2.reclaimed_bytes} bytes")
        check(before_payload - after_payload >= 1 * MIB,
              "the 1 MiB exclusive payload is reclaimed",
              f"{(before_payload - after_payload) / MIB:.2f} MiB freed")
        # Remaining versions still restore correctly (v97 was deleted in 5a).
        survivor = N_VERSIONS - 1
        res = r.restore(survivor, work / "restored-after-gc")
        check(res.ok, "surviving versions still restore after GC")
    ref_gc = build_reference(work, survivor, seed)
    verify_tree(work / "restored-after-gc", ref_gc, "post-gc")
    shutil.rmtree(ref_gc, ignore_errors=True)
    shutil.rmtree(work / "restored-after-gc", ignore_errors=True)

    # ------------------------------------------------------------------
    section("6. process interruption (SIGKILL) and recovery after reopen")
    kill_repo = work / "repo-kill"
    kill_src = work / "source-kill"
    # Generate a fresh fixture rather than copying the 2 GiB source tree;
    # only ~8 MiB is allocated on a hole-reporting filesystem.
    fixtures.create_source(kill_src, seed=seed + 1)
    kill_marker = work / "KILL-PAUSE"
    kill_marker.touch()
    project = Path(__file__).resolve().parent.parent
    # Run with the project dir on sys.path.  We do NOT use python -I here on
    # purpose: -I ignores PYTHONPATH, so the child could not import snaplib.
    # The child only executes this project's own trusted code.
    env = dict(os.environ, PYTHONPATH=str(project))
    proc = subprocess.Popen(
        [sys.executable, "-u", "-m", "snaplib.cli",
         "--no-fsync", "--liveness", "1.0",
         "--pause-marker", str(kill_marker),
         "archive", str(kill_repo), str(kill_src), "--note", "interrupted"],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    time.sleep(2.5)
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    check(proc.returncode and proc.returncode < 0,
          "archive process force-killed mid-flight",
          f"signal exit {proc.returncode}")
    kill_marker.unlink()

    with Repo(kill_repo, fsync=False, liveness_seconds=1.0) as r:
        visible = r.list_versions()
        check(visible == [],
              "reopened repo shows no partial (uncommitted) versions")
        # Wait until the dead op's heartbeat crosses the liveness threshold.
        deadline = time.time() + 10.0
        while time.time() < deadline and not r.index.stale_op_ids():
            time.sleep(0.2)
        gc3 = r.gc()
        check(gc3.removed_stale_ops >= 1,
              "GC reaps the dead operation after heartbeat expiry",
              f"{gc3.removed_stale_ops} stale ops")
        # A subsequent complete archive works normally on the reopened repo.
        vid = r.archive(kill_src, note="after-restart")
        check(vid >= 1 and len(r.list_versions()) == 1,
              "repository accepts new complete versions after restart")
        res = r.restore("latest", work / "restored-kill-repo")
        check(res.ok, "restore works after interrupted-process recovery")
    shutil.rmtree(work / "restored-kill-repo", ignore_errors=True)
    shutil.rmtree(kill_src, ignore_errors=True)
    shutil.rmtree(kill_repo, ignore_errors=True)

    # ------------------------------------------------------------------
    summary()
    return 0 if all(ok for ok, _, _ in RESULTS) else 1


def summary() -> None:
    elapsed = time.time() - START
    passed = sum(1 for ok, _, _ in RESULTS if ok)
    failed = len(RESULTS) - passed
    section(f"summary: {passed} passed, {failed} failed, "
            f"{elapsed:.1f}s (budget {TIME_BUDGET_S:.0f}s)")
    if failed:
        print("failed checks:")
        for ok, name, detail in RESULTS:
            if not ok:
                print(f"  - {name} {detail}")
    if elapsed > TIME_BUDGET_S:
        print(f"WARNING: exceeded {TIME_BUDGET_S}s time budget")


if __name__ == "__main__":
    raise SystemExit(main())
