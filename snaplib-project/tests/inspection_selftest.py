"""Offline end-to-end test for the payload inspection feature.

One command, no network, no third-party packages, 80-second budget::

    python3 tests/inspection_selftest.py

It exercises, on a locally generated fixture:

  1. locking semantics: the inspection snapshots the retained versions when
     it starts; a version deleted mid-run disappears from listings and new
     restores immediately, yet the locked snapshot is still fully diagnosed;
  2. damage reporting: an injected byte flip and an injected object deletion
     are reported as missing/corrupt, with *every* affected version and
     repo-relative path, including every hard-link name;
  3. crash + resume: the inspection is SIGKILLed mid-run; reopening the repo
     and resuming with the same run id skips objects whose result is already
     persisted and finishes the full report;
  4. GC coordination: while the inspection is alive GC keeps every
     still-to-be-checked readable block (even ones exclusive to a deleted
     version), and before the inspection ends it reclaims blocks already
     checked and used by nobody else; after completion the rest is freed;
  5. a real CLI round trip (``inspect --run-id`` / ``--report-only``).

Any failed assertion makes the process exit non-zero.
"""

from __future__ import annotations

import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from snaplib import Repo  # noqa: E402
from snaplib import codecs  # noqa: E402
from snaplib.object_store import MissingObject, ObjectCorrupt  # noqa: E402

PAGE = 4096
TIME_BUDGET_S = 80.0
LIVENESS = 5.0
RESULTS: list[tuple[bool, str, str]] = []
START = time.time()


def check(ok: bool, name: str, detail: str = "") -> bool:
    RESULTS.append((bool(ok), name, detail))
    tag = "PASS" if ok else "FAIL"
    line = f"  [{tag}] {name}"
    if detail:
        line += f"  ({detail})"
    print(line, flush=True)
    return bool(ok)


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


def make_fixture(src: Path) -> None:
    """A small tree with a growing image-like file and hard links."""
    img_dir = src / "images"
    cfg_dir = src / "config"
    img_dir.mkdir(parents=True)
    cfg_dir.mkdir(parents=True)
    # 40 pages of random payload spread over a larger logical file.
    img = img_dir / "disk.img"
    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, PAGE * 120)
        for page in range(40):
            os.pwrite(fd, os.urandom(PAGE), page * PAGE * 3)
    finally:
        os.close(fd)
    # A multi-block config file with two hard-linked names (big enough that
    # some blocks remain in the pending set after the first check batch).
    conf = cfg_dir / "vm.conf"
    conf.write_bytes(os.urandom(PAGE * 8))
    os.link(conf, cfg_dir / "link-to-vm.conf")
    (cfg_dir / "settings.ini").write_bytes(b"[vm]\nbios=uefi\n" * 200)
    (cfg_dir / "magic").symlink_to("vm.conf")


def mutate_fixture(src: Path, version: int) -> None:
    """Each follow-up version overwrites one image page with fresh bytes."""
    img = src / "images" / "disk.img"
    fd = os.open(img, os.O_RDWR)
    try:
        os.pwrite(fd, os.urandom(PAGE), (version * 7 % 40) * PAGE * 3)
    finally:
        os.close(fd)


def find_file_manifest(repo: Repo, tree_id: bytes, target: str):
    tree = codecs.decode(repo.store.get(tree_id))
    for e in tree.entries:
        if e.kind == codecs.KIND_DIR:
            got = find_file_manifest(repo, e.ref, target)
            if got is not None:
                return got
        elif e.kind == codecs.KIND_FILE and e.name == target:
            return e.ref
    return None


def file_block_ids(repo: Repo, file_manifest_id: bytes) -> list[bytes]:
    head = codecs.decode(repo.store.get(file_manifest_id))
    blocks, _extents, _size, _bs = repo._materialize(head)
    return [b for b in blocks if b is not None]


def count_results(db_path: Path) -> int:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM inspection_objects"
        ).fetchone()[0]
    finally:
        conn.close()


def v1_only_objects(db_path: Path, v1: int) -> set[bytes]:
    """Object ids referenced only by the locked v1 (one connection)."""
    conn = sqlite3.connect(db_path)
    try:
        users: dict[bytes, set[int]] = {}
        for oid_b, vid in conn.execute(
            "SELECT object_id, version_id FROM inspection_refs"
        ):
            users.setdefault(bytes(oid_b), set()).add(vid)
        return {oid for oid, vids in users.items() if vids <= {v1}}
    finally:
        conn.close()


def run_inspection_cli(repo_dir: Path, marker: Path, run_id: str | None,
                       delay: float = 0.0):
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parent.parent))
    if delay:
        env["SNAPLIB_INSPECT_DELAY"] = str(delay)
    cmd = [
        sys.executable, "-u", "-m", "snaplib.cli",
        "--no-fsync", "--liveness", str(LIVENESS),
        "--pause-marker", str(marker),
        "inspect", str(repo_dir),
    ]
    if run_id is not None:
        cmd += ["--run-id", run_id]
    return subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="snaplib-inspect-"))
    src = work / "source"
    repo_dir = work / "repo"
    print(f"  work directory: {work}", flush=True)

    # ------------------------------------------------------------------
    section("1. fixture + 4 archived versions")
    make_fixture(src)
    # Files that ONLY version 1 ever contains.  The many tiny "one-shot"
    # files each form an independent object group (one raw block plus one
    # file manifest) that no other object references once v1's tree is
    # gone; with more groups than one check batch (16 objects), the first
    # persisted batch is guaranteed to contain a complete group whatever
    # the hash order, giving a hash-order-independent "checked block freed
    # while the inspection is still running" case.
    legacy = src / "images" / "legacy.bin"
    legacy.write_bytes(os.urandom(PAGE * 8))
    oneshot_dir = src / "oneshot"
    oneshot_dir.mkdir(parents=True)
    for i in range(24):
        (oneshot_dir / f"shot-{i:02d}.bin").write_bytes(os.urandom(PAGE))

    with Repo(repo_dir, fsync=False) as repo:
        v1 = repo.archive(src, note="v1")
        legacy.unlink()  # follow-up versions never reference it
        for v in range(2, 5):
            mutate_fixture(src, v)
            repo.archive(src, note=f"v{v}")
        versions = [r.id for r in repo.list_versions()]
        total_objects = repo.store.count()
    check(versions == [1, 2, 3, 4], "four complete versions committed",
          str(versions))
    check(total_objects > 20, "repository holds a realistic object set",
          f"{total_objects} objects")

    # Pristine copy for the independent SIGKILL/resume scenario in section 3.
    kill_repo = work / "repo-kill"
    shutil.copytree(repo_dir, kill_repo)

    # ------------------------------------------------------------------
    section("2. start inspection; GC keeps pending, frees checked, delete "
            "locks the snapshot")
    # The marker parks the run deterministically right after the first
    # persisted result batch (16 objects): those are checked and unpinned,
    # every other object is still pinned, and the whole graph is already
    # recorded in inspection_refs.
    marker = work / "PAUSE"
    marker.touch()
    proc = run_inspection_cli(repo_dir, marker, None)

    def wait_parked() -> tuple[int, int]:
        deadline = time.time() + 20
        while time.time() < deadline:
            conn = sqlite3.connect(repo_dir / "index.db")
            n_results = conn.execute(
                "SELECT COUNT(*) FROM inspection_objects"
            ).fetchone()[0]
            n_pins = conn.execute(
                "SELECT COUNT(*) FROM op_objects"
            ).fetchone()[0]
            conn.close()
            if 0 < n_results < total_objects and n_pins > 0:
                return n_results, n_pins
            time.sleep(0.05)
        return n_results, n_pins

    n_checked, _n_pins = wait_parked()
    check(0 < n_checked < total_objects,
          "inspection parked after a partial, persisted result batch",
          f"{n_checked}/{total_objects} checked")

    with Repo(repo_dir, fsync=False) as repo:
        # Delete a locked version while the inspection is parked.
        repo.delete_version(v1)
        listed = [r.id for r in repo.list_versions()]
        check(v1 not in listed, "deleted version leaves the listing immediately")
        try:
            repo.restore(v1, work / "must-not-exist")
            refused = False
        except Exception:
            refused = True
        check(refused, "new restore of the deleted version is refused")

        # Advance one check batch at a time and run GC at every stop.  This
        # is independent of object hash order: we keep going until the
        # deleted version's now-orphaned subgraph contains a fully checked
        # object (its root tree loses its only incoming edge once the
        # version row is gone), while asserting the two GC invariants at
        # every single stop.
        reclaimed_while_running = False
        rounds = 0
        while True:
            rounds += 1
            conn = sqlite3.connect(repo_dir / "index.db")
            all_ref = {
                bytes(r[0])
                for r in conn.execute(
                    "SELECT DISTINCT object_id FROM inspection_refs"
                )
            }
            checked = {
                bytes(r[0])
                for r in conn.execute(
                    "SELECT object_id FROM inspection_objects"
                )
            }
            status = conn.execute(
                "SELECT status FROM inspections"
            ).fetchone()[0]
            conn.close()
            pending = all_ref - checked

            before = set(repo.store.all_ids())
            gc_round = repo.gc()
            reclaimed = before - set(repo.store.all_ids())

            # Invariant 1: a still-to-be-checked (pinned) block survives.
            check(reclaimed.isdisjoint(pending),
                  "GC never reclaims a still-to-be-checked block",
                  f"{len(reclaimed & pending)} violations")
            check(all(
                (repo_dir / "objects" / o.hex()[:2] / o.hex()[2:]).exists()
                for o in pending
            ), "every pending block remains physically readable")
            # Invariant 2: only objects with persisted results are reclaimed.
            check(reclaimed <= checked,
                  "every reclaimed object had a persisted inspection result",
                  f"{len(reclaimed - checked)} unchecked reclaimed")
            if reclaimed:
                reclaimed_while_running = True

            if reclaimed_while_running or status != "running":
                break
            if len(checked) >= total_objects:
                break

            # Release exactly one more batch, then re-park immediately.
            marker.unlink()
            base = len(checked)
            re_park_deadline = time.time() + 10
            while time.time() < re_park_deadline:
                n = count_results(repo_dir / "index.db")
                if n > base:
                    marker.touch()  # park at the very next batch boundary
                    break
                time.sleep(0.005)
            # Wait until the run actually blocks again (pins stop dropping).
            park_wait = time.time() + 5
            prev_pins = -1
            while time.time() < park_wait:
                conn = sqlite3.connect(repo_dir / "index.db")
                pins_now = conn.execute(
                    "SELECT COUNT(*) FROM op_objects"
                ).fetchone()[0]
                st = conn.execute(
                    "SELECT status FROM inspections"
                ).fetchone()[0]
                conn.close()
                if st != "running" or pins_now == prev_pins:
                    break
                prev_pins = pins_now
                time.sleep(0.02)

        check(reclaimed_while_running,
              "GC frees already-checked blocks before the inspection ends",
              f"after {rounds} GC round(s)")

    # The section-2 inspection may have run to completion; its process is
    # reaped here regardless.  Section 3 below uses a separate pristine copy.
    if proc.poll() is None:
        marker.unlink()
        proc.wait(timeout=15)

    # ------------------------------------------------------------------
    section("3. SIGKILL a parked inspection, inject damage, resume with "
            "the same run id (independent pristine repository copy)")
    kill_marker = work / "KILL-PAUSE"
    kill_marker.touch()
    kill_proc = run_inspection_cli(kill_repo, kill_marker, None)

    def wait_kill_parked() -> int:
        deadline = time.time() + 20
        while time.time() < deadline:
            conn = sqlite3.connect(kill_repo / "index.db")
            n = conn.execute(
                "SELECT COUNT(*) FROM inspection_objects"
            ).fetchone()[0]
            pins = conn.execute(
                "SELECT COUNT(*) FROM op_objects"
            ).fetchone()[0]
            conn.close()
            if 0 < n < total_objects and pins > 0:
                return n
            time.sleep(0.05)
        return n

    n_at_kill = wait_kill_parked()
    check(0 < n_at_kill < total_objects,
          "kill lands between persisted result batches",
          f"{n_at_kill}/{total_objects}")
    conn = sqlite3.connect(kill_repo / "index.db")
    run_id = conn.execute("SELECT run_id FROM inspections").fetchone()[0]
    conn.close()
    kill_proc.send_signal(signal.SIGKILL)
    _out, err = kill_proc.communicate(timeout=10)
    check(kill_proc.returncode is not None and kill_proc.returncode < 0,
          "inspection process force-killed mid-flight",
          f"exit {kill_proc.returncode}")
    if err.strip():
        print(f"  killed-process stderr: {err.strip()[:200]}")
    kill_marker.unlink()  # the resumed run must not block on the old marker

    # Damage must hit blocks that were NOT persisted before the kill, so the
    # resumed run (which skips persisted results) is the one that finds them.
    with Repo(kill_repo, fsync=False) as repo:
        latest = repo.index.latest_version_id()
        root_id = repo.index.get_version(latest).root_id
        conn = sqlite3.connect(kill_repo / "index.db")
        persisted = {
            bytes(r[0])
            for r in conn.execute(
                "SELECT object_id FROM inspection_objects"
            )
        }
        # Every object with no surviving-version user (the locked v1 only).
        v1_only_ids = v1_only_objects(kill_repo / "index.db", v1)
        conn.close()

        # (a) byte flip in a hard-linked config block shared by every
        # version: both hard-link names in all four versions are affected.
        conf_mid = find_file_manifest(repo, root_id, "vm.conf")
        conf_blocks = [b for b in file_block_ids(repo, conf_mid)
                       if b not in persisted and repo.store.exists(b)]
        check(bool(conf_blocks),
              "an un-checked hard-linked block available for byte-flip damage")
        corrupt_id = conf_blocks[0]
        corrupt_path = repo.store._path(corrupt_id)
        data = bytearray(corrupt_path.read_bytes())
        data[0] ^= 0xFF
        corrupt_path.write_bytes(bytes(data))

        # (b) outright deletion of an un-checked block that belongs only to
        # the locked v1, so it neither blocks later GC nor is reachable from
        # any surviving restore (the v1-only legacy/oneshot pool supplies it).
        def is_raw_block(oid: bytes) -> bool:
            try:
                codecs.decode(repo.store.get(oid))
                return False  # decodes as a manifest
            except ValueError:
                return True   # raw payload block
            except (MissingObject, ObjectCorrupt):
                return False

        missing_candidates = sorted(
            oid for oid in v1_only_ids
            if oid not in persisted
            and repo.store.exists(oid) and is_raw_block(oid)
        )
        check(bool(missing_candidates),
              "an un-checked v1-exclusive payload block available for deletion")
        missing_id = missing_candidates[0]
        repo.store.delete(missing_id)
        repo.store.invalidate_cache()

    # Resume in a brand-new process with the original run id (no marker).
    resume_proc = run_inspection_cli(
        kill_repo, work / "NEVER-PAUSE-RESUME", run_id
    )
    resume_out, resume_err = resume_proc.communicate(timeout=30)
    check(resume_proc.returncode in (0, 4),
          "resumed inspection finished (0=clean, 4=findings reported)",
          f"exit {resume_proc.returncode}")
    if resume_err.strip():
        print(f"  resume stderr: {resume_err.strip()[:200]}")
    check(run_id in resume_out, "resume used the original run id")

    with Repo(kill_repo, fsync=False) as repo:
        report = repo.inspection_report(run_id)
        check(report.status == "completed", "resumed run marked completed")
        check(report.checked_objects == total_objects,
              "every referenced object got a persisted result",
              f"{report.checked_objects}/{total_objects}")
        check(set(report.version_ids) == {1, 2, 3, 4},
              "report covers all four locked versions, including the deleted one",
              str(report.version_ids))

        status_by_id = {bytes.fromhex(f.object_id): f.status
                        for f in report.findings}
        check(status_by_id.get(corrupt_id) == "corrupt",
              "byte-flipped block reported as corrupt by the resumed run")
        check(status_by_id.get(missing_id) == "missing",
              "deleted block reported as missing by the resumed run")

        affected_paths: dict[bytes, set[tuple[int, str]]] = {}
        for f in report.findings:
            affected_paths.setdefault(bytes.fromhex(f.object_id), set()).update(
                f.affected
            )

        corrupt_paths = {p for _v, p in affected_paths[corrupt_id]}
        check("config/vm.conf" in corrupt_paths,
              "corrupt block names its primary file path")
        check("config/link-to-vm.conf" in corrupt_paths,
              "corrupt block names the hard-link path too")
        check("config/magic" not in corrupt_paths,
              "symlink name not conflated with hard-link payload")

        missing_versions = {v for v, _p in affected_paths[missing_id]}
        check(missing_versions == {v1},
              "the deleted version's exclusive block is attributed to it",
              str(sorted(missing_versions)))
        missing_paths = {p for _v, p in affected_paths[missing_id]}
        check(all(p.startswith("oneshot/") or
                  p.startswith("images/") for p in missing_paths),
              "missing block reports the exact v1-only file path",
              str(missing_paths))

        # Exactly the two injected problems, no collateral findings.
        check(len(report.findings) == 2,
              "no findings beyond the two injected defects",
              f"{len(report.findings)} findings")

    # Skipping persisted results: re-running the same id performs no checks.
    before = count_results(kill_repo / "index.db")
    with Repo(kill_repo, fsync=False) as repo:
        again = repo.inspect(run_id=run_id)
    after = count_results(kill_repo / "index.db")
    check(before == after and again.checked_objects == total_objects,
          "re-running a completed inspection skips persisted results",
          f"{before} stored results")

    # ------------------------------------------------------------------
    section("4. post-inspection GC: stale op reaped and real reclamation")
    with Repo(kill_repo, fsync=False, liveness_seconds=LIVENESS) as repo:
        # The SIGKILLed inspection's pins linger until its heartbeat crosses
        # the liveness threshold; wait for that, then GC reaps the stale op.
        deadline = time.time() + 10
        while time.time() < deadline and not repo.index.stale_op_ids():
            time.sleep(0.2)
        check(bool(repo.index.stale_op_ids()),
              "killed inspection op is detected as stale after liveness")
        # Delete the locked v1 on this copy as well before GC sweeps it.
        repo.delete_version(v1)
        gc_after = repo.gc()
        check(gc_after.removed_stale_ops >= 1,
              "GC reaps the force-killed inspection operation",
              f"{gc_after.removed_stale_ops} stale ops")
        check(gc_after.reclaimed_objects > 0,
              "GC frees the deleted version's blocks once nothing pins them",
              f"{gc_after.reclaimed_objects} objects, "
              f"{gc_after.reclaimed_bytes} bytes")

        # A controlled clean-repo run proves the full reclamation contract
        # without the injected damage: delete -> inspect -> GC physically
        # removes every block exclusive to the deleted version.
        clean_src = work / "clean-source"
        clean_repo = work / "clean-repo"
        (clean_src / "data").mkdir(parents=True)
        (clean_src / "data" / "exclusive.bin").write_bytes(
            os.urandom(PAGE * 16)
        )
        (clean_src / "data" / "shared.bin").write_bytes(os.urandom(PAGE * 4))
        with Repo(clean_repo, fsync=False) as cr:
            cv1 = cr.archive(clean_src, note="clean-v1")
            # Remove the exclusive file before the next version so its
            # blocks are genuinely unique to version 1.
            (clean_src / "data" / "exclusive.bin").unlink()
            (clean_src / "data" / "extra.bin").write_bytes(os.urandom(PAGE * 2))
            cv2 = cr.archive(clean_src, note="clean-v2")
            # Inspect while both versions are retained so the run locks
            # both; only then delete v1 and let GC reclaim its objects.
            cr.inspect(note="clean-inspect")
            users: dict[bytes, set[int]] = {}
            conn = sqlite3.connect(clean_repo / "index.db")
            for oid_b, vid in conn.execute(
                "SELECT object_id, version_id FROM inspection_refs"
            ):
                users.setdefault(bytes(oid_b), set()).add(vid)
            v1_only = [oid for oid, vids in users.items() if vids <= {cv1}]
            conn.close()
            check(bool(v1_only),
                  "clean repo has blocks exclusive to the deleted version",
                  f"{len(v1_only)} blocks")
            cr.delete_version(cv1)
            gc_clean = cr.gc()
            check(gc_clean.reclaimed_objects > 0,
                  "clean repo: GC frees checked blocks after inspection",
                  f"{gc_clean.reclaimed_objects} objects, "
                  f"{gc_clean.reclaimed_bytes} bytes")
            freed = all(
                not (clean_repo / "objects" / oid.hex()[:2]
                     / oid.hex()[2:]).exists()
                for oid in v1_only
            )
            check(freed,
                  "every v1-exclusive block was physically reclaimed")
            ok_res = cr.restore(cv2, work / "clean-restored")
            check(ok_res.ok, "surviving clean version still restores")
        shutil.rmtree(work / "clean-restored", ignore_errors=True)

        surviving = [r.id for r in repo.list_versions()]
        check(surviving == [2, 3, 4], "surviving versions remain listed",
              str(surviving))
        res = repo.restore(4, work / "restored-v4")
        check(set(res.affected) == {"config/vm.conf",
                                    "config/link-to-vm.conf"},
              "restore on the damaged repo isolates exactly the bad paths",
              str(sorted(res.affected)))
        check((work / "restored-v4" / "config" / "settings.ini").is_file(),
              "healthy files still restore alongside the damage")
    shutil.rmtree(work / "restored-v4", ignore_errors=True)

    # ------------------------------------------------------------------
    section("5. CLI report-only round trip on a reopened repository")
    cli = subprocess.run(
        [sys.executable, "-u", "-m", "snaplib.cli",
         "--no-fsync", "inspect", str(kill_repo),
         "--run-id", run_id, "--report-only"],
        env=dict(os.environ,
                 PYTHONPATH=str(Path(__file__).resolve().parent.parent)),
        capture_output=True, text=True, timeout=30,
    )
    check(cli.returncode == 4,
          "CLI report-only returns non-zero when damage was found",
          f"exit {cli.returncode}")
    check("corrupt" in cli.stdout and "missing" in cli.stdout,
          "CLI report renders both finding kinds")
    check("config/link-to-vm.conf" in cli.stdout,
          "CLI report includes the hard-link name")
    check("v1" in cli.stdout and "v4" in cli.stdout,
          "CLI report spans the deleted and surviving locked versions")

    # A fresh inspection only sees the *currently retained* versions, so it
    # must rediscover the surviving-version corruption but cannot report the
    # block that was exclusive to the deleted locked version: the run id's
    # snapshot is what preserves that diagnosis.
    with Repo(kill_repo, fsync=False) as repo:
        fresh = repo.inspect(note="fresh")
    check(fresh.run_id != run_id, "a new inspection gets a new run id")
    old_bad = {f.object_id for f in report.findings}
    new_bad = {f.object_id for f in fresh.findings}
    check(corrupt_id.hex() in new_bad,
          "fresh inspection still flags the retained-version corrupt block")
    check(missing_id.hex() not in new_bad,
          "deleted-version-only defect is absent from a fresh inspection "
          "(snapshot semantics)")
    check(new_bad <= old_bad and len(new_bad) < len(old_bad),
          "the original run id's locked snapshot is strictly more complete",
          f"{len(old_bad)} locked vs {len(new_bad)} fresh findings")

    shutil.rmtree(work, ignore_errors=True)
    return summary()


def summary() -> int:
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
        print(f"FAIL: exceeded {TIME_BUDGET_S}s time budget")
        failed += 1
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
