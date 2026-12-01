"""End-to-end verification for snaplib's local cross-repository sync.

Run::

    python3 tests/sync_selftest.py

It reuses the bundled single-page-overwrite fixture (2 GiB logical sparse
image, 8 MiB written, 96 one-page rewrites) and verifies every requirement of
the sync feature:

  1. sync a specified version into an empty / an existing target; the target
     lists it through its own ``Repo.list_versions`` / CLI entry;
  2. empty target + latest version transfers ONLY the version's effective
     data pages (superseded chain pages stay behind);
  3. sparse extents, file bytes, symlinks and hard-link inode sharing survive
     the sync, and the target restores independently with the source repo
     renamed away;
  4. incremental sync (target already has the previous version) keeps the
     source object-store cumulative read counter <= 256 KiB, manifests and
     duplicate probes included;
  5. a sync paused after acceptance survives deletion of the source version;
     GC on BOTH sides reclaims unrelated data while the pinned sync survives,
     and resuming yields a complete target version;
  6. a sync killed with SIGKILL after writing part of its objects leaves no
     visible version in the reopened target; GC reaps the dead op and orphan
     staging files; retry commits exactly one complete import.

No third-party packages and no network.  Temporary data lives under
``/tmp/snaplib-sync-test`` (or the project ``_sync_work/`` fallback).
"""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from snaplib import Repo  # noqa: E402
from snaplib import codecs, fixtures, sparse  # noqa: E402
from snaplib.sync import SyncResult, sync_repositories  # noqa: E402

MIB = 1024 ** 2
KIB = 1024
N_VERSIONS = fixtures.N_FOLLOW_UP_VERSIONS + 1  # 97
READ_BUDGET = 256 * KIB
RESULTS: list[tuple[bool, str, str]] = []
START = time.time()
SEEK_OK = True


# --------------------------------------------------------------------------
# Reporting / helpers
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


def pick_work_dir() -> Path:
    candidates = [
        Path("/tmp") / "snaplib-sync-test",
        PROJECT / "_sync_work",
        Path("/dev/shm") / "snaplib-sync-test",
    ]
    for cand in candidates:
        try:
            cand.parent.mkdir(parents=True, exist_ok=True)
            if sparse.seek_supported(cand.parent) and \
                    shutil.disk_usage(cand.parent).free > 400 * MIB:
                return cand
        except OSError:
            continue
    return PROJECT / "_sync_work"


def quiet_verify_tree(restored: Path, reference: Path, label: str) -> bool:
    """Compare content, sparse extents, symlinks, modes and hard links.

    Prints only mismatches plus one summary check (the fixture has ~2048
    extents, so a per-extent report would flood the output).
    """
    failures: list[str] = []
    n_files = 0
    n_extents = 0

    def walk(rel: str) -> None:
        nonlocal n_files, n_extents
        a, b = reference / rel, restored / rel
        if rel and not b.exists() and not b.is_symlink():
            failures.append(f"missing restored path {rel}")
            return
        for entry in sorted(os.listdir(a)):
            sub = f"{rel}/{entry}" if rel else entry
            ra, rb = a / entry, b / entry
            if ra.is_symlink():
                if not rb.is_symlink() or os.readlink(rb) != os.readlink(ra):
                    failures.append(f"symlink mismatch {sub}")
                continue
            if ra.is_dir():
                if not rb.is_dir():
                    failures.append(f"directory missing {sub}")
                    continue
                walk(sub)
                continue
            n_files += 1
            sa, sb = ra.stat(), rb.stat()
            if sb.st_size != sa.st_size:
                failures.append(f"size mismatch {sub}: {sb.st_size} != {sa.st_size}")
            if (sb.st_mode & 0o7777) != (sa.st_mode & 0o7777):
                failures.append(f"mode mismatch {sub}")
            with open(ra, "rb") as fa, open(rb, "rb") as fb:
                ea = sparse.scan_extents(fa.fileno(), sa.st_size, SEEK_OK)
                eb = sparse.scan_extents(fb.fileno(), sb.st_size, SEEK_OK)
            n_extents += len(ea)
            if [(e.start, e.length) for e in eb] != [(e.start, e.length) for e in ea]:
                failures.append(
                    f"extent layout mismatch {sub}: {len(eb)} vs {len(ea)}"
                )
                continue
            with open(ra, "rb") as fa, open(rb, "rb") as fb:
                for ex in ea:
                    fa.seek(ex.start)
                    fb.seek(ex.start)
                    remaining = ex.length
                    while remaining:
                        chunk = min(1 * MIB, remaining)
                        if fa.read(chunk) != fb.read(chunk):
                            failures.append(f"byte mismatch {sub} @ {ex.start:#x}")
                            break
                        remaining -= chunk
                    if failures and failures[-1].startswith(f"byte mismatch {sub}"):
                        break
            if sb.st_nlink != sa.st_nlink:
                failures.append(
                    f"nlink mismatch {sub}: {sb.st_nlink} != {sa.st_nlink}"
                )

    walk("")
    ok = not failures
    check(ok, f"{label}: restored tree matches independent reference",
          f"{n_files} files, {n_extents} extents"
          + ("" if ok else f"; {len(failures)} problems: "
                            + " | ".join(failures[:5])))
    return ok


def build_reference(work: Path, version: int, seed: int = 20261201) -> Path:
    ref = work / f"reference-v{version}"
    shutil.rmtree(ref, ignore_errors=True)
    state = fixtures.create_source(ref, seed=seed)
    for v in range(2, version + 1):
        fixtures.apply_version_change(ref, v, state, seed=seed)
    return ref


def run_cli(args: list[str], env_extra: dict | None = None,
            timeout: float = 180.0) -> subprocess.CompletedProcess:
    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-u", "-m", "snaplib.cli", *args],
        env=env, capture_output=True, text=True, timeout=timeout,
    )


def find_file_manifest(store, tree_id: bytes, target_name: str):
    tree = codecs.decode(store.get(tree_id))
    for e in tree.entries:
        if e.kind == codecs.KIND_DIR:
            got = find_file_manifest(store, e.ref, target_name)
            if got:
                return got
        elif e.kind == codecs.KIND_FILE and e.name == target_name:
            return e.ref
    return None


def disk_effective_and_chain_ids(repo: Repo, version_id: int):
    """Return (effective disk block ids, union of verbatim chain block ids)."""
    root = repo.index.get_version(version_id).root_id
    disk_head = find_file_manifest(repo.store, root, "disk.img")
    head = codecs.decode(repo.store.get(disk_head))
    blocks, _, _, _ = repo._materialize(head)
    effective = {b for b in blocks if b is not None}
    chain_union: set[bytes] = set()
    cur = disk_head
    while True:
        m = codecs.decode(repo.store.get(cur))
        if isinstance(m, codecs.FileManifest):
            chain_union.update(m.blocks)
            break
        chain_union.update(b for _, b in m.changes if b is not None)
        cur = m.parent
    return effective, chain_union


# --------------------------------------------------------------------------
# Scenarios
# --------------------------------------------------------------------------
def main() -> int:
    work = pick_work_dir()
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    global SEEK_OK
    SEEK_OK = sparse.seek_supported(work)
    print(f"  work directory: {work}", flush=True)
    print(f"  sparse probe reports real holes: {SEEK_OK}", flush=True)

    source_tree = work / "source"
    src_repo = work / "repo-src"
    seed = 20261201

    section(f"0. build existing single-page-overwrite fixture "
            f"({N_VERSIONS} versions)")
    state = fixtures.create_source(source_tree, seed=seed)
    t0 = time.time()
    with Repo(src_repo, fsync=False) as s:
        s.archive(source_tree, note="v1-base")
        for v in range(2, N_VERSIONS + 1):
            fixtures.apply_version_change(source_tree, v, state, seed=seed)
            s.archive(source_tree, note=f"v{v}")
        check(len(s.list_versions()) == N_VERSIONS,
              "source repo has 97 fixture versions",
              f"archive phase {time.time() - t0:.1f}s")

    ref97 = build_reference(work, N_VERSIONS, seed)

    # ------------------------------------------------------------------
    section("1. empty target + latest: only effective pages are transferred")
    dst_empty = work / "dst-empty"
    with Repo(src_repo, fsync=False) as s:
        effective97, chain_union97 = disk_effective_and_chain_ids(s, N_VERSIONS)
        superseded = chain_union97 - effective97
        check(len(effective97) == fixtures.N_FIRST_PAGES,
              "v97 effective disk pages = 2048", str(len(effective97)))
        check(len(superseded) == fixtures.N_FOLLOW_UP_VERSIONS,
              "verbatim chain contains 96 superseded base pages",
              str(len(superseded)))
        res: SyncResult = s.sync_version(dst_empty, N_VERSIONS)

    check(isinstance(res, SyncResult), "sync returns SyncResult")
    check(res.target_version_id == 1 and res.source_version_id == 97,
          "empty target assigns its own first version id",
          f"src=v{res.source_version_id} dst=v{res.target_version_id}")
    check(res.note == "v97", "source note carried to target row", res.note)
    check(res.data_blocks == fixtures.N_FIRST_PAGES + 2,
          "published version references 2048 image pages + 2 config pages",
          str(res.data_blocks))
    check(res.blocks_copied == res.data_blocks
          and res.blocks_already_present == 0,
          "empty target copies every effective page exactly once",
          f"copied={res.blocks_copied} present={res.blocks_already_present}")

    with Repo(dst_empty, fsync=False) as d:
        rows = d.list_versions()
        check([(v.id, v.note) for v in rows] == [(1, "v97")],
              "target lists the imported version through its own entry",
              str([(v.id, v.note) for v in rows]))
        # Precision: every effective page exists in target; none of the 96
        # superseded chain-only pages were transferred.
        missing = [b.hex()[:8] for b in effective97 if not d.store.exists(b)]
        leaked = [b.hex()[:8] for b in superseded if d.store.exists(b)]
        check(not missing, "all v97-effective pages present in target",
              f"{len(missing)} missing")
        check(not leaked,
              "no superseded (non-effective) chain page reached the target",
              f"{len(leaked)} leaked")
        # The published disk head is a normalized FULL manifest (no delta
        # chain back to source objects).
        root = d.index.get_version(1).root_id
        disk_head = find_file_manifest(d.store, root, "disk.img")
        head = codecs.decode(d.store.get(disk_head))
        check(isinstance(head, codecs.FileManifest),
              "target publishes a self-contained full file manifest",
              type(head).__name__)

    # CLI entry lists the target with its own command.
    cli_v = run_cli(["versions", str(dst_empty)])
    check(cli_v.returncode == 0 and "v97" in cli_v.stdout,
          "CLI `snaplib versions <target>` shows imported note",
          cli_v.stdout.strip().splitlines()[-1:] if cli_v.stdout else cli_v.stderr[-200:])

    # Restore from the target while the SOURCE REPO DIRECTORY IS RENAMED AWAY:
    # the target must be fully independent.
    standalone_out = work / "restored-standalone"
    parked = work / "repo-src.parked"
    os.rename(src_repo, parked)
    try:
        with Repo(dst_empty, fsync=False) as d:
            rres = d.restore(1, standalone_out)
        check(rres.ok, "restore from disconnected target reports no affected",
              f"{len(rres.affected)} affected")
        quiet_verify_tree(standalone_out, ref97, "disconnected-target")
        ino1 = (standalone_out / "config/vm.conf").stat().st_ino
        ino2 = (standalone_out / "config/link-to-vm.conf").stat().st_ino
        check(ino1 == ino2,
              "hard-linked config files share one inode after sync-restore")
        check((standalone_out / "config/magic").is_symlink(),
              "symlink survives sync")
    finally:
        os.rename(parked, src_repo)
    shutil.rmtree(standalone_out, ignore_errors=True)

    # ------------------------------------------------------------------
    section("2. incremental sync onto a target that already has v96 "
            "(source read budget <= 256 KiB)")
    dst_inc = work / "dst-inc"
    with Repo(src_repo, fsync=False) as s:
        r96 = s.sync_version(dst_inc, 96)
        check(r96.target_version_id == 1, "first incremental seed is target v1")
        s.store.reset_counter()
        r97 = s.sync_version(dst_inc, N_VERSIONS)
        source_reads = s.store.read_bytes
    check(source_reads <= READ_BUDGET,
          "v97 incremental source reads <= 256 KiB "
          "(manifests + verification + duplicate probes counted)",
          f"{source_reads / KIB:.1f} KiB")
    check(r97.source_read_bytes == source_reads,
          "SyncResult.source_read_bytes matches store counter delta",
          f"{r97.source_read_bytes / KIB:.1f} KiB")
    check(r97.blocks_copied == 1 and r97.blocks_already_present == r97.data_blocks - 1,
          "only the one new v97 page is copied; all other pages are duplicates",
          f"copied={r97.blocks_copied} present={r97.blocks_already_present}")
    with Repo(dst_inc, fsync=False) as d:
        rows = [(v.id, v.note) for v in d.list_versions()]
        check(rows == [(1, "v96"), (2, "v97")],
              "existing target keeps its numbering and adds v97 as v2",
              str(rows))
        out_inc = work / "restored-inc"
        rres = d.restore("latest", out_inc)
        check(rres.ok, "incremental target v97 restores cleanly",
              f"{len(rres.affected)} affected")
    quiet_verify_tree(out_inc, ref97, "incremental-target-v97")
    shutil.rmtree(out_inc, ignore_errors=True)

    # Re-syncing the same content root is a harmless no-op row-wise.
    with Repo(src_repo, fsync=False) as s:
        again = s.sync_version(dst_inc, N_VERSIONS)
    check(again.already_synced and again.target_version_id == 2,
          "re-publishing the same version does not add a duplicate row",
          f"target v{again.target_version_id} already_synced={again.already_synced}")
    with Repo(dst_inc, fsync=False) as d:
        check(len(d.list_versions()) == 2, "target still has exactly two versions")

    # ------------------------------------------------------------------
    section("3. pause after acceptance: delete source version mid-sync, "
            "GC both sides, resume -> complete target")
    # Source side: an extra 1 MiB exclusive version to be reclaimed.
    unique_src = work / "unique-src"
    (unique_src / "data").mkdir(parents=True)
    unique_blob = os.urandom(1 * MIB)
    (unique_src / "data" / "exclusive.bin").write_bytes(unique_blob)
    with Repo(src_repo, fsync=False) as s:
        unique_vid = s.archive(unique_src, note="sync-gc-unique")
    shutil.rmtree(unique_src, ignore_errors=True)

    # Target side: a junk version with 1 MiB exclusive payload, deleted
    # before the sync starts so target GC has unrelated data to reclaim.
    dst_pause = work / "dst-pause"
    junk_src = work / "junk-src"
    (junk_src / "data").mkdir(parents=True)
    junk_blob = os.urandom(1 * MIB)
    (junk_src / "data" / "junk.bin").write_bytes(junk_blob)
    with Repo(dst_pause, fsync=False) as d:
        junk_vid = d.archive(junk_src, note="junk-to-gc")
        d.delete_version(junk_vid)
    shutil.rmtree(junk_src, ignore_errors=True)

    marker = work / "SYNC-PAUSE"
    marker.touch()
    holder: dict = {}

    def paused_sync() -> None:
        try:
            with Repo(src_repo, fsync=False, pause_marker=marker) as r:
                holder["result"] = r.sync_version(dst_pause, N_VERSIONS)
        except BaseException as exc:  # noqa: BLE001 - reported to main
            holder["error"] = exc

    t = threading.Thread(target=paused_sync, daemon=True)
    t.start()
    time.sleep(2.0)  # let registration/planning/pinning reach the pause point
    check(t.is_alive(), "paused sync thread is alive while marker is set")

    with Repo(src_repo, fsync=False) as s:
        s.delete_version(N_VERSIONS)       # the very version being synced
        s.delete_version(unique_vid)       # unrelated exclusive version
        gc_src = s.gc()
    check(gc_src.reclaimed_bytes >= 1 * MIB,
          "source GC reclaims unrelated 1 MiB exclusive data while sync is pinned",
          f"{gc_src.reclaimed_objects} objects, "
          f"{gc_src.reclaimed_bytes / MIB:.2f} MiB")

    with Repo(dst_pause, fsync=False) as d:
        gc_dst = d.gc()
    check(gc_dst.reclaimed_bytes >= 1 * MIB,
          "target GC reclaims its deleted junk version while sync is pinned",
          f"{gc_dst.reclaimed_objects} objects, "
          f"{gc_dst.reclaimed_bytes / MIB:.2f} MiB")

    check(t.is_alive(), "sync still paused after both GCs")
    marker.unlink()
    t.join(timeout=60)
    check(not t.is_alive(), "paused sync completes after marker cleared")
    check("error" not in holder, "paused sync raised no error",
          repr(holder.get("error")))
    pres: SyncResult | None = holder.get("result")
    check(pres is not None and not pres.already_synced,
          "paused sync produced a fresh target version",
          f"{pres}")

    with Repo(dst_pause, fsync=False) as d:
        rows = d.list_versions()
        check(len(rows) == 1 and rows[0].note == "v97",
              "target lists exactly the resumed import (its own id numbering)",
              str([(v.id, v.note) for v in rows]))
        out_pause = work / "restored-paused"
        rres = d.restore("latest", out_pause)
        check(rres.ok, "resumed sync target restores with no affected paths",
              f"{len(rres.affected)} affected")
        gc_after = d.gc()
    quiet_verify_tree(out_pause, ref97, "pause-resumed-target")
    shutil.rmtree(out_pause, ignore_errors=True)
    check(gc_after.reclaimed_objects == 0,
          "post-sync target GC finds the published graph complete",
          f"{gc_after.reclaimed_objects} reclaimed")

    # Source side: once the sync op has ended its pins, the deleted v97's
    # exclusive objects are collectable too.
    with Repo(src_repo, fsync=False) as s:
        gc_src_after = s.gc()
    check(gc_src_after.reclaimed_objects > 0,
          "source GC reclaims the deleted synced version after sync ends",
          f"{gc_src_after.reclaimed_objects} objects")

    # The concurrent pause-time GC must never damage surviving versions on
    # the source side: v96 (the previous version) still restores byte-perfect,
    # including the base pages that v97's delta superseded.
    ref96 = build_reference(work, N_VERSIONS - 1, seed)
    src_surv_out = work / "restored-src-survivor-v96"
    with Repo(src_repo, fsync=False) as s:
        rres = s.restore(N_VERSIONS - 1, src_surv_out)
        check(rres.ok, "surviving source v96 restores after concurrent pause-GC",
              f"{len(rres.affected)} affected")
    quiet_verify_tree(src_surv_out, ref96, "source-survivor-v96")
    shutil.rmtree(src_surv_out, ignore_errors=True)
    shutil.rmtree(ref96, ignore_errors=True)
    shutil.rmtree(ref97, ignore_errors=True)

    # ------------------------------------------------------------------
    section("4. SIGKILL mid-write (source version retained), reopen, retry")
    kill_work = work / "kill-case"
    kill_tree = kill_work / "src-tree"
    kill_repo = kill_work / "src-repo"
    kill_dst = kill_work / "dst-repo"
    (kill_tree / "data").mkdir(parents=True)
    big_size = 64 * MIB
    big_blob = os.urandom(big_size)
    (kill_tree / "data" / "big.bin").write_bytes(big_blob)
    (kill_tree / "note.txt").write_text("kill-case source\n", encoding="utf-8")
    with Repo(kill_repo, fsync=False) as s:
        kill_vid = s.archive(kill_tree, note="kill-case")
    check(kill_vid == 1, "kill-case source has one retained version")

    env = dict(os.environ, PYTHONPATH=str(PROJECT))
    proc = subprocess.Popen(
        [sys.executable, "-u", "-m", "snaplib.cli", "--no-fsync",
         "sync", str(kill_repo), str(kill_dst), "latest"],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    deadline = time.time() + 90
    killed = False
    while time.time() < deadline:
        if proc.poll() is not None:
            break
        n_obj = 0
        obj_root = kill_dst / "objects"
        if obj_root.is_dir():
            n_obj = sum(1 for p in obj_root.rglob("*") if p.is_file())
        if n_obj >= 1024:  # ~4 MiB of the 64 MiB payload is on disk
            proc.send_signal(signal.SIGKILL)
            killed = True
            break
        time.sleep(0.02)
    if not killed and proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
        killed = True
    out, err = proc.communicate(timeout=15)
    kill_detail = f"returncode={proc.returncode}"
    if proc.returncode not in (-signal.SIGKILL, -9):
        kill_detail += f" stderr={err[-300:]}"
    check(killed and proc.returncode is not None and proc.returncode < 0,
          "sync subprocess force-killed after writing partial objects",
          kill_detail)

    with Repo(kill_dst, fsync=False, liveness_seconds=1.0) as d:
        check(d.list_versions() == [],
              "reopened target shows no incomplete version after SIGKILL")
        dl = time.time() + 10
        while time.time() < dl and not d.index.stale_op_ids():
            time.sleep(0.2)
        gk = d.gc()
        check(gk.removed_stale_ops >= 1,
              "GC reaps the killed sync operation after heartbeat expiry",
              f"{gk.removed_stale_ops} stale ops")
        orphans = list((kill_dst / "tmp").glob("obj-*"))
        check(not orphans, "GC removes orphaned staging files from killed write",
              f"{len(orphans)} left")

    # Retry the same sync through the CLI entry: object writes are idempotent
    # and exactly one complete version row must be committed.
    retry = run_cli(
        ["--no-fsync", "sync", str(kill_repo), str(kill_dst), "latest"],
        timeout=180,
    )
    check(retry.returncode == 0 and "synced source v1 -> target v1" in retry.stdout,
          "retry sync completes via CLI",
          (retry.stdout or retry.stderr)[-300:])

    with Repo(kill_dst, fsync=False) as d:
        rows = d.list_versions()
        check(len(rows) == 1 and rows[0].id == 1 and rows[0].note == "kill-case",
              "retry leaves exactly one complete imported version",
              str([(v.id, v.note) for v in rows]))
        kill_out = kill_work / "restored"
        try:
            rres = d.restore("latest", kill_out)
            restore_ok = rres.ok
            affected = rres.affected
        except Exception as exc:  # noqa: BLE001
            restore_ok = False
            affected = [f"raised {type(exc).__name__}: {exc}"]
        check(restore_ok, "retried import restores cleanly",
              f"{len(affected)} affected/errors")

    restored_big = kill_out / "data" / "big.bin"
    if restored_big.is_file():
        h_src = hashlib.blake2b(big_blob).digest()
        h_dst = hashlib.blake2b(restored_big.read_bytes()).digest()
        check(restored_big.stat().st_size == big_size and h_src == h_dst,
              "killed-then-retried import payload is byte-identical",
              f"{restored_big.stat().st_size / MIB:.0f} MiB")
        check((kill_out / "note.txt").read_text(encoding="utf-8") == "kill-case source\n",
              "companion file restored")
    else:
        check(False, "killed-then-retried import payload is byte-identical",
              "restored big.bin missing")
    shutil.rmtree(kill_work, ignore_errors=True)

    # ------------------------------------------------------------------
    section("5. library path entry + CLI sync on a tiny fresh pair")
    mini_src = work / "mini-src"
    (mini_src / "sub").mkdir(parents=True)
    (mini_src / "hello.txt").write_text("hello sync\n", encoding="utf-8")
    (mini_src / "sub" / "a.txt").write_text("alpha\n", encoding="utf-8")
    mini_repo = work / "mini-repo"
    with Repo(mini_repo, fsync=False) as r:
        r.archive(mini_src, note="mini")

    mini_dst_cli = work / "mini-dst-cli"
    mc = run_cli(["--no-fsync", "sync", str(mini_repo), str(mini_dst_cli), "1"])
    check(mc.returncode == 0 and "synced source v1 -> target v1" in mc.stdout,
          "CLI sync works on a fresh empty target",
          (mc.stdout or mc.stderr)[-200:])
    with Repo(mini_dst_cli, fsync=False) as d:
        check([v.note for v in d.list_versions()] == ["mini"],
              "CLI-synced version listed by target entry")
        mout = work / "mini-out"
        rr = d.restore(1, mout)
        check(rr.ok and (mout / "hello.txt").read_text() == "hello sync\n"
              and (mout / "sub/a.txt").read_text() == "alpha\n",
              "CLI-synced tiny tree restores byte-correct")
    shutil.rmtree(mout, ignore_errors=True)

    mini_dst_lib = work / "mini-dst-lib"
    mr = sync_repositories(str(mini_repo), str(mini_dst_lib), "latest")
    check(mr.target_version_id == 1 and mr.data_blocks == 2,
          "module-level sync_repositories(paths) entry works",
          f"target v{mr.target_version_id}, {mr.data_blocks} pages")
    with Repo(mini_dst_lib, fsync=False) as d:
        check(len(d.list_versions()) == 1, "library path sync commits one version")

    # Same-repo guard.
    with Repo(mini_repo, fsync=False) as r:
        try:
            r.sync_version(mini_repo, 1)
            guard = False
        except Exception as exc:  # noqa: BLE001
            guard = type(exc).__name__ == "SnapshotError"
    check(guard, "syncing a repo onto itself is rejected")

    # ------------------------------------------------------------------
    summary()
    return 0 if all(ok for ok, _, _ in RESULTS) else 1


def summary() -> None:
    elapsed = time.time() - START
    passed = sum(1 for ok, _, _ in RESULTS if ok)
    failed = len(RESULTS) - passed
    section(f"summary: {passed} passed, {failed} failed, {elapsed:.1f}s")
    if failed:
        print("failed checks:")
        for ok, name, detail in RESULTS:
            if not ok:
                print(f"  - {name} {detail}")


if __name__ == "__main__":
    raise SystemExit(main())
