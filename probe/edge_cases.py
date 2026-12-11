"""Edge-case checks for delta-chain compaction and precise pinning."""
from __future__ import annotations

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path("/workspace/snaplib-project")
sys.path.insert(0, str(PROJECT))

from snaplib import Repo  # noqa: E402
from snaplib import codecs  # noqa: E402

MIB = 1024 ** 2
PAGE = 4096
PASS = 0
FAIL = 0


def check(ok, name, detail=""):
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name}" + (f"  ({detail})" if detail else ""))
    else:
        FAIL += 1
        print(f"  [FAIL] {name}  ({detail})")


def dir_bytes(p):
    return sum(f.stat().st_size for r, _, fs in os.walk(p) for f in
               (Path(r) / x for x in fs))


def make_tree(root: Path, seed=1):
    (root / "d").mkdir(parents=True)
    img = root / "d" / "disk.img"
    rng = random.Random(seed)
    pages = list(range((8 * MIB) // PAGE))
    rng.shuffle(pages)
    written = sorted(pages[:1024])
    batch = sorted(written[:512])
    fd = os.open(img, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    os.ftruncate(fd, 8 * MIB)
    for p in written:
        os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
    os.close(fd)
    # companion files: regular, hard link, symlink
    conf = root / "vm.conf"
    conf.write_text("name=vm\n")
    os.link(conf, root / "hard.conf")
    (root / "magic").symlink_to("vm.conf")
    return img, batch, rng


def rewrite(img, batch, rng):
    fd = os.open(img, os.O_RDWR)
    for p in batch:
        os.pwrite(fd, rng.randbytes(PAGE), p * PAGE)
    os.close(fd)


def main():
    work = Path(tempfile.mkdtemp(prefix="edge-", dir="/tmp"))
    try:
        # --- repeated delete/GC cycles leave every retained version restorable
        print("== repeated delete/GC cycles ==")
        src = work / "src"; repo = work / "repo"
        img, batch, rng = make_tree(src)
        with Repo(repo, fsync=False) as r:
            r.archive(src, note="v1")
            for v in range(2, 7):
                rewrite(img, batch, rng)
                r.archive(src, note=f"v{v}")
        # delete versions one at a time, GC each time, always check survivors
        for victim in (1, 2, 3, 4, 5):
            with Repo(repo, fsync=False) as r:
                r.delete_version(victim)
                r.gc()
                survivors = [v.id for v in r.list_versions()]
                check(victim not in survivors, f"v{victim} gone after delete")
                # every surviving version restores with no affected paths
                for sid in survivors:
                    out = work / f"out-{sid}-after-{victim}"
                    res = r.restore(sid, out)
                    check(res.ok, f"v{sid} restores clean after v{victim} GC",
                          str(res.affected))
                    # hard link preserved
                    ino1 = (out / "vm.conf").stat().st_ino
                    ino2 = (out / "hard.conf").stat().st_ino
                    check(ino1 == ino2, f"v{sid} hard links share inode")
                    check(os.readlink(out / "magic") == "vm.conf",
                          f"v{sid} symlink preserved")
                    shutil.rmtree(out, ignore_errors=True)

        # --- GC with no deletion is a no-op (no spurious compaction)
        print("== GC without any delete ==")
        repo2 = work / "repo2"; src2 = work / "src2"
        img2, batch2, rng2 = make_tree(src2, seed=2)
        with Repo(repo2, fsync=False) as r:
            r.archive(src2)
            rewrite(img2, batch2, rng2); r.archive(src2)
            before = set(r.store.all_ids())
            res = r.gc()
            after = set(r.store.all_ids())
            check(res.reclaimed_objects == 0, "no-delete GC reclaims nothing",
                  str(res.reclaimed_objects))
            check(before == after, "object set unchanged by no-delete GC")
            check(not r.index.compaction_due(), "no compaction flag set")
            # heads remain deltas (compaction only runs after a delete)
            root_id = r.index.latest_version_id()
            row = r.index.get_version(root_id)

            def find_file_head(tree_id, name):
                tr = codecs.decode(r.store.get(tree_id))
                for e in tr.entries:
                    if e.kind == codecs.KIND_DIR:
                        found = find_file_head(e.ref, name)
                        if found is not None:
                            return found
                    elif e.kind == codecs.KIND_FILE and e.name == name:
                        return e.ref
                return None

            head_id = find_file_head(row.root_id, "disk.img")
            check(head_id is not None, "located disk.img head")
            check(isinstance(codecs.decode(r.store.get(head_id)),
                             codecs.DeltaManifest),
                  "head stays a delta when nothing was deleted")

        # --- crash-safety: SIGKILL during a compacting GC, reopen must be sane
        print("== SIGKILL mid-compacting-GC ==")
        repo3 = work / "repo3"; src3 = work / "src3"
        img3, batch3, rng3 = make_tree(src3, seed=3)
        with Repo(repo3, fsync=False) as r:
            r.archive(src3)
            for v in range(2, 5):
                rewrite(img3, batch3, rng3); r.archive(src3)
            r.delete_version(1); r.delete_version(2)
        marker = work / "GCPAUSE"; marker.touch()
        env = dict(os.environ, PYTHONPATH=str(PROJECT))
        proc = subprocess.Popen(
            [sys.executable, "-u", "-m", "snaplib.cli", "--no-fsync",
             "--liveness", "5", "--pause-marker", str(marker),
             "gc", str(repo3)],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # GC pauses during its traversal; kill it after it starts.
        time.sleep(2.0)
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
        marker.unlink()
        with Repo(repo3, fsync=False, liveness_seconds=1.0) as r:
            # wait for the killed gc op to go stale, then run a clean GC
            deadline = time.time() + 10
            while time.time() < deadline and not r.index.stale_op_ids():
                time.sleep(0.1)
            res = r.gc()
            listed = [v.id for v in r.list_versions()]
            check(listed == [3, 4], "versions intact after killed GC", str(listed))
            for sid in listed:
                out = work / f"crash-out-{sid}"
                rr = r.restore(sid, out)
                check(rr.ok, f"v{sid} restores after crash+GC", str(rr.affected))
                shutil.rmtree(out, ignore_errors=True)
            check(dir_bytes(repo3) <= 10 * MIB,
                  "post-crash repo stays compact",
                  f"{dir_bytes(repo3)/MIB:.2f} MiB")

        print(f"\n{PASS} passed, {FAIL} failed")
        return 1 if FAIL else 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
