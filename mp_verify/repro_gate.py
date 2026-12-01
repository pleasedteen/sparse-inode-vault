"""Deterministic reproducer: a GC whose mark snapshot is frozen while a new
archive publishes a whole new version must not sweep that version's objects.

Uses an in-process Gate as the GC pause event so the GC blocks *after* its
root snapshot but *before* traversal/sweep.  The archive runs concurrently.
Run against the pristine code to show the bug; against fixed code to show
the barrier protocol closes it.
"""
from __future__ import annotations
import hashlib, os, shutil, sys, threading, time
from pathlib import Path

PROJECT = Path("/workspace/snaplib-project")
sys.path.insert(0, str(PROJECT))
from snaplib import Repo  # noqa: E402

WORK = Path("/tmp/snap-repro-gate")


class Gate:
    """Starts in the 'marker present' (paused) state."""
    def __init__(self):
        self.paused = threading.Event(); self.paused.set()
        self.entered = threading.Event()
        self.released = threading.Event()
    def is_set(self):
        return self.paused.is_set()
    def wait(self, poll=0.1):
        self.entered.set()
        self.released.wait()
    def release(self):
        self.paused.clear()
        self.released.set()


def make_tree(root: Path, nfiles: int, seed: int):
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    rng_state = seed
    for i in range(nfiles):
        # deterministic pseudo-random 4KiB-ish content per file
        h = hashlib.blake2b(f"{seed}-{i}".encode(), digest_size=32).digest()
        data = (h * 128)[: 4096 + (i % 7) * 137]
        (root / f"file-{i:04d}.bin").write_bytes(data)


def main():
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    repo_dir = WORK / "repo"
    src0 = WORK / "src0"
    src1 = WORK / "src1"
    make_tree(src0, 128, seed=1)
    make_tree(src1, 192, seed=2)

    with Repo(repo_dir, fsync=False, liveness_seconds=30) as r:
        v0 = r.archive(src0, note="base")
    print(f"[setup] base version v{v0}")

    gate = Gate()
    gc_out = {}
    def run_gc():
        try:
            with Repo(repo_dir, fsync=False, pause_event=gate) as g:
                gc_out["res"] = g.gc()
        except BaseException as e:
            gc_out["err"] = repr(e)

    tgc = threading.Thread(target=run_gc, daemon=True)
    tgc.start()
    if not gate.entered.wait(10):
        print("FAIL: gc never reached pause gate"); return 2
    print("[race] GC is parked after its root snapshot; starting new archive")

    archive_err = {}
    def run_archive():
        try:
            with Repo(repo_dir, fsync=False) as a:
                gc_out["vid1"] = a.archive(src1, note="new-during-gc")
        except BaseException as e:
            archive_err["err"] = repr(e)

    ta = threading.Thread(target=run_archive, daemon=True)
    ta.start()
    time.sleep(1.0)  # let the archive get going (old code completes; new code blocks on barrier)
    print("[race] releasing GC gate")
    gate.release()
    tgc.join(30)
    ta.join(60)
    print("[race] gc result:", gc_out.get("res"), "gc err:", gc_out.get("err"))
    print("[race] archive vid:", gc_out.get("vid1"), "archive err:", archive_err)
    if tgc.is_alive() or ta.is_alive():
        print("FAIL: threads did not finish"); return 2
    if archive_err or gc_out.get("err"):
        print("FAIL: worker raised"); return 2

    vid1 = gc_out["vid1"]
    out = WORK / "restore-new"
    shutil.rmtree(out, ignore_errors=True)
    with Repo(repo_dir, fsync=False) as r:
        res = r.restore(vid1, out)
    print(f"[verify] restore v{vid1}: ok={res.ok} affected={len(res.affected)}")
    if res.affected:
        print("  affected:", res.affected[:10])
    # byte-compare every file against src1
    mismatches = []
    for p in sorted(src1.rglob("*")):
        if p.is_file():
            rel = p.relative_to(src1)
            q = out / rel
            if not q.is_file() or q.read_bytes() != p.read_bytes():
                mismatches.append(str(rel))
    print(f"[verify] content mismatches: {len(mismatches)}")
    ok = res.ok and not mismatches
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
