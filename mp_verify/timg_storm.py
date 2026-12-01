"""Ad-hoc multi-process storm: many archivers archive the SAME t.img source
while restorers verify bytes, a deleter removes versions and two GCs sweep.
Uses fork() processes with independent Repo instances (true process
boundaries, separate SQLite connections and lock fds)."""
from __future__ import annotations

import multiprocessing as mp
import os
import random
import shutil
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, "/workspace/snaplib-project")
from snaplib import Repo, VersionNotFound  # noqa: E402

WORK = Path("/tmp/timg-storm")
REPO = WORK / "repo"
SRC = WORK / "src"
TIMG = Path("/workspace/tmp5xy6a808/t.img")


def setup() -> None:
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    SRC.mkdir(parents=True)
    shutil.copy(TIMG, SRC / "t.img")
    (SRC / "small.txt").write_text("storm\n")


def archiver(wid: int, deadline: float, stats) -> None:
    with Repo(REPO, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline:
            try:
                r.archive(SRC, note=f"timg-{wid}")
                stats["archived"] += 1
            except BaseException as exc:  # noqa: BLE001
                stats["errors"].append(
                    f"arch {wid}: {exc!r}\n{traceback.format_exc()}")
            time.sleep(random.uniform(0.01, 0.05))


def restorer(wid: int, deadline: float, stats) -> None:
    outroot = WORK / "outs"
    outroot.mkdir(exist_ok=True)
    n = 0
    want_img = (SRC / "t.img").read_bytes()
    with Repo(REPO, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline:
            n += 1
            try:
                vs = r.list_versions()
                if not vs:
                    time.sleep(0.05)
                    continue
                vid = random.choice(vs).id
                out = outroot / f"r{wid}-{n}"
                shutil.rmtree(out, ignore_errors=True)
                try:
                    res = r.restore(vid, out)
                except VersionNotFound:
                    stats["refused"] += 1
                    continue
                if not res.ok:
                    stats["errors"].append(
                        f"restore {wid} v{vid} affected={res.affected[:3]}")
                    continue
                if (out / "t.img").read_bytes() != want_img:
                    stats["errors"].append(f"restore {wid} v{vid} t.img mismatch")
                if (out / "small.txt").read_text() != "storm\n":
                    stats["errors"].append(f"restore {wid} v{vid} small mismatch")
                stats["restored"] += 1
                shutil.rmtree(out, ignore_errors=True)
            except BaseException as exc:  # noqa: BLE001
                stats["errors"].append(f"restorer {wid} n={n}: {exc!r}")


def deleter(deadline: float, stats) -> None:
    with Repo(REPO, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline:
            try:
                vs = r.list_versions()
                if len(vs) > 12:
                    try:
                        r.delete_version(random.choice(vs).id)
                        stats["deleted"] += 1
                    except VersionNotFound:
                        stats["gone"] += 1
                time.sleep(random.uniform(0.05, 0.2))
            except BaseException as exc:  # noqa: BLE001
                stats["errors"].append(f"deleter: {exc!r}")


def gcer(wid: int, deadline: float, stats) -> None:
    with Repo(REPO, fsync=False, liveness_seconds=6.0) as r:
        while time.time() < deadline:
            try:
                res = r.gc()
                stats["gc_runs"] += 1
                stats["gc_reclaimed"] += res.reclaimed_objects
                time.sleep(0.05)
            except BaseException as exc:  # noqa: BLE001
                stats["errors"].append(f"gc {wid}: {exc!r}")
                time.sleep(0.2)


def main() -> int:
    dur = float(sys.argv[1]) if len(sys.argv) > 1 else 30.0
    setup()
    mgr = mp.Manager()
    stats = mgr.dict(archived=0, restored=0, refused=0, deleted=0, gone=0,
                     gc_runs=0, gc_reclaimed=0)
    stats["errors"] = mgr.list()
    deadline = time.time() + dur
    procs = []
    for i in range(4):
        p = mp.Process(target=archiver, args=(i, deadline, stats), daemon=True)
        p.start(); procs.append(("arch", i, p))
    for i in range(3):
        p = mp.Process(target=restorer, args=(i, deadline, stats), daemon=True)
        p.start(); procs.append(("rest", i, p))
    p = mp.Process(target=deleter, args=(deadline, stats), daemon=True)
    p.start(); procs.append(("del", 0, p))
    for i in range(2):
        p = mp.Process(target=gcer, args=(i, deadline, stats), daemon=True)
        p.start(); procs.append(("gc", i, p))
    for _role, _i, p in procs:
        p.join(timeout=dur + 60)
        if p.is_alive():
            p.terminate()
            p.join(5)
    print("STORM STATS:", dict(stats), flush=True)
    if stats["errors"]:
        print("ERRORS:")
        for e in list(stats["errors"])[:20]:
            print("  -", e)
        return 1

    # Final: verify every surviving version against the shared source.
    want = (SRC / "t.img").read_bytes()
    bad = 0
    with Repo(REPO, fsync=False) as r:
        vs = r.list_versions()
        print(f"surviving versions: {len(vs)}")
        for v in vs:
            out = WORK / "final" / f"v{v.id}"
            shutil.rmtree(out, ignore_errors=True)
            try:
                res = r.restore(v.id, out)
            except VersionNotFound:
                continue
            if not res.ok or (out / "t.img").read_bytes() != want:
                bad += 1
                print(f"  FINAL FAIL v{v.id} ok={res.ok} affected={res.affected[:3]}")
            shutil.rmtree(out, ignore_errors=True)
        r.gc()
    print("STORM RESULT:", "PASS" if bad == 0 else f"FAIL bad={bad}")
    return 0 if bad == 0 else 1


if __name__ == "__main__":
    import os  # noqa: E402
    raise SystemExit(main())
