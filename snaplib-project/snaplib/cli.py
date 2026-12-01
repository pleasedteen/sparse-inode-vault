"""Command-line interface for snaplib.

Examples
--------
python -m snaplib archive  ./repo ./src --note build-42
python -m snaplib versions ./repo
python -m snaplib restore  ./repo latest ./out
python -m snaplib delete   ./repo 3
python -m snaplib gc       ./repo
"""

from __future__ import annotations

import argparse
import sys
import time

from .errors import SnapshotError, VersionNotFound
from .repo import Repo


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="snaplib", description=__doc__)
    p.add_argument("--no-fsync", action="store_true",
                   help="skip fsync on object writes (faster, tests only)")
    p.add_argument("--liveness", type=float, default=30.0,
                   help="seconds without a heartbeat before an op is stale")
    p.add_argument("--pause-marker", default=None,
                   help="while this file exists, archive/restore blocks "
                        "(heartbeat keeps running); used by interruption tests")
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("archive", help="snapshot a source directory")
    a.add_argument("repo")
    a.add_argument("source")
    a.add_argument("--note", default="")

    v = sub.add_parser("versions", help="list committed versions")
    v.add_argument("repo")

    r = sub.add_parser("restore", help="restore a version into a new directory")
    r.add_argument("repo")
    r.add_argument("version")
    r.add_argument("target")

    d = sub.add_parser("delete", help="delete a version row (space freed via gc)")
    d.add_argument("repo")
    d.add_argument("version", type=int)

    g = sub.add_parser("gc", help="reclaim objects unreachable from live roots")
    g.add_argument("repo")

    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        with Repo(args.repo, liveness_seconds=args.liveness,
                  fsync=not args.no_fsync,
                  pause_marker=args.pause_marker) as repo:
            if args.cmd == "archive":
                vid = repo.archive(args.source, note=args.note)
                print(f"archived version {vid}")
            elif args.cmd == "versions":
                rows = repo.list_versions()
                if not rows:
                    print("(no versions)")
                for r in rows:
                    ts = time.strftime("%Y-%m-%d %H:%M:%S",
                                       time.localtime(r.created_at))
                    note = f"  {r.note}" if r.note else ""
                    print(f"v{r.id:<4d} {ts}{note}")
            elif args.cmd == "restore":
                result = repo.restore(args.version, args.target)
                print(f"restored version {result.version_id} -> {args.target}")
                print(f"  files recovered: {len(result.restored)}")
                if result.affected:
                    print("  AFFECTED PATHS (payload missing/corrupt):")
                    for p in result.affected:
                        print(f"    - {p}")
                    return 2
            elif args.cmd == "delete":
                repo.delete_version(args.version)
                print(f"deleted version {args.version}")
            elif args.cmd == "gc":
                res = repo.gc()
                print(
                    f"gc: reclaimed {res.reclaimed_objects} objects, "
                    f"{res.reclaimed_bytes} bytes "
                    f"(objects {res.live_objects_before} -> "
                    f"{res.live_objects_after}, stale ops removed: "
                    f"{res.removed_stale_ops})"
                )
    except VersionNotFound as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3
    except SnapshotError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
