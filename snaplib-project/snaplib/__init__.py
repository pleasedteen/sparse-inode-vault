"""snaplib — single-machine content-addressed snapshot repository."""

from .errors import (
    CorruptRepository,
    GCFailed,
    RestoreFailed,
    SnapshotError,
    VersionNotFound,
)
from .repo import GCResult, Repo, RestoreResult, VersionInfo
from .sync import (
    SyncResult,
    publish_version,
    sync_repo,
    sync_repositories,
    sync_version,
)

# Note: the ``snaplib.sync`` name is the :mod:`snaplib.sync` submodule itself;
# that module is also callable (``snaplib.sync(src, dst, version)``) via a
# small ModuleType subclass, so both module-style and function-style entry
# points work.  The plain function is exported as ``sync_version``.

__all__ = [
    "Repo",
    "VersionInfo",
    "RestoreResult",
    "GCResult",
    "SyncResult",
    "sync",
    "sync_version",
    "sync_repositories",
    "sync_repo",
    "publish_version",
    "SnapshotError",
    "VersionNotFound",
    "CorruptRepository",
    "RestoreFailed",
    "GCFailed",
]
__version__ = "1.0.0"
