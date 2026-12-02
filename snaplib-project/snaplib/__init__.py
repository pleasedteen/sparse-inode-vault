"""snaplib — single-machine content-addressed snapshot repository."""

from .errors import (
    CorruptRepository,
    GCFailed,
    RestoreFailed,
    SnapshotError,
    VersionNotFound,
)
from .repo import (
    GCResult,
    InspectionFinding,
    InspectionReport,
    Repo,
    RestoreResult,
    VersionInfo,
)

__all__ = [
    "Repo",
    "VersionInfo",
    "RestoreResult",
    "GCResult",
    "InspectionReport",
    "InspectionFinding",
    "SnapshotError",
    "VersionNotFound",
    "CorruptRepository",
    "RestoreFailed",
    "GCFailed",
]
__version__ = "1.0.0"
