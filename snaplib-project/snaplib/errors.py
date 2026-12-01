"""Exception types used across snaplib."""


class SnapshotError(Exception):
    """Base class for all snaplib errors."""


class VersionNotFound(SnapshotError):
    """Raised when a version id does not exist (e.g. after deletion)."""


class CorruptRepository(SnapshotError):
    """Raised when repository metadata itself is damaged or inconsistent."""


class RestoreFailed(SnapshotError):
    """Raised for fatal restore problems unrelated to payload corruption.

    Payload-level corruption is *not* raised: :class:`~snaplib.repo.Repo.restore`
    returns a :class:`~snaplib.repo.RestoreResult` describing every affected
    path instead.
    """


class GCFailed(SnapshotError):
    """Raised when GC cannot establish a safe live set (e.g. a root object is
    itself missing). GC always aborts rather than sweeping an unknown graph."""
