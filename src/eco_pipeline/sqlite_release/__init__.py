"""Generic SQLite System-of-Record release plumbing."""

from .adapter import SQLiteReleaseAdapter
from .exceptions import (
    ChecksumMismatchError,
    DatabaseNotFoundError,
    DevModeError,
    DevModeRequiredError,
    DirtyGitRepoError,
    GitHubAPIError,
    RemoteConflictError,
    SQLiteAdapterError,
    StaleCodeError,
)
from .types import AdapterStatus, ReleaseInfo, ReleaseMetadata

__all__ = [
    "AdapterStatus",
    "ChecksumMismatchError",
    "DatabaseNotFoundError",
    "DevModeError",
    "DevModeRequiredError",
    "DirtyGitRepoError",
    "GitHubAPIError",
    "ReleaseInfo",
    "ReleaseMetadata",
    "RemoteConflictError",
    "SQLiteAdapterError",
    "SQLiteReleaseAdapter",
    "StaleCodeError",
]
