"""Exception hierarchy for the SQLite release adapter.

All adapter errors derive from :class:`SQLiteAdapterError` so callers can
catch the whole family with one clause and refine from there.
"""

from __future__ import annotations


class SQLiteAdapterError(Exception):
    """Base class for every error raised by ``sqlite_release``."""


class DatabaseNotFoundError(SQLiteAdapterError):
    """Neither a local database nor a remote release exists.

    Raised by ``connect(create_if_missing=False)`` when there is nothing
    to open. The ``create_if_missing=True`` opt-in guards against typos
    in ``db_id`` silently publishing a brand-new empty database.
    """


class DirtyGitRepoError(SQLiteAdapterError):
    """The analysis repository has uncommitted changes.

    Raised before any production write path (``write_path`` entry,
    ``save``, bootstrap creation): publishing from a dirty tree would
    record a ``git_commit`` that does not reproduce the published bytes.
    """


class StaleCodeError(SQLiteAdapterError):
    """Local code is behind the code that produced the remote dataset.

    Raised without downloading or modifying any local files when the
    remote release's ``git_commit`` is neither a direct ancestor of local
    ``HEAD`` nor part of a merged PR whose merge commit is in that history.
    """


class RemoteConflictError(SQLiteAdapterError):
    """The remote moved while this process was working, or clocks skewed.

    Raised by ``save()`` when the rolling release changed since the last
    sync (sidecar base hash mismatch) or the new metadata timestamp is
    not newer than the remote one.
    """


class DevModeError(SQLiteAdapterError):
    """A production-only operation was called in ``dev_mode=True``.

    Applies to ``sync()`` and ``save()``: the sandbox never publishes.
    """


class DevModeRequiredError(SQLiteAdapterError):
    """A dev-only operation was called with ``dev_mode=False``.

    Applies to ``resync()`` and ``purge()``: production data is never
    deleted by a sandbox helper.
    """


class ChecksumMismatchError(SQLiteAdapterError):
    """A downloaded or decompressed payload failed SHA-256 verification.

    Raised before the payload touches the production path: the suspect
    bytes stay in a ``.tmp`` file, which is removed.
    """


class GitHubAPIError(SQLiteAdapterError):
    """A GitHub REST call failed (status, URL, and message attached)."""

    def __init__(self, status: int, url: str, message: str) -> None:
        super().__init__(f"GitHub API {status} for {url}: {message}")
        self.status = status
        self.url = url
        self.message = message
