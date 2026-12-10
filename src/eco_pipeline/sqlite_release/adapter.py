"""SQLite Release Adapter: facade over Git-tracked GitHub Releases sync.

``SQLiteReleaseAdapter.connect(...)`` is the sole public entry point.
``__init__`` does pure attribute wiring only — no disk, Git, or network
I/O — so every side effect lives in an explicit lifecycle method and is
testable in isolation.
"""

from __future__ import annotations

import re
from pathlib import Path

from .file_archive import _FileArchiveManager
from .git_inspector import _GitInspector
from .state_tracker import _StateTracker

_DB_ID_RE = re.compile(r"^[a-z0-9-]+$")


class SQLiteReleaseAdapter:
    """Durable local SQLite database synced via GitHub Releases."""

    def __init__(
        self,
        *,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int = 7,
        github_token: str,
        code_repo_path: Path | str,
        dev_mode: bool = False,
    ) -> None:
        """Wire attributes and collaborators; performs no I/O."""
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        if min_days_between_releases < 0:
            raise ValueError("min_days_between_releases must be >= 0")
        self.db_path = Path(db_path)
        self.github_repo = github_repo
        self.db_id = db_id
        self.min_days_between_releases = min_days_between_releases
        self.github_token = github_token
        self.code_repo_path = Path(code_repo_path)
        self.dev_mode = dev_mode
        self.git = _GitInspector(self.code_repo_path)
        self.files = _FileArchiveManager()
        self.state = _StateTracker()

    @property
    def rolling_tag(self) -> str:
        """Rolling release tag holding the newest state (``{db_id}-latest``)."""
        return f"{self.db_id}-latest"

    @property
    def sidecar_path(self) -> Path:
        """Local sync-baseline file (``.{db_id}.state.json`` by the database)."""
        return self.db_path.parent / f".{self.db_id}.state.json"

    @property
    def sandbox_path(self) -> Path:
        """Dev-mode database copy (never published, never synced)."""
        return self.db_path.parent / ".dev_sandbox" / f"{self.db_id}.dev.sqlite"

    @property
    def active_db_path(self) -> Path:
        """Path the context managers yield: sandbox in dev, production otherwise."""
        return self.sandbox_path if self.dev_mode else self.db_path

    def snapshot_tag(self, date_str: str) -> str:
        """Immutable snapshot tag for a ``YYYY-MM-DD`` date (``{db_id}-{date}``)."""
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", date_str):
            raise ValueError(f"invalid snapshot date {date_str!r}: want YYYY-MM-DD")
        return f"{self.db_id}-{date_str}"

    @classmethod
    def connect(
        cls,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int = 7,
        github_token: str = "",
        code_repo_path: Path | str = ".",
        dev_mode: bool = False,
        create_if_missing: bool = False,
    ) -> SQLiteReleaseAdapter:
        """Create an adapter (full lifecycle lands in Phase 2)."""
        raise NotImplementedError("connect() lands in Phase 2")
