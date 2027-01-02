"""Local-only release handle.

Observes the ``ReleaseAdapter`` protocol with a plain sqlite file: no
sync, no publish, no network — ever. Production home of local-only
tablesets (``publish_to_github=False``); the pipeline routes publishing
tablesets to the real ``SQLiteReleaseAdapter`` instead.

Dev mode mirrors the release adapter's sandbox semantics: reads and writes
route to ``<db_dir>/.dev_sandbox/<db_id>.dev.sqlite``, seeded from the
local production database when present, so ``--dev`` never mutates
production local data.
"""

from __future__ import annotations

import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from eco_pipeline.sqlite_release.exceptions import (
    DatabaseNotFoundError,
    DevModeRequiredError,
)

_DB_ID_RE = re.compile(r"^[a-z0-9-]+$")
_SQLITE_COMPANIONS = ("", "-wal", "-shm", "-journal")


class LocalReleaseAdapter:
    """Plain-file handle: ``read_path``/``write_path`` yield the active path."""

    def __init__(self, path: str | Path, *, db_id: str, dev_mode: bool = False) -> None:
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        self._path = Path(path)
        self.db_id = db_id
        self.dev_mode = bool(dev_mode)
        if self.dev_mode:
            self._seed_from_production()

    @property
    def db_path(self) -> Path:
        """Production database path."""
        return self._path

    @property
    def sandbox_path(self) -> Path:
        """Dev-mode copy (never published, never synced)."""
        return self._path.parent / ".dev_sandbox" / f"{self.db_id}.dev.sqlite"

    @property
    def active_db_path(self) -> Path:
        """Path the context managers yield: sandbox in dev, production otherwise."""
        return self.sandbox_path if self.dev_mode else self._path

    def _seed_from_production(self) -> None:
        """Copy-on-write seed: create the sandbox from production once."""
        if self.sandbox_path.exists() or not self._path.exists():
            return
        self.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(self._path, self.sandbox_path)

    @contextmanager
    def read_path(self, sync: bool = True) -> Iterator[Path]:
        """Yield the database path for reading (no sync — nothing remote)."""
        del sync
        if self.dev_mode:
            self._seed_from_production()
            yield self.sandbox_path
            return
        yield self._path

    @contextmanager
    def write_path(self, *, defer_publish: bool = False) -> Iterator[Path]:
        """Yield the active database path for writing (never publishes on exit).

        ``defer_publish`` is accepted for adapter parity; local-only handles
        never publish remotely.
        """
        del defer_publish
        if self.dev_mode:
            self._seed_from_production()
            self.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
            yield self.sandbox_path
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        yield self._path

    def publish(self) -> None:
        """Local-only handle: publish is a no-op."""

    def resync(self) -> None:
        """Reset the sandbox from the local production database."""
        if not self.dev_mode:
            raise DevModeRequiredError("resync() is dev-only; production is never deleted")
        self._purge_sandbox_files()
        if not self._path.exists():
            raise DatabaseNotFoundError(
                f"nothing to resync from: no local database at {self._path}"
            )
        self._seed_from_production()

    def purge(self) -> None:
        """Delete the sandbox database (never touches production)."""
        if not self.dev_mode:
            raise DevModeRequiredError("purge() is dev-only; production is never deleted")
        self._purge_sandbox_files()

    def _purge_sandbox_files(self) -> None:
        """Remove the sandbox ``.sqlite`` plus any ``-wal``/``-shm``/``-journal``."""
        for suffix in _SQLITE_COMPANIONS:
            Path(str(self.sandbox_path) + suffix).unlink(missing_ok=True)


__all__ = ["LocalReleaseAdapter"]
