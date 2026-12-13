"""Local-only release handle (Phase 3).

Observes the ``ReleaseAdapter`` protocol with a plain sqlite file: no
sync, no publish, no network — ever. Production home of local-only
tablesets (``publish_to_github=False``); the pipeline routes publishing
tablesets to the real ``SQLiteReleaseAdapter`` instead.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

_DB_ID_RE = re.compile(r"^[a-z0-9-]+$")


class LocalReleaseAdapter:
    """Plain-file handle: ``read_path``/``write_path`` yield the path."""

    def __init__(self, path: str | Path, *, db_id: str) -> None:
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        self._path = Path(path)
        self.db_id = db_id

    @contextmanager
    def read_path(self) -> Iterator[Path]:
        """Yield the database path for reading (no sync — nothing remote)."""
        yield self._path

    @contextmanager
    def write_path(self) -> Iterator[Path]:
        """Yield the database path for writing (never publishes on exit)."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        yield self._path


__all__ = ["LocalReleaseAdapter"]
