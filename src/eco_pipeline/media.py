"""Media archive + read side (Phase 3: registration real, flows Slice 3).

``register_media_archive`` is declarative and factory-built; the handle
only records configuration until Stage-4 backfill lands. Transform-time
allocation (pending index rows, zero network) works against ``media_index``
from Phase 3.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from eco_pipeline.interfaces import (
    BatchReport,
    MediaArchive as _MediaArchive,
    MediaResult,
    MediaService as _MediaService,
    MediaSourceAdapter,
)

if TYPE_CHECKING:
    from eco_pipeline.tables import TableSet

_STUB = "eco#8 Phase 5: media flows"


class MediaArchive(_MediaArchive):
    """Configured archive handle (shards derive via the factory in Slice 3)."""

    def __init__(
        self,
        archive_id: str,
        *,
        publish_to_github: bool = False,
        source_adapter: MediaSourceAdapter | None = None,
        placeholders_dir: str | Path | None = None,
        default_placeholder: str | None = None,
        max_archive_bytes: int = 1_000_000_000,
    ) -> None:
        self.archive_id = archive_id
        self.publish_to_github = publish_to_github
        self.source_adapter = source_adapter
        self.placeholders_dir = placeholders_dir
        self.default_placeholder = default_placeholder
        self.max_archive_bytes = max_archive_bytes


class MediaService(_MediaService):
    """Read side against one tableset DB (serve/retry land in Slice 3)."""

    def __init__(self, tableset: TableSet) -> None:
        self._tableset = tableset

    def serve(self, ref: int | str) -> MediaResult:
        """Serve a blob or the registered default (Slice 3)."""
        raise NotImplementedError(_STUB)

    def retry(self, names: Sequence[str] | None = None) -> BatchReport:
        """Client-paced re-request of missing/placeholder rows (Slice 3)."""
        raise NotImplementedError(_STUB)


__all__ = ["MediaArchive", "MediaService"]
