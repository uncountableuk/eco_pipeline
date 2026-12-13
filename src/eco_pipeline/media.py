"""Media archive + read side (Phase 5 target).

Harness stub: raises until Phase 5 lands.
"""

from __future__ import annotations

from typing import Any

from eco_pipeline.interfaces import MediaArchive as _MediaArchive

_STUB = "eco#8 Phase 5: media implementation"


class MediaArchive(_MediaArchive):
    """Size-rolling blob archives rooted at one archive id (concrete)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


__all__ = ["MediaArchive"]
