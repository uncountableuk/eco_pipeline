"""Pipeline registry + orchestration (Phase 3 target).

Harness stub: raises until Phase 3 lands.
"""

from __future__ import annotations

from typing import Any

from eco_pipeline.interfaces import Pipeline as _Pipeline

_STUB = "eco#8 Phase 3: Pipeline implementation"


class Pipeline(_Pipeline):
    """Client entry point: register tablesets, archives, folders; run."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


__all__ = ["Pipeline"]
