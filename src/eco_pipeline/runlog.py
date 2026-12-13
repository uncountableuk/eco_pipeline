"""RunLog: dual-sink structured run logging (Phase 1 target).

Harness stub: every entry point raises until Phase 1 lands.
"""

from __future__ import annotations

_STUB = "eco#8 Phase 1: RunLog implementation"


class RunLogError(RuntimeError):
    """Raised by ``RunLog.error``: ERROR always fails the run."""


class RunLog:
    """Human + agent readable run log: JSONL file plus console renderer."""

    def __init__(self, *args, **kwargs) -> None:
        raise NotImplementedError(_STUB)

    def info(self, *args, **kwargs) -> None:
        raise NotImplementedError(_STUB)

    def warn(self, *args, **kwargs) -> None:
        raise NotImplementedError(_STUB)

    def error(self, *args, **kwargs) -> None:
        raise NotImplementedError(_STUB)

    def span(self, *args, **kwargs):
        raise NotImplementedError(_STUB)

    def prune(self, *args, **kwargs) -> None:
        raise NotImplementedError(_STUB)


__all__ = ["RunLog", "RunLogError"]
