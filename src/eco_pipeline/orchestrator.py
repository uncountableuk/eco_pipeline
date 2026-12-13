"""Transform orchestrator internals (Phase 3 target).

Executes client-declared mappings inside the tableset's transaction.
Harness stub: raises until Phase 3 lands.
"""

from __future__ import annotations

_STUB = "eco#8 Phase 3: orchestrator implementation"


def run_transform(*args, **kwargs):
    """Full-table or scoped transform of staged raw into standard tables."""
    raise NotImplementedError(_STUB)


def rebuild_all(*args, **kwargs) -> None:
    """Ordered full replay of every version through the orchestrator."""
    raise NotImplementedError(_STUB)


__all__ = ["rebuild_all", "run_transform"]
