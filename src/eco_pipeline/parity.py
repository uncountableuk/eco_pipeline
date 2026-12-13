"""Parity comparator + drift-guard support (Phase 4 target).

Harness stub: raises until Slice 2 lands.
"""

from __future__ import annotations

from typing import Any, NoReturn

_STUB = "eco#8 Phase 4: parity implementation"


def compare_frames(*args: Any, **kwargs: Any) -> NoReturn:
    """Semantic comparison of two frames (dims, values, formulas, formats)."""
    raise NotImplementedError(_STUB)


def assert_drift_clean(*args: Any, **kwargs: Any) -> NoReturn:
    """Fail loudly when a registered TableSpec drifts from the live table."""
    raise NotImplementedError(_STUB)


__all__ = ["assert_drift_clean", "compare_frames"]
