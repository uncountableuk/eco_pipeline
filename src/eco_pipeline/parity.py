"""Frame parity comparator (Slice 2).

Pandas-free, stdlib-only: compares expected vs actual row frames
(sequences of string-keyed dicts) for the cutover parity harness and
diagnostic diffs. Dimensions, keyed row matching, numeric-tolerant values
(``abs`` diff ≤ 1e-9), whitelisted metadata ignores.

Float-stringification radar: ``"10"`` vs ``10.0`` compares numerically
equal but is recorded under ``coerced`` — callers chasing exact
workbook cells (e.g. survey summary tabs) pass
``allow_coerced=False`` to fail on those too.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _as_number(value: Any) -> float | None:
    if _is_number(value):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _is_nan_like(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _cell_equal(expected: Any, actual: Any, *, tol: float) -> tuple[bool, bool]:
    """Return (equal, coerced): coerced means numerically equal but not identical."""
    if expected is None or actual is None:
        return (expected is None and actual is None), False
    if _is_nan_like(expected) or _is_nan_like(actual):
        return (_is_nan_like(expected) and _is_nan_like(actual)), False
    if expected == actual and type(expected) is type(actual):
        return True, False
    if isinstance(expected, bool) or isinstance(actual, bool):
        return expected == actual, False
    want = _as_number(expected)
    got = _as_number(actual)
    if want is not None and got is not None:
        if _is_nan_like(want) or _is_nan_like(got):
            return (_is_nan_like(want) and _is_nan_like(got)), False
        if abs(want - got) <= tol:
            return True, True
        return False, False
    return expected == actual, False


def compare_frames(
    expected: Sequence[Mapping[str, Any]],
    actual: Sequence[Mapping[str, Any]],
    *,
    key_fields: Sequence[str] = (),
    value_abs_tol: float = 1e-9,
    ignore_fields: Sequence[str] = (),
) -> dict[str, Any]:
    """Diff two row frames; never raises on data (returns the report).

    Rows match by ``key_fields`` tuple when given, else pairwise by order.
    ``ignore_fields`` columns are skipped (whitelisted metadata) and listed.
    """
    ignored = sorted(set(ignore_fields))
    exp_rows = [dict(r) for r in expected]
    act_rows = [dict(r) for r in actual]
    report: dict[str, Any] = {
        "row_count_expected": len(exp_rows),
        "row_count_actual": len(act_rows),
        "missing_keys": [],
        "extra_keys": [],
        "cell_diffs": [],
        "coerced": [],
        "ignored": ignored,
    }
    pairs: list[tuple[Any, dict[str, Any], dict[str, Any]]] = []
    if key_fields:
        keys = list(key_fields)
        exp_map = {tuple(r.get(k) for k in keys): r for r in exp_rows}
        act_map = {tuple(r.get(k) for k in keys): r for r in act_rows}
        report["missing_keys"] = sorted([k for k in exp_map if k not in act_map], key=repr)
        report["extra_keys"] = sorted([k for k in act_map if k not in exp_map], key=repr)
        pairs.extend((key, exp_map[key], act_map[key]) for key in exp_map if key in act_map)
    else:
        pairs.extend(
            (index, exp, act)
            for index, (exp, act) in enumerate(zip(exp_rows, act_rows, strict=False))
        )
        if len(exp_rows) > len(act_rows):
            report["missing_keys"] = list(range(len(act_rows), len(exp_rows)))
        elif len(act_rows) > len(exp_rows):
            report["extra_keys"] = list(range(len(exp_rows), len(act_rows)))
    for key, exp, act in pairs:
        columns = sorted((set(exp) | set(act)) - set(ignored))
        for column in columns:
            same, coerced = _cell_equal(exp.get(column), act.get(column), tol=value_abs_tol)
            if coerced:
                report["coerced"].append(
                    {
                        "key": key,
                        "column": column,
                        "expected": exp.get(column),
                        "actual": act.get(column),
                    }
                )
            elif not same:
                report["cell_diffs"].append(
                    {
                        "key": key,
                        "column": column,
                        "expected": exp.get(column),
                        "actual": act.get(column),
                    }
                )
    return report


def assert_drift_clean(report: Mapping[str, Any], *, allow_coerced: bool = True) -> None:
    """Fail loudly on any parity drift (raises ``ValueError``).

    Clean means: same dims, no missing/extra keys, no cell diffs.
    ``coerced`` (numeric-equal, textually different) passes by default;
    pass ``allow_coerced=False`` for byte-exact workbook cells.
    """
    problems = []
    if report.get("missing_keys"):
        problems.append(f"missing rows: {report['missing_keys']}")
    if report.get("extra_keys"):
        problems.append(f"extra rows: {report['extra_keys']}")
    if report.get("cell_diffs"):
        problems.append(f"cell diffs: {report['cell_diffs']}")
    if not allow_coerced and report.get("coerced"):
        problems.append(f"coerced cells: {report['coerced']}")
    if problems:
        raise ValueError(f"PARITY_MISMATCH: {'; '.join(problems)}")


__all__ = ["assert_drift_clean", "compare_frames"]
