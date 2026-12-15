"""Frame parity comparator (Slice 2): dims, keyed diffs, numeric tolerance."""

import pytest

from eco_pipeline.parity import assert_drift_clean, compare_frames


def test_identical_frames_are_clean():
    rows = [{"id": "A", "v": 1.5}, {"id": "B", "v": "x"}]
    report = compare_frames(rows, [dict(r) for r in rows], key_fields=["id"])
    assert_drift_clean(report)


def test_row_count_and_key_gaps_fail():
    report = compare_frames([{"id": "A"}], [], key_fields=["id"])
    assert report["missing_keys"] == [("A",)]
    with pytest.raises(ValueError, match="PARITY_MISMATCH"):
        assert_drift_clean(report)
    report = compare_frames([], [{"id": "B"}], key_fields=["id"])
    assert report["extra_keys"] == [("B",)]
    with pytest.raises(ValueError, match="PARITY_MISMATCH"):
        assert_drift_clean(report)


def test_numeric_tolerance_and_strict_strings():
    assert_drift_clean(
        compare_frames([{"id": "A", "v": 1.0}], [{"id": "A", "v": 1.0 + 5e-10}], key_fields=["id"])
    )
    report = compare_frames([{"id": "A", "v": 1.0}], [{"id": "A", "v": 1.5}], key_fields=["id"])
    with pytest.raises(ValueError, match="cell diffs"):
        assert_drift_clean(report)
    report = compare_frames([{"id": "A", "v": "x"}], [{"id": "A", "v": "y"}], key_fields=["id"])
    with pytest.raises(ValueError, match="cell diffs"):
        assert_drift_clean(report)


def test_float_stringification_is_coerced_not_dirty():
    report = compare_frames(
        [{"id": "A", "pct": "10"}], [{"id": "A", "pct": 10.0}], key_fields=["id"]
    )
    assert len(report["coerced"]) == 1  # on the radar, not a failure
    assert_drift_clean(report)
    with pytest.raises(ValueError, match="coerced cells"):
        assert_drift_clean(report, allow_coerced=False)


def test_ignored_fields_and_order_fallback():
    report = compare_frames(
        [{"id": "A", "note": "old"}],
        [{"id": "A", "note": "new"}],
        key_fields=["id"],
        ignore_fields=["note"],
    )
    assert_drift_clean(report)
    assert report["ignored"] == ["note"]
    assert_drift_clean(compare_frames([{"a": 1}], [{"a": 1}]))  # pairwise, no keys
