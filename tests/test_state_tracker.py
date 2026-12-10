"""Tests for _StateTracker: atomic sidecar reads and writes."""

import json

import pytest

from eco_pipeline.sqlite_release.state_tracker import _StateTracker

SAMPLE = {
    "base_released_on": "2026-12-10T08:52:00.123456+00:00",
    "base_git_commit": "a" * 40,
    "base_sha256_uncompressed": "b" * 64,
}


def test_missing_sidecar_reads_none(tmp_path):
    assert _StateTracker.read(tmp_path / ".x.state.json") is None


def test_write_then_read_round_trip(tmp_path):
    path = tmp_path / ".x.state.json"
    _StateTracker.write(path, SAMPLE)
    assert _StateTracker.read(path) == SAMPLE


def test_write_leaves_no_tmp_file(tmp_path):
    path = tmp_path / ".x.state.json"
    _StateTracker.write(path, SAMPLE)
    assert not (tmp_path / ".x.state.json.tmp").exists()


def test_corrupt_json_raises(tmp_path):
    path = tmp_path / ".x.state.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError, match="corrupt sidecar"):
        _StateTracker.read(path)


def test_non_mapping_json_raises(tmp_path):
    path = tmp_path / ".x.state.json"
    path.write_text(json.dumps(["a", "list"]), encoding="utf-8")
    with pytest.raises(ValueError, match="corrupt sidecar"):
        _StateTracker.read(path)


def test_write_creates_parent_dirs(tmp_path):
    path = tmp_path / "deep" / "nested" / ".x.state.json"
    _StateTracker.write(path, SAMPLE)
    assert _StateTracker.read(path) == SAMPLE
