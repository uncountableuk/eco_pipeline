"""Single-writer process lock (W2-1): acquisition, contention, metadata, release."""

from __future__ import annotations

import json
import os

import pytest

from eco_pipeline.lock import LOCK_FILENAME, PipelineLock, PipelineLockedError
from tests.fakes import ManualClock


def test_acquire_writes_metadata_and_releases(tmp_path):
    clock = ManualClock()
    lock = PipelineLock(tmp_path, workflow="nightly", clock=clock)
    assert lock.lock_path == tmp_path / LOCK_FILENAME
    assert lock.acquired is False
    lock.acquire()
    try:
        assert lock.acquired is True
        metadata = json.loads(lock.lock_path.read_text(encoding="utf-8"))
        assert metadata == {
            "pid": os.getpid(),
            "workflow": "nightly",
            "started_at": clock.iso(),
        }
    finally:
        lock.release()
    assert lock.acquired is False
    # Releasing twice is a safe no-op; the lock can be re-acquired.
    lock.release()
    with lock:
        assert lock.acquired is True
    assert lock.acquired is False


def test_context_releases_on_exception(tmp_path):
    with (
        pytest.raises(RuntimeError, match="boom"),
        PipelineLock(tmp_path, workflow="explode"),
    ):
        raise RuntimeError("boom")
    with PipelineLock(tmp_path, workflow="after"):
        pass


def test_contended_acquire_raises_and_preserves_holder_metadata(tmp_path):
    clock = ManualClock()
    with PipelineLock(tmp_path, workflow="holder", clock=clock):
        holder_metadata = json.loads((tmp_path / LOCK_FILENAME).read_text(encoding="utf-8"))
        contender = PipelineLock(tmp_path, workflow="contender")
        with pytest.raises(PipelineLockedError, match="already held"):
            contender.acquire()
        assert contender.acquired is False
        assert json.loads((tmp_path / LOCK_FILENAME).read_text(encoding="utf-8")) == holder_metadata
    # Once released, the same contender can acquire and overwrite metadata.
    with contender:
        assert json.loads((tmp_path / LOCK_FILENAME).read_text(encoding="utf-8"))["workflow"] == (
            "contender"
        )


def test_creates_data_root_when_missing(tmp_path):
    root = tmp_path / "nested" / "data"
    with PipelineLock(root, workflow="first"):
        assert (root / LOCK_FILENAME).exists()
