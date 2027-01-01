"""Single-writer process lock: acquisition, contention, metadata, release."""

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


class _FakeBackend:
    """OS-lock seam double: records calls and can simulate contention."""

    def __init__(self, *, contended: bool = False) -> None:
        self.contended = contended
        self.acquired: list[int] = []
        self.released: list[int] = []

    def acquire(self, fd: int) -> None:
        if self.contended:
            raise BlockingIOError(11, "held")
        self.acquired.append(fd)

    def release(self, fd: int) -> None:
        self.released.append(fd)


def test_injected_backend_seam_acquires_releases_and_reports_contention(tmp_path):
    backend = _FakeBackend()
    lock = PipelineLock(tmp_path, workflow="seam", backend=backend)
    lock.acquire()
    assert backend.acquired and not backend.released
    lock.release()
    assert backend.released == backend.acquired
    lock.release()  # idempotent: no duplicate backend release
    assert len(backend.released) == 1

    contended = _FakeBackend(contended=True)
    with pytest.raises(PipelineLockedError):
        PipelineLock(tmp_path, workflow="other", backend=contended).acquire()
    assert contended.acquired == []


def test_pipeline_id_metadata_is_added_only_when_present(tmp_path):
    with PipelineLock(tmp_path, workflow="wf", pipeline_id="survey-a"):
        metadata = json.loads((tmp_path / LOCK_FILENAME).read_text(encoding="utf-8"))
        assert metadata["pipeline_id"] == "survey-a"
    with PipelineLock(tmp_path, workflow="wf", pipeline_id=None):
        metadata = json.loads((tmp_path / LOCK_FILENAME).read_text(encoding="utf-8"))
        assert "pipeline_id" not in metadata


def test_windows_backend_maps_contention_to_blocking_io(tmp_path, monkeypatch):
    import errno
    import sys
    import types

    from eco_pipeline.lock import _WindowsLockBackend

    calls: list[tuple[str, int]] = []

    class _FakeMsvcrt(types.ModuleType):
        LK_NBLCK = 2
        LK_UNLCK = 0

        def locking(self, fd: int, mode: int, nbytes: int) -> None:
            calls.append(("lock" if mode == self.LK_NBLCK else "unlock", nbytes))

    class _ContendedMsvcrt(_FakeMsvcrt):
        def locking(self, fd: int, mode: int, nbytes: int) -> None:
            raise OSError(errno.EACCES, "locked")

    path = tmp_path / "lock.bin"
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        monkeypatch.setitem(sys.modules, "msvcrt", _FakeMsvcrt("msvcrt"))
        backend = _WindowsLockBackend()
        backend.acquire(fd)
        backend.release(fd)
        assert calls == [("lock", 1), ("unlock", 1)]

        monkeypatch.setitem(sys.modules, "msvcrt", _ContendedMsvcrt("msvcrt"))
        with pytest.raises(BlockingIOError):
            backend.acquire(fd)
    finally:
        os.close(fd)
