"""Single-writer process lock for pipeline workflows.

Acquires a non-blocking exclusive OS lock on ``<data_root>/.pipeline.lock``
before a workflow touches disk or network. POSIX uses ``fcntl.flock`` and
Windows uses ``msvcrt.locking`` behind a small platform backend seam; both
raise :class:`PipelineLockedError` immediately on contention without
disturbing the holder's metadata. Release is deterministic via context exit /
``release()`` (and the OS releases the lock if the process dies).
"""

from __future__ import annotations

import errno
import importlib
import json
import os
import sys
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from eco_pipeline.interfaces import Clock

LOCK_FILENAME = ".pipeline.lock"


class _LockBackend(Protocol):
    """OS locking primitive seam (non-blocking exclusive lock on ``fd``)."""

    def acquire(self, fd: int) -> None: ...

    def release(self, fd: int) -> None: ...


class _PosixLockBackend:
    """``fcntl.flock`` backend (POSIX). Imported lazily so Windows imports work."""

    def acquire(self, fd: int) -> None:
        import fcntl

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise BlockingIOError(errno.EAGAIN, "lock held") from None
            raise

    def release(self, fd: int) -> None:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_UN)


class _WindowsLockBackend:
    """``msvcrt.locking`` backend (Windows), same failed-fast contract."""

    def acquire(self, fd: int) -> None:
        msvcrt: Any = importlib.import_module("msvcrt")

        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            deadlock_errno = getattr(errno, "EDEADLOCK", getattr(errno, "EDEADLK", 36))
            if exc.errno in (errno.EACCES, errno.EAGAIN, deadlock_errno):
                raise BlockingIOError(errno.EAGAIN, "lock held") from None
            raise

    def release(self, fd: int) -> None:
        msvcrt: Any = importlib.import_module("msvcrt")

        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


def _default_lock_backend() -> _LockBackend:
    """Pick the OS backend without importing either platform module eagerly."""
    if sys.platform == "win32":
        return _WindowsLockBackend()
    return _PosixLockBackend()


class PipelineLockedError(RuntimeError):
    """Raised when another process already holds the pipeline lock."""

    def __init__(self, lock_path: str | Path) -> None:
        self.lock_path = Path(lock_path)
        super().__init__(f"pipeline lock already held: {self.lock_path}")


class PipelineLock:
    """Exclusive, non-blocking ``<data_root>/.pipeline.lock`` context manager.

    The lock is held from a successful :meth:`acquire` (or ``with`` entry)
    until :meth:`release` (or ``with`` exit). Metadata written into the lock
    file is ``{"pid", "workflow", "started_at"}`` plus ``"pipeline_id"`` when
    provided; a contended acquire never truncates or rewrites the holder's
    metadata.
    """

    def __init__(
        self,
        data_root: str | Path,
        workflow: str = "pipeline",
        *,
        pipeline_id: str | None = None,
        clock: Clock | None = None,
        started_at: str | None = None,
        backend: _LockBackend | None = None,
    ) -> None:
        self.data_root = Path(data_root)
        self.workflow = workflow
        self.pipeline_id = pipeline_id
        self._clock = clock
        self._started_at = started_at
        self._backend = backend
        self._active_backend: _LockBackend | None = None
        self._fd: int | None = None

    @property
    def lock_path(self) -> Path:
        """Path of the shared lock file (``<data_root>/.pipeline.lock``)."""
        return self.data_root / LOCK_FILENAME

    @property
    def acquired(self) -> bool:
        """True while this object holds the lock."""
        return self._fd is not None

    def _timestamp(self) -> str:
        if self._started_at is not None:
            return self._started_at
        if self._clock is not None:
            return self._clock.utcnow().isoformat()
        return datetime.now(UTC).isoformat()

    def acquire(self) -> PipelineLock:
        """Acquire the lock immediately or raise :class:`PipelineLockedError`."""
        if self._fd is not None:
            return self
        lock_path = self.lock_path
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        backend = self._backend if self._backend is not None else _default_lock_backend()
        try:
            backend.acquire(fd)
        except BlockingIOError:
            os.close(fd)
            raise PipelineLockedError(lock_path) from None
        except OSError:
            os.close(fd)
            raise
        try:
            metadata: dict[str, object] = {
                "pid": os.getpid(),
                "workflow": self.workflow,
                "started_at": self._timestamp(),
            }
            if self.pipeline_id:
                metadata["pipeline_id"] = self.pipeline_id
            payload = json.dumps(metadata, sort_keys=True) + "\n"
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, payload.encode("utf-8"))
            os.fsync(fd)
        except Exception:
            with suppress(OSError):
                backend.release(fd)
            os.close(fd)
            raise
        self._active_backend = backend
        self._fd = fd
        return self

    def release(self) -> None:
        """Release the lock deterministically (idempotent)."""
        fd = self._fd
        backend = self._active_backend
        self._fd = None
        self._active_backend = None
        if fd is None:
            return
        try:
            if backend is not None:
                backend.release(fd)
        finally:
            os.close(fd)

    def __enter__(self) -> PipelineLock:
        return self.acquire()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None:
        self.release()


__all__ = ["LOCK_FILENAME", "PipelineLock", "PipelineLockedError"]
