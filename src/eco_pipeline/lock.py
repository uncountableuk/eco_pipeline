"""Single-writer process lock for pipeline workflows.

Acquires a non-blocking exclusive ``flock`` on ``<data_root>/.pipeline.lock``
before a workflow touches disk or network. Contended acquisition raises
:class:`PipelineLockedError` immediately without disturbing the holder's
metadata. Release is deterministic via context exit / ``release()`` (and
the OS releases the lock if the process dies).
"""

from __future__ import annotations

import fcntl
import json
import os
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path

from eco_pipeline.interfaces import Clock

LOCK_FILENAME = ".pipeline.lock"


class PipelineLockedError(RuntimeError):
    """Raised when another process already holds the pipeline lock."""

    def __init__(self, lock_path: str | Path) -> None:
        self.lock_path = Path(lock_path)
        super().__init__(f"pipeline lock already held: {self.lock_path}")


class PipelineLock:
    """Exclusive, non-blocking ``<data_root>/.pipeline.lock`` context manager.

    The lock is held from a successful :meth:`acquire` (or ``with`` entry)
    until :meth:`release` (or ``with`` exit). Metadata written into the lock
    file is ``{"pid", "workflow", "started_at"}``; a contended acquire never
    truncates or rewrites the holder's metadata.
    """

    def __init__(
        self,
        data_root: str | Path,
        workflow: str = "pipeline",
        *,
        clock: Clock | None = None,
        started_at: str | None = None,
    ) -> None:
        self.data_root = Path(data_root)
        self.workflow = workflow
        self._clock = clock
        self._started_at = started_at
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
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise PipelineLockedError(lock_path) from None
        except OSError:
            os.close(fd)
            raise
        try:
            metadata = {
                "pid": os.getpid(),
                "workflow": self.workflow,
                "started_at": self._timestamp(),
            }
            payload = json.dumps(metadata, sort_keys=True) + "\n"
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, payload.encode("utf-8"))
            os.fsync(fd)
        except Exception:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
            raise
        self._fd = fd
        return self

    def release(self) -> None:
        """Release the lock deterministically (idempotent)."""
        fd = self._fd
        self._fd = None
        if fd is None:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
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
