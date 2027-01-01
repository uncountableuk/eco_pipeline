"""Shared in-process test doubles.

No network, no subprocess: every seam the engine offers gets a fake here.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import CloudProvider, FileSource


class ManualClock:
    """Fixed tz-aware UTC clock; ``tick()`` advances deterministically."""

    def __init__(self, start: datetime | None = None) -> None:
        self._now = start or datetime(2026, 1, 1, tzinfo=UTC)

    def utcnow(self) -> datetime:
        return self._now

    def tick(self, seconds: int = 1) -> datetime:
        self._now = self._now + timedelta(seconds=seconds)
        return self._now

    def iso(self) -> str:
        return self._now.isoformat()


class DictSource(FileSource):
    """In-memory source: streams canned rows, optionally as a generator."""

    def __init__(self, rows: Sequence[Mapping[str, Any]], *, stream: bool = True) -> None:
        super().__init__(None)
        self._rows = list(rows)
        self._stream = stream

    def load_records(self) -> Iterable[dict[str, Any]]:
        if self._stream:
            yield from (dict(r) for r in self._rows)
        else:
            return [dict(r) for r in self._rows]


class CountingSource(FileSource):
    """Wraps an iterable; counts pulls to prove single-pass streaming."""

    def __init__(self, rows: Iterable[Mapping[str, Any]]) -> None:
        super().__init__(None)
        self._rows = rows
        self.pulls = 0

    def load_records(self) -> Iterable[dict[str, Any]]:
        for row in self._rows:
            self.pulls += 1
            yield dict(row)


def _row_generator(rows: Sequence[Mapping[str, Any]]) -> Iterable[dict[str, Any]]:
    yield from (dict(r) for r in rows)


class FakeLog:
    """Recording stand-in for RunLog: captures (level, code, message, data)."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str, dict | None]] = []

    def info(self, code: str, message: str = "", data: dict | None = None) -> None:
        self.calls.append(("INFO", code, message, data))

    def warn(self, code: str, message: str = "", data: dict | None = None) -> None:
        self.calls.append(("WARN", code, message, data))

    def error(self, code: str, message: str = "", data: dict | None = None) -> None:
        raise AssertionError(f"unexpected RunLog.error in harness: {code} {message}")

    def codes(self, level: str | None = None) -> list[str]:
        return [c for (lv, c, _, _) in self.calls if level is None or lv == level]


class FakeReleaseAdapter:
    """Per-db_id handle: sqlite file in tmp + publish/abort event recording."""

    def __init__(self, path: Path, events: list[tuple[str, str]]) -> None:
        self._path = path
        self._events = events
        self.db_id = path.stem

    @contextmanager
    def read_path(self):
        yield self._path

    @contextmanager
    def write_path(self):
        self._path.parent.mkdir(parents=True, exist_ok=True)
        yield self._path
        self._events.append(("write_released", self.db_id))


class FakeReleaseAdapterFactory:
    """Maps each db_id to a temp file; records publish/abort events."""

    def __init__(self, root: Path, remote: Sequence[str] = ()) -> None:
        self.root = root
        self.events: list[tuple[str, str]] = []
        self.handles: dict[str, FakeReleaseAdapter] = {}
        self.remote = set(remote)
        self.remote_probes: list[str] = []

    def __call__(self, db_id: str):
        if db_id not in self.handles:
            self.handles[db_id] = FakeReleaseAdapter(self.root / f"{db_id}.sqlite", self.events)
        return self.handles[db_id]

    def exists(self, db_id: str) -> bool:
        return (self.root / f"{db_id}.sqlite").exists()

    def remote_exists(self, db_id: str) -> bool:
        self.remote_probes.append(db_id)
        return db_id in self.remote


class FakeSyncRunner:
    """Records sync calls; optional local-dir copy to mimic convergence."""

    def __init__(self, remote_files: dict[str, list[str]] | None = None) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.remote_files: dict[str, list[str]] = dict(remote_files or {})

    def copy_from_remote(
        self, remote_id: str, local_root: Path, excludes=(), subdirs=(), *, provider: Any = None
    ) -> None:
        self.calls.append(("from", remote_id, str(local_root), tuple(excludes)))

    def copy_to_remote(
        self, local_root: Path, remote_id: str, excludes=(), subdirs=(), *, provider: Any = None
    ) -> None:
        self.calls.append(("to", str(local_root), remote_id, tuple(excludes)))

    def delete_remote(self, remote_id: str, rel_path: str, *, provider: Any = None) -> None:
        self.calls.append(("delete", remote_id, rel_path))

    def list_remote_files(self, remote_id: str, rel_dir: str, *, provider: Any = None) -> list[str]:
        self.calls.append(("list", remote_id, rel_dir))
        return list(self.remote_files.get(rel_dir.strip().strip("/"), []))


class FakeProvider(CloudProvider):
    """CloudProvider double delegating to a FakeSyncRunner (no subprocess)."""

    def __init__(self, runner: FakeSyncRunner, remote_id: str) -> None:
        super().__init__()
        self.runner = runner
        self.remote_id = remote_id

    def sync(self, local_dir, remote_id, direction, excludes=()) -> None:
        if direction == "pull":
            self.runner.copy_from_remote(remote_id, local_dir, excludes)
        else:
            self.runner.copy_to_remote(local_dir, remote_id, excludes)

    def delete_remote(self, remote_id: str, rel_path: str) -> None:
        self.runner.delete_remote(remote_id, rel_path)

    def list_remote_files(self, remote_id: str, rel_dir: str) -> list[str]:
        result: list[str] = self.runner.list_remote_files(remote_id, rel_dir)
        return result


class ScriptedLiveAdapter:
    """Scripted LiveSourceAdapter: writes canned bytes per destination."""

    def __init__(self, payload: bytes = b"PK canned") -> None:
        self.payload = payload
        self.calls: list[Path] = []

    def get_zip(self, dest_path: Path) -> Path:
        self.calls.append(dest_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(self.payload)
        return dest_path


class ScriptedMediaAdapter:
    """Scripted MediaSourceAdapter: bytes / 404-False / raising transient."""

    def __init__(
        self,
        blobs: dict[str, bytes] | None = None,
        missing: Sequence[str] = (),
        flaky: Sequence[str] = (),
    ) -> None:
        self.blobs = dict(blobs or {})
        self.missing = set(missing)
        self.flaky = set(flaky)

    def download(self, name: str, dest: Path, captured_at: str | None = None) -> bool:
        if name in self.flaky:
            raise TimeoutError(f"transient fetch failure for {name}")
        if name in self.missing or name not in self.blobs:
            return False
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.blobs[name])
        return True


__all__ = [
    "CountingSource",
    "DictSource",
    "FakeLog",
    "FakeProvider",
    "FakeReleaseAdapter",
    "FakeReleaseAdapterFactory",
    "FakeSyncRunner",
    "ManualClock",
    "ScriptedLiveAdapter",
    "ScriptedMediaAdapter",
]
