"""Canonical interface surface (engine) — contracts + file-source mechanics.

Encodes ``doc/elt/interfaces.md``. Value objects, protocols and ABCs are
the contract; the ``FileSource`` family also carries its small stdlib IO
(CSV/JSON decoding, fetch rules) beside the class definitions, since
clients construct these directly and the logic is inseparable from the
shape. Entry-point orchestration (``Pipeline``, ``TableSet`` …) declares
the full public signatures here and raises until its phase lands; runtime
logic lives beside each entry point (``runlog.py``, ``rawstore.py``,
``tables.py``, ``pipeline.py``, ``media.py``, ``folders.py``).
"""

from __future__ import annotations

import csv
import io
import json
import zipfile
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from eco_pipeline.corrections import CorrectionSet

FieldType = Literal["int", "float", "str", "bool", "date", "datetime", "media_ref", "json"]
MediaStatus = Literal["pending", "present", "placeholder", "missing"]
BatchKind = Literal["ingest", "transform", "migration", "media", "freeze"]
SyncDirection = Literal["push", "pull"]
SyncType = Literal["twoway", "push", "pull"]
MergePolicy = Literal["first_version_wins", "latest_version_wins", "append_only"]
OnError = Literal["fail", "quarantine"]
OnOrphan = Literal["fail", "quarantine", "drop"]


@dataclass(frozen=True)
class FieldSpec:
    """One standard-table column: name, type, nullability, PK flag, FK."""

    name: str
    type: FieldType
    nullable: bool = True
    pk: bool = False
    fk: tuple[str, str] | None = None


@dataclass(frozen=True)
class TableSpec:
    """A standard table's registered shape: name plus its field list."""

    name: str
    schema: list[FieldSpec]


@dataclass(frozen=True)
class TableBinding:
    """One data source's contract against one table (no corrections)."""

    source: FileSource
    pk_rule: Callable[[Mapping[str, Any]], str]
    map_fn: Callable[..., list[dict[str, Any]]]
    merge_policy: MergePolicy = "first_version_wins"
    on_error: OnError = "fail"
    on_orphan: OnOrphan = "fail"
    branch: str = ""
    hash_exclude: list[str] = field(default_factory=list)
    decoder: Callable[[Any], list[dict[str, Any]]] | None = None


@dataclass(frozen=True)
class BatchReport:
    """Per-run receipt counts; ``batch_id`` None for pure no-ops."""

    batch_id: int | None
    kind: str
    tables_affected: list[str]
    inserted: int = 0
    updated: int = 0
    skipped_ballast: int = 0
    skipped_identical: int = 0
    rejected_frozen: int = 0
    deleted: int = 0


@dataclass(frozen=True)
class MediaResult:
    """Read-side media answer: bytes or placeholder, never raise."""

    data: bytes | None
    status: MediaStatus
    is_placeholder: bool
    name: str
    media_id: int | None = None
    blob_hash: str | None = None


class EmitsRunLog(ABC):  # noqa: B024 - interface class; most subclasses never emit
    """Structured logging bound to the run's ``RunLog``.

    Sources bind at run start (the tableset binds every registered source
    before loading); unbound emits fail loudly instead of vanishing.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        self._run_log: Any = None

    def bind_log(self, log: Any) -> Any:
        """Bind the run's log; returns self for chaining."""
        self._run_log = log
        return self

    def _emit(self, code: str, level: str, message: str, data: dict | None = None) -> None:
        if self._run_log is None:
            raise RuntimeError("RunLog not bound; the pipeline binds sources at run start")
        writer = {
            "INFO": self._run_log.info,
            "WARN": self._run_log.warn,
            "ERROR": self._run_log.error,
        }[level]
        writer(code, message, data or {})


class FileSource(EmitsRunLog, ABC):
    """Anything a table can ingest: streams records, batches writes."""

    def __init__(self, folder: CloudFolder | None, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        self.folder = folder

    def bind_clock(self, clock: Clock | None) -> Any:
        """Bind the run's Clock for time-dependent sources; returns self for chaining."""
        self._clock: Clock | None = clock
        return self

    def _base_dir(self) -> Path:
        """Resolve paths against the registered folder (cwd when unbound)."""
        if self.folder is None:
            return Path(".")
        return Path(self.folder.local_dir)

    @abstractmethod
    def load_records(self) -> Iterable[dict[str, Any]]:
        """Yield canonical raw payload dicts (generators welcome)."""
        raise NotImplementedError("eco#8 Phase 2+: source decoding")


def _read_csv_rows(path: Path) -> Iterable[dict[str, Any]]:
    """String-verbatim CSV decode (``utf-8-sig``; missing cells read as ``""``)."""
    with open(path, newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            yield {key: ("" if value is None else value) for key, value in row.items()}


def _read_json_rows(path: Path) -> list[dict[str, Any]]:
    """JSON array, falling back to NDJSON (one object per line)."""
    text = path.read_text(encoding="utf-8-sig")
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = [json.loads(line) for line in text.splitlines() if line.strip()]
    if isinstance(parsed, dict):
        parsed = [parsed]
    if not isinstance(parsed, list) or any(not isinstance(item, Mapping) for item in parsed):
        raise ValueError(f"{path}: expected a JSON list of objects")
    return [dict(item) for item in parsed]


def _utc_today() -> str:
    return datetime.now(UTC).date().isoformat()


class LiveFileSource(FileSource):
    """FileSource with a fetch rule evaluated against the local dir."""

    fetch_rule: Literal["never", "always", "one_per_day"] = "one_per_day"

    def _today(self) -> str:
        """Injectable today: bound Clock in prod/tests, system when unbound."""
        clock: Clock | None = getattr(self, "_clock", None)
        if clock is not None:
            return clock.utcnow().date().isoformat()
        return _utc_today()

    def ensure_fresh(self, dest_dir: Path) -> Path:
        """Apply the fetch rule; never=as-is, always=fetch, daily=reuse."""
        if self.fetch_rule == "never":
            return self._local_path(Path(dest_dir))
        if self.fetch_rule == "always":
            return self.fetch_new(self._dated_path(Path(dest_dir)))
        if self.fetch_rule == "one_per_day":
            dated = self._dated_path(Path(dest_dir))
            if dated.exists():
                self._emit(
                    "FETCH_REUSED_TODAY", "INFO", f"reusing {dated.name}", {"path": str(dated)}
                )
                return dated
            return self.fetch_new(dated)
        raise ValueError(f"unknown fetch_rule {self.fetch_rule!r}")

    def _local_path(self, dest_dir: Path) -> Path:
        """Static path for ``never`` (transport-specific)."""
        raise NotImplementedError("transport must define _local_path")

    def _dated_path(self, dest_dir: Path) -> Path:
        """Dated pull path for ``always``/``one_per_day`` (transport-specific)."""
        raise NotImplementedError("transport must define _dated_path")

    @abstractmethod
    def fetch_new(self, dest_path: Path) -> Path:
        """Perform the actual fetch (transport-specific)."""
        raise NotImplementedError("eco#8 Phase 6: fetch transport")


class ZippedCSV(LiveFileSource):
    """CSV member of a zip file (frozen file or dated-pull directory)."""

    def __init__(
        self,
        folder: CloudFolder | None,
        zip_file: str | Path | None,
        *,
        zip_dir: str | Path | None = None,
        zip_api_src: LiveSourceAdapter | None = None,
        fetch_rule: Literal["never", "always", "one_per_day"] = "one_per_day",
        csv_file: str = "",
        clock: Clock | None = None,
    ) -> None:
        super().__init__(folder)
        self.zip_file = zip_file
        self.zip_dir = zip_dir
        self.zip_api_src = zip_api_src
        self.fetch_rule = fetch_rule
        self.csv_file = csv_file
        self.bind_clock(clock)

    def _local_path(self, dest_dir: Path) -> Path:
        if not self.zip_file:
            raise ValueError("static ZippedCSV needs zip_file (live uses zip_dir)")
        return self._base_dir() / self.zip_file

    def _dated_path(self, dest_dir: Path) -> Path:
        return Path(dest_dir) / f"{self._today()}.zip"

    def fetch_new(self, dest_path: Path) -> Path:
        """Pull via the client's ``LiveSourceAdapter`` into the dated path."""
        if self.zip_api_src is None:
            raise ValueError("live ZippedCSV needs zip_api_src (or fetch_rule='never')")
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        return self.zip_api_src.get_zip(dest_path)

    def load_records(self) -> Iterable[dict[str, Any]]:
        """Resolve the zip (fetching when live), then stream the CSV member.

        Constant memory: the binary zip member streams through
        ``TextIOWrapper`` row by row — never materialised whole.
        """
        if not self.csv_file:
            raise ValueError("ZippedCSV needs csv_file (inner member)")
        if self.zip_dir is not None:
            zip_path = self.ensure_fresh(self._base_dir() / self.zip_dir)
        else:
            zip_path = self._local_path(self._base_dir())
        try:
            archive = zipfile.ZipFile(zip_path)
        except FileNotFoundError:
            raise ValueError(f"zip not found: {zip_path}") from None
        try:
            member = archive.open(self.csv_file)
        except KeyError:
            archive.close()
            raise ValueError(f"{zip_path}: member {self.csv_file!r} not in zip") from None
        with archive, member, io.TextIOWrapper(member, encoding="utf-8-sig", newline="") as text:
            for row in csv.DictReader(text):
                yield {key: ("" if value is None else value) for key, value in row.items()}


class CSVFile(FileSource):
    """Plain CSV file inside a registered folder."""

    def __init__(self, folder: CloudFolder | None, path: str | Path, **kwargs: Any) -> None:
        super().__init__(folder)
        self.path = path

    def load_records(self) -> Iterable[dict[str, Any]]:
        """Stream the file's CSV rows (string-verbatim)."""
        yield from _read_csv_rows(self._base_dir() / self.path)


class JSONFile(FileSource):
    """JSON/NDJSON file inside a registered folder."""

    def __init__(self, folder: CloudFolder | None, path: str | Path, **kwargs: Any) -> None:
        super().__init__(folder)
        self.path = path

    def load_records(self) -> Iterable[dict[str, Any]]:
        """Stream the file's JSON rows (array or NDJSON)."""
        yield from _read_json_rows(self._base_dir() / self.path)


class LiveSourceAdapter(Protocol):
    """Epicollect-style dated-pull provider (client side)."""

    def get_zip(self, dest_path: Path) -> Path: ...


class MediaSourceAdapter(Protocol):
    """Client media downloader: True=bytes, False=404/missing, raise=retry.

    ``captured_at`` is the ISO capture date from the media index when known;
    adapters with an age gate may skip stale photos without fetching.
    """

    def download(
        self,
        name: str,
        dest: Path,
        captured_at: str | None = None,
        *,
        max_age_days: int | None = None,
    ) -> bool: ...


class SyncRunner(Protocol):
    """Injectable ``rclone`` seam: temp-dir copies in tests."""

    def copy_from_remote(
        self,
        remote_id: str,
        local_root: Path,
        excludes: Sequence[str] = ...,
        subdirs: Sequence[str] = ...,
    ) -> None: ...
    def copy_to_remote(
        self,
        local_root: Path,
        remote_id: str,
        excludes: Sequence[str] = ...,
        subdirs: Sequence[str] = ...,
    ) -> None: ...
    def delete_remote(self, remote_id: str, rel_path: str) -> None: ...
    def list_remote_files(self, remote_id: str, rel_dir: str) -> list[str]: ...


class ReleaseAdapter(Protocol):
    """Wraps the real SQLiteReleaseAdapter API verbatim."""

    def read_path(self) -> AbstractContextManager[Path]: ...
    def write_path(self) -> AbstractContextManager[Path]: ...


class ReleaseAdapterFactory(Protocol):
    """Builds per-db handles; `exists` is side-effect-free local presence.

    Probing (media rebuild discovery) uses `exists` — it must never create
    files or touch the network, unlike `__call__` which resolves/creates.
    `remote_exists` is the explicit network-touching counterpart, used only
    for blank-index shard discovery; it must swallow transport errors and
    report False rather than fail a backfill.
    """

    def __call__(self, db_id: str) -> ReleaseAdapter: ...
    def exists(self, db_id: str) -> bool: ...
    def remote_exists(self, db_id: str) -> bool: ...


class Clock(Protocol):
    """Injectable UTC clock (system in prod, fixed/manual in tests)."""

    def utcnow(self) -> datetime: ...


class CloudProvider(EmitsRunLog, ABC):
    """Single-level provider ABC: two transports plus shared guards."""

    @abstractmethod
    def sync(
        self,
        local_dir: Path,
        remote_id: str,
        direction: SyncDirection,
        excludes: Sequence[str] = (),
    ) -> None:
        """One transport call (``rclone copy`` for GoogleDrive)."""
        raise NotImplementedError("eco#8 Phase 6: provider transports")

    @abstractmethod
    def delete_remote(self, remote_id: str, rel_path: str) -> None:
        """Explicit remote delete (freeze collapse, log pruning)."""
        raise NotImplementedError("eco#8 Phase 6: provider transports")

    @abstractmethod
    def list_remote_files(self, remote_id: str, rel_dir: str) -> list[str]:
        """List remote files under ``rel_dir`` (posix rel paths, files only)."""
        raise NotImplementedError("eco#8 Phase 6: provider transports")


_STUB = "eco#8 Phase 1+: entry-point implementation"


class Pipeline:
    """Rooted object graph: register tablesets, archives, folders; run."""

    def __init__(
        self,
        data_root: str | Path,
        *,
        dev_mode: bool = False,
        run_label: str = "pipeline",
        secrets_to_redact: Sequence[str] = (),
        release_adapter_factory: ReleaseAdapterFactory | None = None,
        sync_runner: SyncRunner | None = None,
        clock: Clock | None = None,
        logs_dir: str | Path | None = None,
    ) -> None:
        raise NotImplementedError(_STUB)

    @property
    def log(self) -> RunLog:
        raise NotImplementedError(_STUB)

    def tableset(self, name: str) -> TableSet:
        raise NotImplementedError(_STUB)

    def media_archive(self, archive_id: str) -> MediaArchive:
        raise NotImplementedError(_STUB)

    @property
    def cloud_folders(self) -> Sequence[CloudFolder]:
        raise NotImplementedError(_STUB)

    def cloud_folder(self, local_name: str) -> CloudFolder:
        raise NotImplementedError(_STUB)

    def register_tableset(
        self,
        name: str,
        *,
        db_id: str,
        publish_to_github: bool = False,
        github_repo: str | None = None,
        github_token: str | None = None,
        code_repo_path: str | Path | None = None,
        media_archive: MediaArchive | None = None,
    ) -> TableSet:
        raise NotImplementedError(_STUB)

    def register_media_archive(
        self,
        archive_id: str,
        *,
        publish_to_github: bool = False,
        source_adapter: MediaSourceAdapter | None = None,
        placeholders_dir: str | Path | None = None,
        default_placeholder: str | None = None,
        max_archive_bytes: int = 1_000_000_000,
    ) -> MediaArchive:
        raise NotImplementedError(_STUB)

    def register_cloud_folder(
        self,
        provider: CloudProvider,
        local_dir: str | Path,
        remote_id: str,
        *,
        sync_type: SyncType = "twoway",
        dev_remote_id: str | None = None,
        deferred_subdirs: Sequence[str] = (),
    ) -> CloudFolder:
        raise NotImplementedError(_STUB)

    def set_tableset_order(self, *names: str) -> None:
        raise NotImplementedError(_STUB)

    def sync_cloud_folders(self) -> None:
        raise NotImplementedError(_STUB)

    def run_all(self, tablesets: Sequence[str] | None = None) -> None:
        raise NotImplementedError(_STUB)

    def publish_outputs(self) -> None:
        raise NotImplementedError(_STUB)

    def prune_remote_logs(
        self, *, retention_days: int | None = None, retention_runs: int | None = None
    ) -> list[str]:
        raise NotImplementedError(_STUB)

    def prune_remote_dir(
        self, folder: CloudFolder, rel_subdir: str, keep: Sequence[str]
    ) -> list[str]:
        raise NotImplementedError(_STUB)

    def is_consumable(self) -> bool:
        raise NotImplementedError(_STUB)


class TableSet:
    """One database, one lifecycle: tables, managed writes, publish."""

    def register_table(
        self,
        name: str,
        schema: list[FieldSpec],
        *,
        evolve: bool = False,
        media_date_field: str | None = None,
    ) -> Table:
        raise NotImplementedError(_STUB)

    def register_view(self, name: str, sql: str) -> None:
        raise NotImplementedError(_STUB)

    def open_db(self) -> AbstractContextManager[Path]:
        raise NotImplementedError(_STUB)

    def write_connection(self) -> AbstractContextManager:
        raise NotImplementedError(_STUB)

    def record_managed_write(
        self,
        table_id: str,
        *,
        inserted: int = 0,
        updated: int = 0,
        deleted: int = 0,
        detail: dict | None = None,
    ) -> BatchReport:
        raise NotImplementedError(_STUB)

    def publish(self) -> None:
        raise NotImplementedError(_STUB)

    def is_consumable(self) -> bool:
        raise NotImplementedError(_STUB)

    def load_all(self) -> None:
        raise NotImplementedError(_STUB)

    def freeze_collapse(self, version: str, allow_partial: bool = False) -> BatchReport:
        raise NotImplementedError(_STUB)

    def unfreeze(self, version: str, *, reason: str) -> None:
        raise NotImplementedError(_STUB)

    def delete_today_package(self, version: str) -> bool:
        raise NotImplementedError(_STUB)

    @property
    def media(self) -> MediaService:
        raise NotImplementedError(_STUB)


class Table:
    """Versioned sources, explicit order, free-form mapping."""

    def register_data_source(
        self,
        *,
        version: str,
        source: FileSource,
        pk_rule: Callable,
        map_fn: Callable,
        merge_policy: MergePolicy = "first_version_wins",
        on_error: OnError = "fail",
        on_orphan: OnOrphan = "fail",
        branch: str = "",
        hash_exclude: Sequence[str] = (),
        decoder: Callable | None = None,
        corrections: CorrectionSet | None = None,
        allow_empty: bool = False,
        frozen: bool,
    ) -> DataSource:
        raise NotImplementedError(_STUB)

    def data_source_load_order(self, *sources: DataSource) -> None:
        raise NotImplementedError(_STUB)

    def load_all_data_sources(self) -> None:
        raise NotImplementedError(_STUB)

    def transform_scoped(self, version: str, pks: Sequence[str] | None = None) -> BatchReport:
        raise NotImplementedError(_STUB)


class DataSource:
    """One source's binding against one table version."""

    @property
    def version(self) -> str:
        raise NotImplementedError(_STUB)

    @property
    def branch(self) -> str:
        raise NotImplementedError(_STUB)

    def is_frozen(self) -> bool:
        raise NotImplementedError(_STUB)

    @property
    def source(self) -> FileSource:
        raise NotImplementedError(_STUB)


class MediaArchive:
    """Size-rolling blob archives rooted at one archive id."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


class MediaService:
    """Read side against one tableset DB: serve/ref + retry."""

    def serve(self, ref: int | str) -> MediaResult:
        raise NotImplementedError(_STUB)

    def retry(self, names: Sequence[str] | None = None) -> BatchReport:
        raise NotImplementedError(_STUB)

    def backfill(
        self, names: Sequence[str] | None = None, only_statuses: tuple[str, ...] = ("pending",)
    ) -> BatchReport:
        raise NotImplementedError(_STUB)


class CloudFolder:
    """Registered folder handle: sync per sync_type."""

    local_dir: Path
    remote_id: str

    def sync(self) -> None:
        raise NotImplementedError(_STUB)


class RunLog:
    """Dual-sink run logging: JSONL file plus console renderer."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


__all__ = [
    "BatchKind",
    "BatchReport",
    "CSVFile",
    "Clock",
    "CloudFolder",
    "CloudProvider",
    "DataSource",
    "EmitsRunLog",
    "FieldSpec",
    "FieldType",
    "FileSource",
    "JSONFile",
    "LiveFileSource",
    "LiveSourceAdapter",
    "MediaArchive",
    "MediaResult",
    "MediaService",
    "MediaSourceAdapter",
    "MediaStatus",
    "MergePolicy",
    "OnError",
    "OnOrphan",
    "Pipeline",
    "ReleaseAdapter",
    "ReleaseAdapterFactory",
    "RunLog",
    "SyncDirection",
    "SyncRunner",
    "SyncType",
    "Table",
    "TableBinding",
    "TableSet",
    "TableSpec",
    "ZippedCSV",
]
