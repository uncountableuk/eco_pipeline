# Canonical interfaces (engine) — production-code ready

Part of the [ELT set](README.md). The complete external + internal contract. Implementation
must match these signatures and semantics; pseudocode bodies are illustrative only. No logic
lives here beyond contracts. Slice 1 encodes this file as `src/eco_pipeline/interfaces.py`
plus `schema.sql` (see `raw-store.md`, `media.md` for DDL).

```python
from __future__ import annotations
from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Literal, Mapping, Protocol, Sequence

FieldType = Literal["int", "float", "str", "bool", "date", "media_ref"]
MediaStatus = Literal["pending", "present", "placeholder", "missing"]
BatchKind = Literal["ingest", "transform", "migration", "media"]
SyncDirection = Literal["push", "pull"]           # push = local→remote, pull = remote→local
SyncType = Literal["twoway", "push", "pull"]

# --- Value objects (frozen dataclasses) ---

@dataclass(frozen=True)
class FieldSpec:
    name: str; type: FieldType; nullable: bool = True; pk: bool = False

@dataclass(frozen=True)
class TableSpec:
    name: str; schema: list[FieldSpec]

@dataclass(frozen=True)
class TableBinding:          # one source's contract against one table
    source: "FileSource"     # ZippedCSV | CSVFile | JSONFile | ... (see below)
    pk_rule: Callable[[Mapping[str, Any]], str]   # single key, \x1f-joined, or content-derived
    map_fn: Callable[..., list[dict[str, Any]]]    # (rows) or (rows, emit); pure apart from emit
    hash_exclude: list[str] = field(default_factory=list)  # stored verbatim, omitted from hash only
    decoder: Callable[[Any], list[dict[str, Any]]] | None = None  # non-CSV/JSON members

@dataclass(frozen=True)
class BatchReport:
    batch_id: int | None      # None for pure no-ops
    kind: BatchKind
    tables_affected: list[str]
    inserted: int = 0; updated: int = 0
    skipped_ballast: int = 0; skipped_identical: int = 0; rejected_frozen: int = 0

@dataclass(frozen=True)
class MediaResult:
    data: bytes | None
    status: MediaStatus
    is_placeholder: bool
    name: str
    media_id: int | None = None
    blob_hash: str | None = None

# --- Shared vocabulary: every source helper exposes load_records() ---

class EmitsRunLog(ABC):
    """Mixin: structured logging bound to the run's RunLog. Engine components and
    client factories use it so every load_table-adjacent call emits registry codes."""
    def _emit(self, code: str, level: str, message: str, data: dict | None = None) -> None: ...

class FileSource(EmitsRunLog, ABC):
    """Anything a table can ingest: zips, plain files, future transports."""
    @abstractmethod
    def load_records(self) -> list[dict[str, Any]]: ...   # canonical raw payload dicts

class LiveFileSource(FileSource):
    """FileSource with a fetch rule evaluated against the local dir (UTC clock)."""
    fetch_rule: Literal["never", "always", "one_per_day"] = "one_per_day"
    def ensure_fresh(self, dest_dir: Path) -> Path: ...   # concrete: never=as-is;
        # always=fetch; one_per_day=skip if today's dated file exists
    @abstractmethod
    def fetch_new(self, dest_path: Path) -> Path: ...     # perform the actual fetch

class ZippedCSV(LiveFileSource):
    def __init__(self, zip_file: str | Path | None, *, zip_dir: str | Path | None = None,
                 zip_api_src: "LiveSourceAdapter | None" = None,
                 fetch_rule: str = "one_per_day", csv_file: str = "", ...) -> None: ...
    # frozen: zip_file set. live: zip_file None -> newest in zip_dir, else zip_api_src.get_zip().

class CSVFile(FileSource):
    def __init__(self, path: str | Path, ...) -> None: ...
class JSONFile(FileSource):
    def __init__(self, path: str | Path, ...) -> None: ...

# --- Pluggable protocols (client + test seams; stdlib only) ---

class LiveSourceAdapter(Protocol):
    def fetch_package(self, version: str, dest_path: Path) -> Path: ...
    def get_zip(self, dest_path: Path) -> Path: ...       # Epicollect-style dated pull

class MediaSourceAdapter(Protocol):
    def download(self, name: str, dest: Path) -> bool: ...  # True=bytes, False=404/missing;
        # transient failures raise (status kept, retried later) — never fail the run

class SyncRunner(Protocol):
    def copy_from_remote(self, remote_id, local_root, excludes=(), subdirs=()) -> None: ...
    def copy_to_remote(self, local_root, remote_id, excludes=(), subdirs=()) -> None: ...
    def delete_remote(self, remote_id: str, rel_path: str) -> None: ...

class ReleaseAdapter(Protocol):   # wraps the real db_id-bound SQLiteReleaseAdapter API
    def read_path(self) -> AbstractContextManager[Path]: ...
    def write_path(self) -> AbstractContextManager[Path]: ...
ReleaseAdapterFactory = Callable[[str], ReleaseAdapter]   # factory("main"), ("media-current"), ...

class Clock(Protocol):
    def utcnow(self) -> datetime: ...                     # tz-aware UTC, never naive

class CloudProvider(EmitsRunLog, ABC):
    """Abstract cloud backend (Google Drive now; S3/Dropbox later). Same methods,
    different transports. Only the GDrive specialism is implemented in v1."""
    @abstractmethod
    def sync(self, local_dir: Path, remote_id: str, direction: SyncDirection) -> None: ...
    @abstractmethod
    def delete_remote(self, remote_id: str, rel_path: str) -> None: ...

# --- The object graph (client entry points) ---

class Pipeline:
    def __init__(self, data_root: str | Path, *, dev_mode: bool = False,
                 dev_drive_folder_id: str | None = None, run_label: str = "pipeline",
                 secrets_to_redact: Sequence[str] = (),
                 release_adapter_factory: ReleaseAdapterFactory | None = None,
                 sync_runner: SyncRunner | None = None,
                 clock: Clock | None = None) -> None: ...
    # NOTE: no data_root/drive coupling here — folders register explicitly below.
    @property
    def log(self) -> "RunLog": ...
    def register_tableset(self, name: str, db: "SQLiteReleaseAdapter",
                          media_archive: "MediaArchive | None" = None) -> "TableSet": ...
    def register_media_archive(self, archive_id: str, db: "SQLiteReleaseAdapter",
                               *, source_adapter: "MediaSourceAdapter",
                               placeholders_dir: str | Path,
                               default_placeholder: str,
                               max_archive_bytes: int = 1_000_000_000) -> "MediaArchive": ...
    # archive is self-sufficient for backfill; tablesets reference it by handle
    def register_cloud_folder(self, provider: CloudProvider, local_dir: str | Path,
                              remote_id: str, *, sync_type: SyncType = "twoway",
                              dev_remote_id: str | None = None) -> "CloudFolder": ...
    def set_tableset_order(self, *names: str) -> None: ...   # default: registration order
    def sync_cloud_folders(self, direction: SyncDirection | None = None) -> None: ...
    def run_all(self, tablesets: Sequence[str] | None = None) -> None:  # optional bundle:
        # sync(down) -> tablesets in order (fetch/load/transform+publish, backfill, re-publish)
        # -> sync(up). GG drives the steps explicitly instead; both paths share the code.
    def publish_outputs(self) -> None: ...   # guard: every tableset consumable, else fail
    def is_consumable(self) -> bool: ...     # all tablesets consumable

class TableSet:
    def register_table(self, name: str, schema: list[FieldSpec]) -> "Table": ...
    def open_db(self) -> AbstractContextManager[Path]: ...   # read-only downstream access
    def publish(self) -> None: ...          # explicit publish (prod normally via run_all)
    def is_consumable(self) -> bool: ...
    def load_all(self) -> None: ...         # tables in dependency-safe order (client-ordered)
    def record_managed_write(self, table_id: str, *, inserted=0, updated=0, deleted=0,
                             detail=None) -> BatchReport: ...  # kind='ingest', origin managed-api

class Table:
    def register_data_source(self, *, version: str, source: FileSource,
                             map_fn: Callable, pk_rule: Callable,
                             hash_exclude: Sequence[str] = (),
                             decoder: Callable | None = None,
                             frozen: bool) -> "DataSource": ...
    def data_source_load_order(self, *sources: "DataSource") -> None:  # default: registration
    def load_all_data_sources(self) -> None: ...
    # managed writes (auto-record receipts; bypasses map_fn — validation is the client's):
    def insert_many(self, rows: list[dict]) -> BatchReport: ...
    def upsert_many(self, rows: list[dict], keys: Sequence[str]) -> BatchReport: ...
    def delete_where(self, predicate: str, params: Sequence = ()) -> BatchReport: ...

class DataSource:   # handle returned by register_data_source
    @property
    def version(self) -> str: ...
    def is_frozen(self) -> bool: ...
    @property
    def source(self) -> FileSource: ...      # .load_records() directly callable

class MediaArchive: ...    # handle from register_media_archive; shards managed internally
class CloudFolder: ...     # handle from register_cloud_folder; .sync() per sync_type
class RunLog: ...          # info/warn/error + span(); central redaction; engine + GG_* codes
```

Conventions locked here: `db_id` charset `^[a-z0-9-]+$` (dashes — `media-0001`, never dots);
`publish_to_github: bool = False` on adapter connect (local-first; publishing is explicit
opt-in; clean-tree gates publish, warns locally); `__source_pk__` injected, preservation
best-effort; engine log codes are bare, clients emit `<PROJECT>_*`.
