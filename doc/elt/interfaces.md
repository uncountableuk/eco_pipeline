# Canonical interface surface (engine) — production-code ready

Part of the [ELT set](README.md). The complete external + internal contract.
`src/eco_pipeline/interfaces.py` holds the vocabulary and `schema.sql` carries the DDL
(see `raw-store.md`, `media.md`). Concrete services live in their own modules and are
re-exported through `eco_pipeline`.

Implementation placement: `interfaces.py` holds the
importable vocabulary (value objects, protocols, ABCs, the `FileSource`
family) plus contract-shaped entry points; runtime logic lives beside
each entry point (`runlog.py`, `rawstore.py`, `tables.py`, `pipeline.py`,
`media.py`, `folders.py`), and the concrete classes subclass the
contracts. `schema.sql` carries the `main` + `archive` sections.

```python
from __future__ import annotations
from abc import ABC, abstractmethod
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Literal, Mapping, Protocol, Sequence

FieldType = Literal["int", "float", "str", "bool", "date", "datetime", "media_ref", "json"]
MediaStatus = Literal["pending", "present", "placeholder", "missing"]
BatchKind = Literal["ingest", "transform", "migration", "media"]
SyncDirection = Literal["push", "pull"]
SyncType = Literal["twoway", "push", "pull"]   # twoway = pull at run start, push at run end
MergePolicy = Literal["first_version_wins", "latest_version_wins", "append_only"]
OnError = Literal["fail", "quarantine"]     # default "fail"; quarantine is explicit opt-in
SchemaDriftPolicy = Literal["fail", "migrate", "recreate"]  # default "fail"

# --- Value objects (frozen dataclasses) ---

@dataclass(frozen=True)
class FieldSpec:
    name: str; type: FieldType; nullable: bool = True; pk: bool = False
    fk: tuple[str, str] | None = None       # logical-only: e.g. ("surveys", "survey_id"); no DDL REFERENCES

@dataclass(frozen=True)
class TableSpec:
    name: str; schema: list[FieldSpec]

@dataclass(frozen=True)
class TableBinding:
    source: "FileSource"     # ZippedCSV | CSVFile | JSONFile — exposes load_records()
    pk_rule: Callable[[Mapping[str, Any]], str]   # single key, \x1f-joined, or content-derived
    map_fn: Callable[..., list[dict[str, Any]]]    # (rows) or (rows, emit); free-form output
    merge_policy: MergePolicy = "first_version_wins"  # engine default preserves ballast-skip
    on_error: OnError = "fail"                        # quarantine is opt-in per source
    hash_exclude: list[str] = field(default_factory=list)  # stored verbatim, omitted from hash only
    decoder: Callable[[Any], list[dict[str, Any]]] | None = None

@dataclass(frozen=True)
class BatchReport:
    batch_id: int | None      # None for pure no-ops
    kind: str                 # ingest | transform | migration | media
    tables_affected: list[str]
    inserted: int = 0; updated: int = 0
    skipped_ballast: int = 0; skipped_identical: int = 0; rejected_frozen: int = 0
    deleted: int = 0          # live-mirror pruned raw rows

@dataclass(frozen=True)
class MediaResult:
    data: bytes | None
    status: MediaStatus
    is_placeholder: bool
    name: str
    media_id: int | None = None
    blob_hash: str | None = None

# --- Shared vocabulary: every source streams records ---

class EmitsRunLog(ABC):
    """Structured logging bound to the run's RunLog. Engine components and client
    factories use it so every load-adjacent call emits registry codes."""
    def _emit(self, code: str, level: str, message: str, data: dict | None = None) -> None: ...

class FileSource(EmitsRunLog, ABC):
    """Anything a table can ingest. Implementations stream records (generators welcome);
    the loader batches SQLite writes (executemany, ~5k-row chunks) inside the transaction."""
    def __init__(self, folder: "CloudFolder | None", ...) -> None: ...
    @abstractmethod
    def load_records(self) -> Iterable[dict[str, Any]]: ...  # canonical raw payload dicts

class LiveFileSource(FileSource):
    """FileSource with a fetch rule evaluated against the local dir (bound Clock, else UTC)."""
    fetch_rule: Literal["never", "always", "one_per_day"] = "one_per_day"
    def bind_clock(self, clock: "Clock | None") -> "FileSource": ...
    def ensure_fresh(self, dest_dir: Path) -> Path: ...  # concrete: never=as-is;
        # always=fetch; one_per_day=skip if today's dated file exists
    @abstractmethod
    def fetch_new(self, dest_path: Path) -> Path: ...    # perform the actual fetch

class ZippedCSV(LiveFileSource):
    def __init__(self, folder: "CloudFolder | None", zip_file: str | Path | None, *,
                 zip_dir: str | Path | None = None, zip_api_src: "LiveSourceAdapter | None" = None,
                 fetch_rule: str = "one_per_day", csv_file: str = "",
                 clock: "Clock | None" = None, ...) -> None: ...
class CSVFile(FileSource):
    def __init__(self, folder: "CloudFolder | None", path: str | Path, ...) -> None: ...
class JSONFile(FileSource):
    def __init__(self, folder: "CloudFolder | None", path: str | Path, ...) -> None: ...

# --- Pluggable protocols (client + test seams; stdlib only) ---

class LiveFetchable(Protocol):
    def fetch_live(self, dest: Path, *, refresh: bool = False) -> Path: ...

class RcloneAddress:            # frozen dataclass
    target: str
    flags: tuple[str, ...] = ()

class AssetResolutionContext:   # public pipeline/step fields + engine plumbing
    pipeline: Any; name: str; is_output: bool; dev_mode: bool
    clock: Any = None; log: Any = None

class AssetResolver(Protocol):
    def handles(self, asset: Any) -> bool: ...
    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any: ...
    def missing_reason(self, asset: Any) -> str | None: ...
    def touched_databases(self, asset: Any) -> Sequence[Any]: ...

class ExternalLinkResolver(Protocol):
    def resolve_url(self, key: str, value: Any, *, dev_mode: bool = False) -> str | None: ...
    # Pipeline.register_link_resolver(...) chains resolvers newest-first for
    # clickable site-rule identifiers (built-in GoogleSheetsLinkResolver links
    # *spreadsheet_id / *sheet_id rules); return absolute http(s) URLs or None.

class LiveSourceAdapter(Protocol):
    def get_zip(self, dest_path: Path) -> Path: ...      # Epicollect-style dated pull

class MediaSourceAdapter(Protocol):
    def download(self, name: str, dest: Path, captured_at: str | None = None,
                 *, max_age_days: int | None = None) -> bool: ...
    # True=bytes, False=404/missing; transient failures raise (status kept, retried later).
    # captured_at (ISO date from the media index) lets age-gated adapters skip stale
    # photos without fetching; runtime max_age_days overrides construction defaults;
    # adapters without a gate ignore it (legacy adapters without the kwarg still work).

# --- Framework-owned Epicollect transport (epicollect.py) ---
# One shared object per run implements both seams above off one injected session
# + one token cache. Consumers supply credentials + a declarative pull spec —
# no consumer domain (no windows, filenames, ref discovery) lives here.

class EpicollectCredentials:   # frozen dataclass: client_id, client_secret, project_slug
    ...                        # secret validated lazily at first fetch, never at build
class EpicollectExport:        # frozen dataclass: ref_type ("form"|"branch"), ref, filename
    ...
class EpicollectPullSpec:      # frozen dataclass: entries + from_date/end_date
    ...
class EpicollectProject:       # constructed once per run: (credentials, session=None, log=None, max_media_age_days=None)
    def fetch_forms(self) -> list[dict]: ...            # project structure for caller-side mapping
    def export_csv(self, entry: EpicollectExport, from_date: str, end_date: str) -> str: ...
    def pull_adapter(self, spec: EpicollectPullSpec) -> EpicollectPullAdapter: ...  # shares token
    def download(self, name: str, dest: Path, captured_at: str | None = None) -> bool: ...
        # MediaSourceAdapter + age gate: stale captures skip without fetching (EPICOLLECT_MEDIA_SKIPPED_STALE).
class EpicollectPullAdapter:   # LiveSourceAdapter bound to one spec
    @property
    def spec(self) -> EpicollectPullSpec: ...
    def get_zip(self, dest_path: Path) -> Path: ...     # exports each entry, packs the zip

class SyncRunner(Protocol):
    # provider= is optional; when supplied the runner asks it for rclone
    # addressing/flags (GoogleDrive implements the provider contract).
    def copy_from_remote(self, remote_id, local_root, excludes=(), subdirs=(), *, provider=None) -> None: ...
    def copy_to_remote(self, local_root, remote_id, excludes=(), subdirs=(), *, provider=None) -> None: ...
    def delete_remote(self, remote_id: str, rel_path: str, *, provider=None) -> None: ...
    def list_remote_files(self, remote_id: str, rel_dir: str, *, provider=None) -> list[str]: ...

class ReleaseAdapter(Protocol):   # wraps the real SQLiteReleaseAdapter API verbatim
    def read_path(self) -> AbstractContextManager[Path]: ...
    def write_path(self) -> AbstractContextManager[Path]: ...
class ReleaseAdapterFactory(Protocol):
    def __call__(self, db_id: str) -> ReleaseAdapter: ...
    def exists(self, db_id: str) -> bool: ...   # side-effect-free local presence;
        # probing uses this — never file creation, never network
# factory("main"), factory("media-0001"), factory("media-0002"), ...

class Clock(Protocol):
    def utcnow(self) -> datetime: ...                     # tz-aware UTC, never naive

class CloudProvider(EmitsRunLog, ABC):
    def external_url(self, remote_id: str) -> str | None: ...  # optional public URL
    """Single-level ABC: two abstract transport methods + shared guards. S3/Dropbox
    specialisms inherit; no deeper hierarchy until a second provider exists."""
    @abstractmethod
    def sync(self, local_dir: Path, remote_id: str, direction: SyncDirection,
             excludes: Sequence[str] = ()) -> None: ...
    @abstractmethod
    def delete_remote(self, remote_id: str, rel_path: str) -> None: ...

# --- The object graph (client entry points) ---

class Pipeline:
    def __init__(self, data_root: str | Path, *, dev_mode: bool = False,
                 run_label: str = "pipeline",
                 secrets_to_redact: Sequence[str] = (),
                 release_adapter_factory: ReleaseAdapterFactory | None = None,
                 sync_runner: SyncRunner | None = None,
                 clock: Clock | None = None,
                 logs_dir: str | Path | None = None) -> None: ...
    # NOTE: no dev_drive_folder_id, no data-root layout opinions — dev remotes live per-folder.
    @property
    def log(self) -> "RunLog": ...
    def tableset(self, name: str) -> "TableSet": ...   # public lookup; fail-loud
    def media_archive(self, archive_id: str) -> "MediaArchive": ...  # public lookup
    @property
    def cloud_folders(self) -> list["CloudFolder"]: ...  # registration order snapshot
    def cloud_folder(self, local_name: str) -> "CloudFolder": ...  # by dir name, dev-aware
    def register_tableset(self, name: str, *, db_id: str,
                          publish_to_github: bool = False,   # explicit opt-in; dev forces local
                          github_repo: str | None = None, github_token: str | None = None,
                          code_repo_path: str | Path | None = None,
                          media_archive: "MediaArchive | None" = None) -> "TableSet": ...
    def register_media_archive(self, archive_id: str, *,
                               publish_to_github: bool = False,
                               source_adapter: MediaSourceAdapter | None = None,
                               placeholders_dir: str | Path | None = None,
                               default_placeholder: str | None = None,
                               max_archive_bytes: int = 1_000_000_000,
                               github_repo: str | None = None,
                               github_token: str | None = None,
                               code_repo_path: str | Path | None = None,
                               release_adapter_factory: ReleaseAdapterFactory | None = None,
                               ) -> "MediaArchive": ...
        # Shard handles mirror the tableset rule: explicit factory wins, else the
        # pipeline-wide factory, else the connect/local fallback (publish needs creds).
    def register_asset_resolver(self, resolver: AssetResolver) -> AssetResolver: ...
    def asset_resolver_for(self, asset: Any) -> AssetResolver | None: ...
    def register_cloud_folder(self, provider: CloudProvider, local_dir: str | Path,
                              remote_id: str, *, sync_type: SyncType = "twoway",
                              dev_remote_id: str | None = None,
                              deferred_subdirs: Sequence[str] = ()) -> "CloudFolder": ...
    def set_tableset_order(self, *names: str) -> None: ...   # default: registration order
    def sync_cloud_folders(self) -> None: ...                # per-folder sync_type; output deferral below
    def run_all(self, tablesets: Sequence[str] | None = None) -> None:  # optional bundle
    def publish_outputs(self) -> None: ...   # guard: every tableset consumable, else fail loudly
    def is_consumable(self) -> bool: ...     # all tablesets consumable

class TableSet:
    def register_table(self, name: str, schema: list[FieldSpec], *, evolve: bool = False,
                       media_date_field: str | None = None,
                       on_schema_drift: SchemaDriftPolicy | None = None) -> "Table": ...
        # media_date_field: row field captured as media_index.captured_at for this table's media.
    def register_view(self, name: str, sql: str) -> None: ...   # re-created around swaps
    def open_db(self) -> AbstractContextManager[Path]: ...  # read-only downstream access
    def write_connection(self) -> AbstractContextManager: ...  # managed-write escape hatch;
        # auto-creates sourceless (managed-only) tables from spec; marks predicate unreceipted
    def record_managed_write(self, table_id: str, *,
                             inserted=0, updated=0, deleted=0, detail=None) -> BatchReport: ...
        # validates against spec, writes kind='transform' receipt, clears the unreceipted mark
    def publish(self) -> None: ...
    def is_consumable(self) -> bool: ...
    def load_all(self) -> None: ...
    def freeze_collapse(self, version: str, allow_partial: bool = False) -> BatchReport: ...
    def unfreeze(self, version: str, *, reason: str) -> None: ...   # all tables bound to it
    def delete_today_package(self, version: str) -> bool: ...
    @property
    def media(self) -> "MediaService": ...   # serve(ref) / retry(...) / backfill(...) against this DB's index

class Table:
    def register_data_source(self, *, version: str, source: FileSource,
                             pk_rule: Callable, map_fn: Callable,
                             merge_policy: MergePolicy = "first_version_wins",
                             on_error: OnError = "fail",
                             hash_exclude: Sequence[str] = (),
                             decoder: Callable | None = None,
                             corrections: "CorrectionSet | None" = None,
                             allow_empty: bool = False,
                             frozen: bool) -> "DataSource": ...
        # corrections: frozen-only audited PatchRecord/DropRecord set (see transform-orchestrator.md)
        # allow_empty: live-source opt-in to prune an empty upstream export (default breaker raises)
    def data_source_load_order(self, *sources: "DataSource") -> None:  # default: registration
    def load_all_data_sources(self) -> None: ...

class DataSource:
    @property
    def version(self) -> str: ...
    def is_frozen(self) -> bool: ...
    @property
    def source(self) -> FileSource: ...      # .load_records() directly callable

class MediaArchive: ...    # handle from register_media_archive; shards derived via factory
    # archive_exists(seq): side-effect-free probe (factory `exists`, no create, no net)
class CloudFolder: ...     # handle; .sync() per sync_type (deferred_subdirs only on publish)
class RunLog: ...          # info/warn/error + span(); central redaction; engine + <PROJECT>_* codes
```

Conventions locked here: `db_id` charset `^[a-z0-9-]+$`; local-first publishing (opt-in per
tableset/archive; dev forces local); `__source_pk__` SHOULD (advisory, attributed by ordinal
when absent); engine codes bare, clients `<PROJECT>_*`; `record_managed_write` =
`kind='transform'` with `detail.origin='managed-api'`.

## Google OAuth & Sheets adapters (stdlib)

```python
# OAuth refresh (google_auth.py): lazy, offline-safe construction; stdlib urllib.
google_auth = GoogleOAuth(
    client_id=..., client_secret=..., oauth_token_b64=...,  # base64 or raw JSON
    log=pipe.log, clock=pipe.clock, opener=None,              # injectable seams
)
google_auth.access_token()            # cached bearer token until expiry
google_auth.headers()                 # {"Authorization": "Bearer ..."}
google_auth.rclone_credentials()      # GOOGLE_DRIVE_* dict for GoogleDrive(auth=...)
google_auth.invalidate()              # force refresh on next access_token()

# Inbound reference workbook (gsheets.py): one values:batchGet per fetch.
wb = GoogleSheetsWorkbook(auth=google_auth, spreadsheet_id="<spreadsheet-id>",
                          tabs=["Reference Species", "Site Registry"],
                          log=pipe.log, clock=pipe.clock)
ref_json = wb.fetch(drive.file("inputs/ref_data.json"))   # deterministic UTF-8 envelope
# envelope: {"spreadsheet_id": ..., "fetched_at": ..., "tabs": {tab: [[...], ...]}}
src = BundledJSON(file=ref_json, tab="Site Registry", header_row=0)  # FileSource
# header_row is 0-based; short rows right-pad "", blank rows skip, trailing empty
# header cells trim; trailing spaces and multiline cells survive replay.

# Outbound tab writer (gsheets.py): AssetSpec-shaped, non-destructive A1 overwrite.
tab = GoogleSheetTab(auth=google_auth, spreadsheet_id="<spreadsheet-id>",
                     tab_name="Report", value_input_option="USER_ENTERED",
                     dev_mode=pipe.dev_mode, dev_spreadsheet_id=None,
                     log=pipe.log)
tab.write_rows(headers, rows)         # values:update A1 -> batchUpdate grid resize
# Resizes rowCount=max(2, len(rows)+1) and columnCount=max(1, len(headers)) together;
# empty rows blank A2:<last_col>2 first; 429/5xx retry with bounded backoff.
# dev_mode + no dev_spreadsheet_id -> SHEET_PUBLISH_SKIPPED_DEV + preview CSV under
# <drive-dev>/output/_sheets_preview/<tab>.csv; production is never touched.
```

`GoogleOAuth` registers the client secret, encoded token, refresh token and
minted access tokens with the bound `RunLog` for central redaction. Tests inject
an in-process opener/sleep/clock; no live Google calls run in `make test`.


## Composable core additions

```python
class AssetSpec(Protocol):
    @property
    def asset_id(self) -> str: ...
    @property
    def kind(self) -> str: ...
    @property
    def label(self) -> str: ...
    def describe_markdown(self, *, dev_mode: bool = False) -> str: ...

class SiteConfig: ...        # frozen identity/rules + digest()
class ConfigField: ...       # name, type, default, required, choices, description
class StepConfig(Mapping): ...  # immutable resolved config + require()/digest()
class ConfigStore: ...       # config/pipeline_config[.dev].sqlite
class StepCache: ...         # cache/step_cache[.dev].sqlite + digest()/is_fresh()/record()
class Database: ...          # physical lifecycle; register_tableset()/tableset()
class ReadTable / WriteTable / RawSliceHandle / MediaReader / MediaWriter / SheetTabSink: ...
class Step: ...              # frozen; no .run(); validated at construction
class Workflow: ...          # flattened steps; config_schema(); describe()
class WorkflowRunner: ...    # six-phase lifecycle via Pipeline.run_workflow()
```

Pipeline adds `register_site_config`, `site_config`, `register_database`,
`database`, `local_file`, `local_dir`, `register_step`, `register_workflow`,
`workflow`, `get_config`, `set_config`, `reset_config`, `run_workflow`,
`register_dashboard_tab`, `dashboard_tab`, `dashboard_tabs`, and `describe`.
Errors include `ConfigError`, `ConfigRegistrationError`,
`UnknownConfigKeyError`, `MissingRequiredConfigError`,
`MissingPrerequisiteError`, `PipelineConstructionError`, and
`QuarantineNotEmptyError`.

## Dashboard, registry and custom tabs

```python
@dataclass(frozen=True)
class PipelineRegistration:
    pipeline_id: str                   # ^[a-z0-9][a-z0-9_-]*$
    title: str
    factory: Callable[..., Pipeline]   # (data_root, dev_mode) convention
    default: bool = False              # at most one per app
    order: int = 0                     # switcher tie-breaker

class DashboardApp:
    def __init__(self, data_root: str | Path | None = None, *,
                 dev_mode: bool = False) -> None: ...
    def register(self, registration: PipelineRegistration) -> None: ...
    @property
    def pipelines(self) -> tuple[PipelineRegistration, ...]: ...
    @property
    def default_pipeline(self) -> PipelineRegistration: ...
    def get(self, pipeline_id: str) -> PipelineRegistration: ...
    def resolve_pipeline(self, pipeline_id: str, *, dev_mode: bool | None = None,
                         data_root: str | Path | None = None) -> Pipeline: ...

# Custom tab API (see blocks.py for the frozen UIBlock catalogue):
tab = pipe.register_dashboard_tab(DashboardTab(
    tab_id="overview", title="Overview", render_fn=render_fn,
    image_providers={"chart": provider}, action_handlers={"ack": handler},
    default=True,
))
ctx = DashboardContext(pipeline, dev_mode=False, query=..., query_string=...)  # pipeline/dev_mode/site_config/query_param()/
# database_path(name)/open_database_ro(name)/list_downloads(asset_id)
```

CLI `--app` accepts a `DashboardApp` factory (with optional `--pipeline`)
or a legacy `Pipeline` factory; `python3 -m eco_pipeline.dashboard` serves
one process/port with `/p/<pipeline_id>/...` routes. Full route table,
isolation paths, security guards and dependency governance live in
`dashboard.md`.
