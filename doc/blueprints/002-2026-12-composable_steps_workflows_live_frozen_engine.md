# Architectural Blueprint: Composable Steps, Workflows, Live/Frozen Evolution & Reference Integrations

**Status:** IMPLEMENTED
**Implemented in:** `v0.3.0`

**Target Repository:** `uncountableuk/eco_pipeline` (generic, stdlib-only Python ELT engine — target `v0.3.0`)

**Companion Documents:**
- `001-2026-12-eco_pipeline_state_of_the_union.md` (project context, locked decisions, roadmap)
- `003-2026-12-first_class_configuration_and_step_cache.md` (`SiteConfig`, `StepConfig`, `ConfigStore`, `StepCache`)

**Audience:** Cold-reader engineers and AI coding agents implementing `v0.3.0` without prior conversation context.

---

## 1. Context & Problem Statement

### 1.1 Baseline State (`v0.2.1`)

`eco_pipeline` currently provides:
- `SQLiteReleaseAdapter` (GitHub Releases database snapshots with Git-ancestry provenance; dev sandbox for remote databases),
- `RawStore` (canonical JSON staging, immutability triggers for frozen versions, freeze collapse, quarantine, first-version-wins deduplication),
- `FieldSpec` validation and transactional `raw` → standard-table projection (`orchestrator`),
- `MediaArchive` / `MediaService` (rolling ≤ 1 GB SQLite blob shards, placeholder hashing, age-gated backfill, read API),
- `CloudFolder` / `rclone` sync (`twoway` copy-only, dev remote isolation),
- `EpicollectProject` transport and `RunLog` (secret-redacted JSONL), and
- `LocalReleaseAdapter` for local-only SQLite databases.

### 1.2 Structural Gaps

Consumers still have to build everything after standard-table loading in
bespoke scripts, leaving six structural gaps:

1. **No Composable Orchestration:** no declarative `Step`/`Workflow` model, no
   pre-flight prerequisite checks, no single-writer process lock, and no
   unified CLI.
2. **No Live Deletion Mirroring:** `RawStore` inserts and updates live rows but
   never prunes records deleted upstream from an active (`frozen=False`)
   source.
3. **No Audited Frozen Patch Mechanism:** occasional data-entry errors in
   historical frozen archives need replay-deterministic code corrections
   without mutating verbatim `raw` payloads.
4. **Google Integrations Left to Consumers:** stdlib OAuth token refresh and
   Google Sheets v4 read/write adapters are missing.
5. **Conflated Physical and Logical Storage:** `TableSet` represents both a
   physical SQLite file and a logical collection; local databases have no
   `.dev_sandbox` copy-on-write isolation.
6. **No Self-Description:** there is no machine-readable topology or Markdown/
   Mermaid introspection for assets, steps, workflows, or pipelines.

## 2. Options Considered

| Option | Why Rejected / Chosen |
| --- | --- |
| Adopt an external orchestrator (Airflow, Prefect, Dagster, Kedro) | Adds operational bloat and dependencies without GitHub Release SQLite storage, media shards, freeze semantics, or AI-oriented JSONL logs. **Rejected.** |
| Pass `pandas.DataFrame` between stages | Forces a heavy dependency into every contract and hides SQLite transaction/validation semantics. **Rejected.** |
| Let consumers define their own step/workflow protocols | Fragments audit logging, prerequisite checks, cache salting, and dashboard introspection. **Rejected.** |
| **Chosen:** small in-repo `Step`/`Workflow` engine over injected handles and explicit assets | Keeps core stdlib-only, enables uniform workflow execution, publishing, caching, and introspection, and remains open to any consumer library internally. |

## 3. Core Decisions & Invariants

1. **Stdlib-Only Core, Handle-Based Boundaries:** core ELT modules in
   `src/eco_pipeline` have zero third-party runtime dependencies (enforced by
   `tests/test_stdlib_guard.py`). `pandas.DataFrame` is never a framework
   contract type; steps receive lightweight handles.
2. **Three-Level Storage Hierarchy (`Database` ⊃ `TableSet` ⊃ `Table`):**
   - `Database` owns one physical `.sqlite` file, its system tables, and its
     GitHub Release or local sandbox lifecycle.
   - `TableSet` is a logical namespace of related tables inside a `Database`
     (existing flat `TableSet` usage remains backwards compatible).
   - `Table` is the atomic tabular input/output currency; a single step may
     read and write tables across different `TableSet`s and `Database`s.
3. **Local File Assets with Unconditional Root-Level Cloud Sync:** steps read
   and write `LocalFile`/`LocalDir` assets on disk and never invoke cloud sync
   themselves. Every workflow unconditionally pulls all registered
   `CloudFolder`s at start and pushes all at completion — including
   `dev_mode=True` (against `dev_remote_id` / `<local_dir>-dev`).
4. **Single-Transaction, Coalesced Publishing:** changes to a database during
   a workflow are held in a `defer_publish=True` write session and published
   once at the end, only after every step succeeds and every touched database
   is consumable. Media shards publish before the database that indexes them.
   For local-disk coherency, the workflow write session snapshots the database
   after entry sync to a sibling `<db_path>.wf-bak` before Step 1 and restores
   it on an uncaught step exception (unlinking `.wf-bak` after Phase 5
   success), giving all-or-nothing local atomicity as well as no premature
   GitHub Release publish.
5. **Live Mirroring vs. Frozen Immutability:** live sources mirror upstream
   deletions within their `(table_id, version_id, branch_id)` slice (guarded by
   an empty-source circuit breaker); frozen sources load chronologically,
   skip in 0 ms once frozen, and never mutate.
6. **Asset-Decoupled `Step`s & `Workflow`-Only Execution:** `Step` has no
   `.run()` method, no `if dev_mode:` branches, and no shared in-memory
   databag. Only a registered `Workflow` executes via
   `pipe.run_workflow(name, ...)`.
7. **Self-Describing Topology:** every asset, `Step`, `Workflow`, and
   `Pipeline` implements `.describe()` emitting deterministic Markdown and
   Mermaid `flowchart LR` diagrams.

## 4. Asset Hierarchy & Runtime Handle Injection

### 4.1 Physical `Database`, Logical `TableSet`, Atomic `Table`

```text
Pipeline (SiteConfig: org_name, client_repo, eco_pipeline_repo, logo_path, rules)
 ├── ConfigStore ("config/pipeline_config[.dev].sqlite" — per-machine step config)
 ├── StepCache   ("cache/step_cache[.dev].sqlite" — per-machine digest cache)
 ├── CloudFolder ("drive" -> <data_root>/drive <-> prod remote | drive-dev <-> dev remote)
 │    ├── LocalDir  ("inputs" -> drive.subdir("inputs"))
 │    ├── LocalFile ("reference.json" -> drive.file("inputs/reference.json"))
 │    └── LocalDir  ("output" -> drive.subdir("output"))
 │
 ├── Database ("records" -> db/primary.sqlite, publish_to_github=True)
 │    ├── System tables: versions, bindings, batches, batch_tables, raw,
 │    │                  raw_quarantine, media_index
 │    ├── TableSet ("field_data")
 │    │    ├── Table ("samples")
 │    │    └── Table ("measurements")
 │    └── TableSet ("reference")
 │         └── Table ("ref_species")
 │
 └── Database ("analysis_mart" -> db/analysis.sqlite, publish_to_github=False)
      ├── System tables: batches, batch_tables
      └── TableSet ("analysis")
           ├── Table ("site_summaries")
           └── Table ("observations_clean")
```

`Table` schemas are `FieldSpec` lists (`str`, `int`, `float`, `bool`, `date`,
`datetime`, `json`, `media_ref`, nullable, logical `fk`, `on_orphan`).
`TableSet` supports `register_table(...)` and
`register_view(name, sql)` for read-only SQL views consumed like tables.
`pipe.tableset(name)` resolves a `TableSet` registered inside any `Database`
by name (as well as legacy top-level `pipe.register_tableset(...)`
registrations), so consumers can transition incrementally without breaking
existing lookup helpers.
Purely local assets outside any synced `CloudFolder` — or static repository
directories — are declared with
`pipe.local_file(rel_path, *, repo_static: Path | str | None = None)` /
`pipe.local_dir(rel_path, *, repo_static: Path | str | None = None)` and use
the same `LocalFile`/`LocalDir` types. When `repo_static` is provided, the
asset resolves read-only to `Path(repo_static)` in **both** `dev_mode=False`
and `dev_mode=True` (never rewritten to a `<name>-dev` data-root path), so
Git-tracked static repository assets (e.g. report branding images) are shared
across prod and dev modes.

### 4.2 Local Sandbox Parity

`SQLiteReleaseAdapter` already routes `dev_mode=True` operations to
`db/.dev_sandbox/<db_id>.dev.sqlite`, seeded copy-on-write from the local
production database if present.

**Requirement:** upgrade `LocalReleaseAdapter` to accept
`dev_mode: bool = False` and provide identical `.dev_sandbox/<db_id>.dev.sqlite`
copy-on-write routing, `resync()`, and `purge()` semantics. A `--dev` workflow
must never mutate production local databases.

### 4.3 `AssetSpec` Protocol & Injected Handle Matrix

Every object passed in `Step(inputs={...}, outputs={...})` satisfies
`AssetSpec`:

```python
class AssetSpec(Protocol):
    @property
    def asset_id(self) -> str:
        """Globally unique deterministic ID (e.g. 'db:records/table:samples')."""
        ...

    @property
    def kind(self) -> str:
        """'table' | 'tableset' | 'raw_slice' | 'local_file' | 'local_dir'
        | 'media' | 'api' | 'gsheet'."""
        ...

    @property
    def label(self) -> str:
        """Concise human-readable title for Markdown tables and Mermaid nodes."""
        ...

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        """Cold-reader Markdown summary of location, lifecycle, and schema."""
        ...
```

When `WorkflowRunner` executes a step it resolves each asset for the active
`dev_mode`, plus any requested framework service handles:

| Declared Parameter Source | Role | Injected Handle | Capabilities Exposed to `step.fn` |
| --- | --- | --- | --- |
| `Table` (`AssetSpec`) | input | `ReadTable` | `.conn` (read-only `?mode=ro` connection), `.db_path`, `.table_name`, `.spec`, `.fetch_dicts(where=..., params=...)` |
| `Table` (`AssetSpec`) | output | `WriteTable` | `.conn` (transactional), `.table_name`, `.spec`, `.replace_rows(rows)`, `.upsert_rows(rows)`; validates `FieldSpec` and records a `batches(kind='transform')` receipt on step completion |
| `TableSet` (`AssetSpec`) | input / output | `Mapping[str, ReadTable]` / `Mapping[str, WriteTable]` | Read-only mapping `table_name -> handle` for every table/view in that `TableSet` |
| `RawSlice` (`AssetSpec`) | input / output | `RawSliceHandle` | Used by built-in `extract_*` / `load_*` engine step factories to stage into `RawStore` or project `raw` → standard tables |
| `LocalFile` (`AssetSpec`) | input / output | `Path` | Resolved local file path (rooted in `drive/` in prod or `drive-dev/` in dev); parent directory auto-created for outputs. With `repo_static=...`, resolves read-only to `Path(repo_static)` in **both** prod and dev modes |
| `LocalDir` (`AssetSpec`) | input / output | `Path` | Resolved local directory path synced at workflow boundaries via root-level `CloudFolder` pull/push. With `repo_static=...`, resolves read-only to `Path(repo_static)` in **both** prod and dev modes |
| `MediaArchive` (`AssetSpec`) | input | `MediaReader` | `.serve(ref) -> MediaResult`, `.blob_hash(ref) -> str | None`; zero write/backfill methods |
| `MediaArchive` (`AssetSpec`) | output | `MediaWriter` | `.backfill(...)`, `.retry()` for media archive steps with single-publish-per-shard semantics |
| `EpicollectProject` / `GoogleSheetsWorkbook` | input | Source client | Configured pull client bound to `pipe.log` and `pipe.clock` for `get_live_*` steps |
| `GoogleSheetTab` (`AssetSpec`) | output | `SheetTabSink` | `.write_rows(headers, rows)` non-destructive in-place overwrite with trailing-row trim; dev preview CSV when `dev_mode=True` |
| `config` (reserved kwarg) | framework service | `StepConfig` | Immutable, type-coerced resolved config (`config["key"]`, `config.require("key")`) — see blueprint `003` |
| `site` (reserved optional kwarg) | framework service | `SiteConfig` | Frozen sitewide identity/rules (`site.org_name`, `site.logo_path`, `site.rules[...]`) — see blueprint `003` |
| `cache` (reserved optional kwarg) | framework service | `StepCache` | Per-machine SQLite digest cache scoped to `step.name` and auto-salted by `site.digest()` + `config.digest()` — see blueprint `003` |

## 5. Left-Hand Engine Evolution

### 5.1 Live "Mirror" Principle in `RawStore`

#### Behaviour Matrix

- **Frozen Sources (`frozen=True`):** loaded in registration order. Once
  `versions.frozen == 1`, `RawStore._load_source()` emits
  `HASH_IDENTICAL_SKIP (reason="already_frozen")` and returns immediately
  without opening the archive or touching the network. SQLite triggers
  (`trg_raw_no_insert_frozen`, `trg_raw_no_update_frozen`,
  `trg_raw_no_delete_frozen`) forbid mutation/deletion.
- **Live Sources (`frozen=False`, `merge_policy != "append_only"`):**
  `RawStore` mirrors the upstream export for that exact
  `(table_id, version_id, branch_id)` triple only:
  1. **Clear Prior Ingest-Stage Quarantine Rows:** delete prior
     `raw_quarantine` rows (`error_code != 'TRANSFORM_VALIDATION_FAILED'`)
     for the slice before streaming so resolved or deleted null-PK defects
     clear automatically; genuinely bad rows in the new stream re-quarantine.
  2. Decode the incoming stream, counting total yielded records (`ordinal`)
     and collecting valid `seen_pks: set[str]`.
  3. **Empty-Source Circuit Breaker:** if `ordinal == 0` and existing row
     count in `raw` for the slice is `> 0` and `allow_empty=False` (default),
     abort with `EmptyLiveSourceError` (`RUN_FAILED`). Use `ordinal == 0`
     rather than `len(seen_pks) == 0` so a source whose rows all quarantine
     for null PKs does not falsely trigger.
  4. Apply standard hash-gated inserts/updates for `seen_pks` (respecting
     `first_version_wins` ballast against earlier frozen versions).
  5. **Prune Upstream Deletions from `raw`:**
     ```sql
     DELETE FROM raw
     WHERE table_id = ? AND version_id = ? AND branch_id = ?
       AND source_pk NOT IN (...seen_pks...);
     ```
     When `seen_pks` exceeds SQLite's bind-parameter limit, stage it into a
     `TEMP` table `_seen_pks(spk TEXT PRIMARY KEY)` inside the transaction and
     `DELETE ... WHERE source_pk NOT IN (SELECT spk FROM _seen_pks)`.
  6. **Prune Stale Transform Quarantine Rows:** during
     `orchestrator.run_table_transform`, delete
     `raw_quarantine` `TRANSFORM_VALIDATION_FAILED` rows for the slice whose
     `source_pk` is no longer in `raw` or passed validation on this run.
  7. **Audit Receipt:** if `N_deleted > 0`, treat the run as mutating, include
     `"deleted": n_deleted` and `"deleted_pks": [...]` in
     `batches.detail_json`, add `deleted: int = 0` to `BatchReport`, and emit
     `RAW_MIRROR_PRUNED (INFO)`.

### 5.2 Audited Frozen Corrections (`CorrectionSet`)

To fix rare errors inside frozen historical archives without editing the
archive or mutating `raw`:

```python
from dataclasses import dataclass
from typing import Any

@dataclass(frozen=True)
class PatchRecord:
    source_pk: str
    patches: dict[str, Any]  # Raw source header -> corrected value
    reason: str              # Mandatory human audit explanation

@dataclass(frozen=True)
class DropRecord:
    source_pk: str
    reason: str              # Mandatory human audit explanation

class CorrectionSet:
    def __init__(self, items: Sequence[PatchRecord | DropRecord] = ()) -> None: ...
```

- **Registration:** `table.register_data_source(..., frozen=True,
  corrections=SET)`. Registering a non-empty `CorrectionSet` on a
  `frozen=False` source raises `ValueError` ("live sources must be corrected
  upstream at source, not via frozen code patches").
- **Validation & Execution (`orchestrator.run_table_transform`):**
  1. After querying `SELECT source_pk, payload FROM raw WHERE ...`, verify
     every `source_pk` declared in the `CorrectionSet` exists in that staged
     slice; any missing `source_pk` raises `CorrectionTargetMissingError`.
  2. Apply `DropRecord` (omit from `map_fn` inputs) and `PatchRecord` (overlay
     `patches` onto a copy of the deserialized dict — rejecting unknown raw
     keys unless `allow_new_keys=True`).
  3. Emit `RECORD_CORRECTION_APPLIED (INFO)` with `{"table": ..., "version":
     ..., "source_pk": ..., "action": "patch"|"drop", "reason": ...}` and
     include the correction count in the transform batch receipt.
  4. Output comparison against existing standard rows ensures a new/changed
     correction triggers a standard-table update and transform receipt on the
     next run even with zero new ingest batches.

### 5.3 First-Class `GoogleOAuth` & Stdlib Google Sheets Adapter

```python
google_auth = pipe.register_google_auth(
    "google-default",
    client_id=os.environ.get("GOOGLE_DRIVE_CLIENT_ID", ""),
    client_secret=os.environ.get("GOOGLE_DRIVE_CLIENT_SECRET", ""),
    oauth_token_b64=os.environ.get("GOOGLE_DRIVE_OAUTH_TOKEN_B64", ""),
)
```

- **`GoogleOAuth` (`src/eco_pipeline/google_auth.py`, stdlib-only):**
  - Parses base64 or raw-JSON authorized-user tokens, overrides
    `client_id`/`client_secret` from explicit args when provided, and
    exchanges `refresh_token` at `https://oauth2.googleapis.com/token` via
    `urllib.request`, caching the bearer token in memory until expiry.
  - Registers `client_secret`, `oauth_token_b64`, `refresh_token`, and minted
    `access_token` values with `pipe.log` redaction.
  - Exposes `.rclone_credentials() -> dict[str, str]` so
    `GoogleDrive(auth=google_auth)` works without duplicated credential dicts.
- **Inbound Reference Extraction (`GoogleSheetsWorkbook` + `BundledJSON`):**
  - `GoogleSheetsWorkbook(auth=..., spreadsheet_id=..., tabs=[...])` calls
    `GET /v4/spreadsheets/{id}/values:batchGet?ranges=...&valueRenderOption=FORMATTED_VALUE`
    in one HTTP round-trip and writes a deterministic UTF-8 `ref_data.json`:
    ```json
    {
      "spreadsheet_id": "<id>",
      "fetched_at": "2026-12-23T10:00:00+00:00",
      "tabs": {
        "Reference Species": [["row0..."], ["row1..."]],
        "Site Registry": [["Site name", "Region", "Location"], ["..."]]
      }
    }
    ```
  - `BundledJSON(file=ref_json, tab="Site Registry", header_row=0)` subclasses
    `FileSource` and yields `dict[str, str]` rows per tab into `RawStore`,
    preserving trailing spaces, multiline cells, and offline replayability.
    Because Sheets `values:batchGet` truncates trailing empty cells and returns
    blank spacer rows, `BundledJSON` right-pads short rows with `""`, skips
    rows whose cells are all empty/whitespace (so `RawStore` never aborts on a
    null `source_pk`), and ignores trailing empty `""` header cells.
- **Outbound Sheet Publishing (`GoogleSheetTab`):**
  - Uses Sheets v4 `values:update` from `A1` with configurable
    `value_input_option: Literal["USER_ENTERED", "RAW"] = "USER_ENTERED"`
    (`USER_ENTERED` default preserves date parsing for pivot grouping),
    followed by `spreadsheets:batchUpdate` `updateSheetProperties`.
  - Resolves `tab_name -> sheetId: int` via
    `GET /v4/spreadsheets/{id}?fields=sheets.properties(sheetId,title,gridProperties)`
    (cached per instance; descriptive loud error when the tab is missing).
  - Resizes **both** grid dimensions atomically:
    `rowCount = max(2, len(rows) + 1)` (frozen-header floor) and
    `columnCount = max(1, len(headers))` with
    `fields: "gridProperties.rowCount,gridProperties.columnCount"`; when
    `rows` is empty, blanks `A2:<last_col>2` first so stale columns/rows are
    cleared (e.g. shrinking a 39-column sheet to an 18-column view), never
    clearing the live tab before a successful write.
  - In `dev_mode=True`, writes `dev_spreadsheet_id` when configured; otherwise
    logs `SHEET_PUBLISH_SKIPPED_DEV (INFO)` and writes a local preview CSV
    under `<drive-dev>/output/_sheets_preview/<tab>.csv` (synced to the dev
    Drive folder), leaving production sheets untouched.

### 5.4 Single-Writer Process Lock (`PipelineLock`)

- `PipelineLock` acquires a non-blocking exclusive `fcntl.flock(fd, LOCK_EX |
  LOCK_NB)` on `<data_root>/.pipeline.lock`, writing
  `{"pid", "workflow", "started_at"}` into it.
- If already held, raise `PipelineLockedError` immediately before touching
  disk or network. Release in `finally` (Phase 6 of the runner).

## 6. `Step` & `Workflow` Execution Engine

### 6.1 `Step` Specification

```python
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from eco_pipeline.config import ConfigSpec

StepMetrics = Mapping[str, int | float | str | bool]
StepCallable = Callable[..., StepMetrics | None]

RESERVED_SERVICE_KWARGS = frozenset({"config", "site", "cache"})

@dataclass(frozen=True)
class Step:
    name: str
    inputs: Mapping[str, AssetSpec]
    outputs: Mapping[str, AssetSpec]
    fn: StepCallable
    config: ConfigSpec = field(default_factory=dict)
    description: str = ""
```

#### Registration-Time Validation (`Step.__post_init__`)

1. `name` matches `^[a-z0-9][a-z0-9_-]*$`.
2. `inputs.keys()`, `outputs.keys()`, and `RESERVED_SERVICE_KWARGS` are
   pairwise disjoint.
3. For every `(k, cfg_field)` in `config.items()`, `k == cfg_field.name` and
   `cfg_field` passes `ConfigField` validation (see blueprint `003`).
4. `inspect.signature(fn)` is checked at construction: unless `fn` accepts
   `**kwargs`, its asset parameter names (excluding optional
   `"config"`/`"site"`/`"cache"`) must equal `set(inputs) | set(outputs)`, and
   if `config` is non-empty, `fn` must accept `"config"`. Wiring typos fail at
   import time.
5. `Step` deliberately exposes **no `.run()` method**.

#### Runtime Return & Error Semantics

- **Success:** `fn` returns `None` or a flat `StepMetrics` dict
  (e.g. `{"records": 42, "skipped": 85}`). `WorkflowRunner` logs it in the
  step's `span_end` `RunLog` event and discards it — no state passes to
  subsequent steps.
- **Failure:** any raised exception rolls back the step's open `WriteTable`
  transaction, logs `span_error` (secret-redacted traceback) + `RUN_FAILED`,
  and halts the workflow immediately.

### 6.2 Built-In Step Constructors (`eco_pipeline.steps`)

- `steps.fetch_live_source(name, *, api, target, default_refresh=False)` —
  returns a `Step` wrapping a source client (e.g. `get_live_epicollect`,
  `get_live_sheets_ref_data`). Declares
  `config={"refresh": ConfigField("refresh", "bool", default=default_refresh,
  description="Force a fresh live pull even if today's file exists")}`.
- `steps.stage_raw(name, *, tables, frozen_only=None)` — purely network-free
  step reading the staged archive/JSON files already on disk without calling
  `ensure_fresh()`.
- `steps.load_standard_tables(name, *, database, tables=None)` — projects
  `raw` into standard tables via the orchestrator.
- `steps.archive_media(name, *, database, media_archive,
  default_max_age_days=None, export_new_dir=None)` — media backfill/retry
  step. Declares
  `config={"max_media_age_days": ConfigField("max_media_age_days", "int", default=default_max_age_days, ...)}`
  and, at execution time, injects the resolved `StepConfig` value into
  `MediaService.backfill(..., max_age_days=<resolved value>)`. The engine
  forwards the effective `max_age_days` to the media source adapter
  (`MediaSourceAdapter.download(name, dest, captured_at=..., max_age_days=...)`;
  legacy adapters without the keyword keep their construction-time gate) so a
  runtime `--set max_media_age_days=...` override reaches the live adapter
  even when wrapped by a local-seed adapter. Wrappers must delegate
  `max_age_days` to their wrapped live adapter and remain exempt from
  age-skipping for local seed hits (return the seeded file before applying the
  age gate). Adapters must always fetch when `captured_at` is missing or
  unparseable. (`export_new_dir` is detailed in blueprint `005`.)

### 6.3 `Workflow` & Static Sub-Workflow Flattening

```python
@dataclass(frozen=True)
class Workflow:
    name: str
    steps: tuple[Step, ...]
    description: str = ""

    def __init__(self, name: str, steps: Sequence[Step | Workflow], *,
                 description: str = "") -> None: ...

    def config_schema(self) -> dict[str, tuple[ConfigField, tuple[str, ...]]]:
        """Aggregate unique ConfigFields across flattened steps -> (field, owning_steps)."""
        ...
```

- `steps` accepts `Step` and existing `Workflow` instances; `__init__`
  flattens nested workflows into a linear `tuple[Step, ...]` at declaration
  time (structural acyclicity is guaranteed by immutability).
- `Workflow` has no separate `params` declaration — its configurable surface
  is derived from its steps' `ConfigField`s (`workflow.config_schema()`).
- Every workflow unconditionally pulls all registered `CloudFolder`s at start
  and pushes all at completion alongside database publishing.

### 6.4 `WorkflowRunner` Six-Phase Lifecycle

Invoked as
`pipe.run_workflow("workflow-name", *, overrides=None, no_cache=False,
ephemeral_outputs=False, strict_quarantine=False)`:

1. **Phase 0/1 — Config Resolution & Process Lock:**
   resolve each step's `StepConfig` (code defaults → `ConfigStore` →
   `overrides`, rejecting unknown keys and missing `required=True` values);
   acquire `PipelineLock` on `<data_root>/.pipeline.lock`
   (`PipelineLockedError` if held).
2. **Phase 2 — Git Cleanliness & Entry Sync:**
   when `dev_mode=False` and any touched `Database`/`MediaArchive` has
   `publish_to_github=True`, verify the repo is clean (`DirtyGitRepoError`);
   pull every registered `CloudFolder` (`folder.pull()`, routing to dev remote
   in dev mode); sync touched GitHub-published databases once (TTL/ETag
   coalesced; skipped in dev mode which uses `.dev_sandbox` copy-on-write).
3. **Phase 3 — Fail-Fast Pre-Flight Prerequisite Check:**
   compute
   `ExternalInputs = ⋃_i (Inputs(Step_i) \\ ⋃_{j<i} Outputs(Step_j))`
   after the entry pull; verify every external asset exists on disk and every
   external table is consumable; collect all missing prerequisites and raise
   `MissingPrerequisiteError` before Step 1.
4. **Phase 4 — Sequential Step Execution Loop:**
   emit `WORKFLOW_STARTED (INFO)`; open a deferred write session per touched
   database (snapshotting local `<db_path>.wf-bak` after entry sync and
   restoring it on uncaught failure); for each step open `log.span(step.name, ...)`,
   resolve handles (`config`, `site`, `cache`), call
   `metrics = step.fn(**handles)`, enforce optional `strict_quarantine=True`
   (`QuarantineNotEmptyError`; default logs `QUARANTINE_ROW (WARN)` and lets
   valid rows proceed), validate/commit `WriteTable` outputs with automatic
   `batches(kind='transform', ok=1)` receipts, emit `span_end` with metrics
   and discard them.
5. **Phase 5 — Guarded Publish, Unconditional Cloud Push & Scoped Output Pruning:**
   only after all steps succeed: verify each touched database
   `is_consumable()`; in `dev_mode=False`, publish touched media shards first
   then touched databases once; remove `<db_path>.wf-bak` snapshots; push every registered `CloudFolder` with full
   folder contents (`folder.push(include_deferred=True)` — prod remote in
   prod, dev remote in dev; workflow completion owns publishing, so no
   `deferred_subdirs` exclusion remains at Phase 5 and the legacy
   `deferred_subdirs` knob may be retired or ignored at workflow completion).
   After pushing, perform **scoped remote output pruning** for each report
   step's owned output directory: a step retains a keep-set (convention:
   `<out_dir>/.keep_manifest.json` containing
   `{"version": 1, "paths": ["relative/path", ...]}` relative to that
   directory) listing every active output path for the scope this run owns,
   and the runner calls `pipe.prune_remote_dir(folder, <folder-relative
   subdir>, keep_paths)` strictly within that subdir. Running a single-year
   report or a standalone report therefore prunes only its own directory and
   never touches unbuilt years or sibling report directories under `output/`.
   Emit `WORKFLOW_COMPLETED (INFO)`.
6. **Phase 6 — `finally` Failure Log Flush & Lock Release:**
   close `RunLog`; if aborted before Phase 5 and `logs_dir` is inside a
   registered `CloudFolder`, best-effort push `logs_dir` only so `RUN_FAILED`
   JSONL reaches the cloud/dev remote; release `.pipeline.lock`.

### 6.5 Unified CLI (`python3 -m eco_pipeline.cli`)

Global options: `--app <pkg.mod:factory>`, `--data-root`, `--dev`/`--prod`.
Commands:
- `run <workflow> [--set [step.]key=value ...] [--no-cache]
  [--ephemeral-outputs] [--strict-quarantine] [--summary-out PATH]` — execute
  a workflow with one-shot overrides that do not mutate `ConfigStore`;
- `config show [--workflow <name>]` — table of step, key (`*` required), type,
  code default, saved local value, effective value;
- `config set [step.]key=value ...` — validate and persist to `ConfigStore`;
- `config reset ([step.]key ... | --all)` — clear persisted overrides;
- `describe [workflow] [--dev|--prod]` — print Markdown + Mermaid topology.

## 7. Client Step & Utility Design Guide

### 7.1 Imports Between Engine and Consumer

Consumer modules may import `pandas` or consumer helpers at module top level:
`eco_pipeline` only stores a `Callable` pointer to `step.fn` and never imports
consumer packages (preserving the stdlib-only engine boundary). Reserve
function-local imports for optional heavy libraries (e.g. chart renderers) so
`cli describe`, `cli config show`, and fast ingest workflows stay sub-second.

### 7.2 Two-Layer Client Pattern

```text
consumer_package/
 ├── pipeline.py      # Declarative SiteConfig, assets, Steps (with ConfigSpec), Workflows
 ├── steps/           # Thin Step adapters (10–30 lines): read handles -> call helpers -> write handles
 ├── queries.py       # Shared read-only SQLite query helpers (dataclasses / DataFrames)
 ├── domain/          # Pure validation/enrichment/transform modules
 └── reports/         # Pure programmatic report builders (write atomically)
```

```python
from __future__ import annotations

from pathlib import Path
from collections.abc import Mapping

from eco_pipeline import MediaReader, ReadTable, SiteConfig, StepCache, StepConfig


def produce_summary_report(
    analysis: Mapping[str, ReadTable],
    media: MediaReader,
    report_path: Path,
    config: StepConfig,
    site: SiteConfig,
    cache: StepCache,
) -> dict[str, int]:
    """Zero os.environ reads, zero dev_mode branches, pure handle/config use."""
    period: str | None = config["period"]
    draft: bool = config.require("draft_banner")
    data = load_report_data(analysis, period=period)
    digest = cache.digest("summary-v2", data.to_canonical_dict())
    if cache.is_fresh("summary", digest, required_path=report_path):
        return {"rows": data.total_rows, "skipped_cached": 1}
    embedded = write_report(
        data,
        output_path=report_path,
        org_name=site.org_name,
        logo_path=site.logo_path,
        draft_banner=draft,
        photo_loader=media.serve,
    )
    cache.record("summary", digest)
    return {"rows": data.total_rows, "photos_embedded": embedded, "skipped_cached": 0}
```

### 7.3 Six Golden Rules for Client Steps

1. **Never read `os.environ` or hardcode paths inside a step.** Use
   `site: SiteConfig` for shared identity/hard rules, `config: StepConfig`
   for operator options (failing loudly via `config.require(...)`), and
   injected handles for all I/O.
2. **Every step must be idempotent.** Re-running on unchanged inputs/config
   produces identical rows and output files.
3. **Write local outputs atomically.** Write to a sibling `.tmp` file and
   `os.replace(tmp, target)`.
4. **Own output directory cleanliness.** Remove stale local files inside an
   owned `LocalDir` before returning; the runner pushes registered cloud
   folders in Phase 5.
5. **Keep pure domain logic testable without `Pipeline`.** Unit-test
   transforms/report builders directly with `:memory:` SQLite and dataclasses.
6. **Surface data-hygiene findings as structured rows.** Persist actionable
   follow-ups into a table/sink (and structured warnings to `pipe.log`)
   rather than ephemeral `print()` output.

## 8. Self-Describing Topology (`.describe()`)

- **`AssetSpec.describe_markdown(dev_mode=False) -> str`:** asset ID, kind,
  resolved local path (plus parent `CloudFolder` remote mapping), freeze/
  publish policy, and for `Table`/`TableSet` a Markdown schema table of
  columns, types, nullability, primary keys, and logical FKs.
- **`Step.describe_markdown() -> str`:** name, description, input/output asset
  IDs, and a Markdown table of its `ConfigSpec` (`Key` with `*` on
  `required=True`, `Type`, `Default`, `Choices`, `Description`).
- **`Workflow.describe(dev_mode=False) -> str`:**
  1. title, description, synced `CloudFolder` roots,
  2. external prerequisites (`ExternalInputs`),
  3. aggregated workflow configuration table (code default vs. persisted
     `ConfigStore` value, `*` for mandatory fields),
  4. auto-generated Mermaid `flowchart LR` grouping tables by
     `Database`/`TableSet` and files by `CloudFolder`, with numbered edges
     (`-->|1. step_name|`),
  5. ordered step table with inputs, outputs, config keys, descriptions.
- **`Pipeline.describe(dev_mode=False) -> str`:**
  1. `SiteConfig` identity header and rules table,
  2. inventory of all registered folders, databases, tablesets, tables,
     files/directories, media archives, and Google auth handles,
  3. pipeline-wide master Mermaid diagram and per-workflow summaries.

## 9. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `src/eco_pipeline/lock.py` | **New** | `PipelineLock` (`fcntl.flock` on `<data_root>/.pipeline.lock`) + `PipelineLockedError`. |
| `src/eco_pipeline/local_adapter.py` | **Modify** | `dev_mode` `.dev_sandbox/<db_id>.dev.sqlite` copy-on-write routing, `resync()`, `purge()`. |
| `src/eco_pipeline/rawstore.py` | **Modify** | Live mirror pruning (`DELETE` unseen `source_pk`s on live non-`append_only` slices), `ordinal == 0` `EmptyLiveSourceError` circuit breaker, pre-stream ingest quarantine clear, `BatchReport.deleted`. |
| `src/eco_pipeline/corrections.py` & `orchestrator.py` | **New / Modify** | `PatchRecord`, `DropRecord`, `CorrectionSet`, `CorrectionTargetMissingError`; apply between raw fetch and `map_fn`; clean resolved transform quarantine rows. |
| `src/eco_pipeline/google_auth.py` & `gsheets.py` | **New** | Stdlib `GoogleOAuth` refresh + secret redaction; `GoogleSheetsWorkbook`, `BundledJSON`, `GoogleSheetTab`. |
| `src/eco_pipeline/config.py` & `cache.py` | **New** | `SiteConfig`, `ConfigField`, `StepConfig`, `ConfigStore`, `StepCache` (blueprint `003`). |
| `src/eco_pipeline/database.py`, `tables.py` & `folders.py` | **New / Modify** | `Database` ⊃ `TableSet` ⊃ `Table` (retaining `register_tableset` compatibility), `LocalFile`/`LocalDir`, auto-default `github_repo` from `SiteConfig`. |
| `src/eco_pipeline/media.py` | **Modify** | Propagate runtime `max_age_days` through `MediaService.backfill(..., max_age_days=...)` / adapter calls; preserve local-seed age-gate exemption contract. |
| `src/eco_pipeline/steps.py`, `workflow.py`, `cli.py` & `describe.py` | **New** | `Step`, `Workflow`, six-phase `WorkflowRunner` (including `include_deferred=True` push and scoped keep-set remote pruning), network-free `stage_raw`, CLI, Markdown/Mermaid `.describe()`. |
| `src/eco_pipeline/codes.py`, `tests/test_log_registry.py`, `doc/elt/*.md`, `scripts/ai-tools/sync_skills.py` | **Modify** | Register Wave 2 log codes (`RAW_MIRROR_PRUNED`, `RECORD_CORRECTION_APPLIED`, `GSHEETS_WORKBOOK_FETCHED`, `GSHEETS_TAB_PUBLISHED`, `SHEET_PUBLISH_SKIPPED_DEV`, `WORKFLOW_STARTED`, `WORKFLOW_COMPLETED`, `CONFIG_UPDATED`), recursive `src.rglob("*.py")` AST scan, reconcile public `doc/elt/*.md` and generic skills, port read-only fresh-checkout `sync_skills.py --check` + CI `make sync-check`. |

### Testing & gates

- Unit tests for every new primitive with in-process HTTP doubles for
  Google/Epicollect (no network), SQLite `:memory:`/tmp databases, and
  fake release adapters.
- Gates: `make lint` (zero errors/warnings), `make mypy` (strict), `make test`
  (zero skips), `make coverage-gate` (≥ 80%), `make sync-check`.
- No live E2E required for unit-verifiable logic; existing `make e2e` remains
  the opt-in regression proof.

## 10. Consequences & Roadmap Implications

- **Easier:** consumers express pipelines declaratively, reuse engine step
  factories, get uniform pre-flight validation/publish/lock semantics, and
  inspect/describe their topology without bespoke tooling.
- **Harder / migration notes:** consumers migrate from flat `TableSet` +
  procedural scripts to `Database`/`TableSet`/`Table` + `Step`/`Workflow`;
  public `doc/elt/*.md` and generic skills must be updated in lockstep with
  engine contracts.
- **Unblocks:** blueprint `003` configuration/`StepCache` (consumed by runner
  and handles), blueprint `004` dashboard (introspects registered topology
  and runs workflows via CLI subprocess), blueprint `005` ephemeral runner
  (extends folders/media/cache primitives), and engine release `v0.3.0`.
