# Architectural Blueprint: Engine Portability, Public Extension Seams, DAG Lineage & Schema Evolution Hardening

**Status:** IMPLEMENTED
**Implemented in:** `v0.4.0`

**Amends (affected decisions in implemented blueprints):**
- `002-2026-12-composable_steps_workflows_live_frozen_engine.md` — the `fcntl`-only lock decision,
  private duck-typed asset dispatch, built-in step input/output declarations, full-table change
  comparison, and fail-only schema drift.
- `003-2026-12-first_class_configuration_and_step_cache.md` — where configuration/cache paths
  intersect pipeline identity and where schema evolution policy is observed by `WriteTable`.
- `004-2026-12-built_in_web_dashboard_client_tabs.md` — only where it overlaps the superseded
  single-pipeline assumptions (see blueprint `006`).

All other decisions in those blueprints remain binding. This document is a revision, not a
restatement of the engine.

**Target Repository:** `uncountableuk/eco_pipeline` (public, stdlib-first generic ecological ELT
engine — target `v0.4.0`)

**Audience:** Cold-reader engineers and AI coding agents hardening the public engine for broad
adoption (Python 3.12+ desktops, non-Drive cloud backends, large ecological datasets, and
third-party connectors) without modifying engine internals.

---

## 1. Context

The Gen-2 engine is deliberately small and typed, but several decisions assume the original
development environment or block external adopters:

1. **OS lockout:** `eco_pipeline.lock` imports `fcntl` at module import time; importing the
   package fails on native Windows even though `pyproject.toml` advertises an OS-independent
   package.
2. **Python floor too high:** `requires-python = ">=3.14"` and unparenthesized multi-exception
   syntax (`except TypeError, ValueError:`) make the engine fail to byte-compile on Python
   3.12/3.13, which most scientific Python environments still run.
3. **Closed dispatch:** `WorkflowRunner` and `steps.py` inspect private attributes (`_tables`,
   `_tableset`) and hardcoded adapter method names (`get_live_*`), so third-party asset/live-source
   connectors cannot extend the engine without forking it.
4. **Provider-specific sync hardcoded:** `RcloneSyncRunner` embeds Google Drive flags and
   `--drive-root-folder-id` address rules despite `CloudProvider` being a generic abstraction.
5. **Disconnected topology:** built-in `stage_raw` / `load_standard_tables` declare empty inputs
   and incomplete outputs, so `.describe()` Mermaid graphs dead-end, prerequisite checks miss
   source files, and downstream tables lack a producing step. Consumers write bespoke bridge
   steps with private attribute access to compensate.
6. **Scaling & schema-evolution friction:** table-change validation serializes the whole table
   with `json.dumps` in memory; `map_fn` has no streaming/chunked path; `WriteTable` ignores
   `Table.evolve`/schema-drift options; spatial and logical-FK conventions are undocumented.

## 2. Options Considered

| Area | Options | Chosen |
| --- | --- | --- |
| Windows lock | Drop lock on Windows; use a naive PID file; platform backend with real OS locking | **Platform backend:** `fcntl.flock` on POSIX, `msvcrt.locking` on Windows, same non-blocking semantics and metadata contract. |
| Python floor | Require 3.14 + compile-time syntax; stay 3.12-compatible | **Python `>=3.12`: parenthesize exception tuples and run CI on 3.12/3.13/3.14.** Container runtime may stay 3.14. |
| Extension seams | Keep monkeypatching private attributes; require engine PRs for new connectors; public protocols/hooks | **Public `LiveFetchable` protocol + `AssetResolver` registration on `Pipeline`, with a deprecation shim for legacy `get_live_*` names.** |
| Rclone neutrality | Keep Drive flags in generic runner; duplicate runner per provider; provider supplies flags/address | **Provider supplies rclone flags/address; runner stays backend-neutral.** |
| Built-in step lineage | Leave empty declarations; force consumers to wrap; auto-derive/declare | **Auto-populate `stage_raw` inputs from bound `FileSource` assets; `load_standard_tables` accepts staged inputs, declares table outputs, emits initial once-only 0-row receipts.** |
| Table comparison / mapping | Keep full `json.dumps`; silently accept streaming change | **Streaming SHA-256 row digest with identical change semantics; optional iterator/chunked `map_fn` path.** |
| Schema drift | Always fail; always auto-recreate; explicit per-table policy | **`on_schema_drift=\"fail\"` default; additive `\"migrate\"`; `\"recreate\"` only for explicitly disposable non-published output tables; `WriteTable` honours it.** |

## 3. Decision

### 3.1 Cross-Platform `PipelineLock`

- On POSIX, keep non-blocking exclusive `fcntl.flock` on `<data_root>/.pipeline.lock`.
- On Windows (`sys.platform == "win32"`), use `msvcrt.locking` over the same lock-file contract
  and raise the same `PipelineLockedError` on contention without truncating holder metadata.
- `fcntl` must not be imported unconditionally at package import time; isolate platform-specific
  calls behind a private backend seam testable by injecting/faking the OS backend. Release is
  deterministic on context exit/release and falls back to OS cleanup on process death.
- Lock metadata (`pid`, `workflow`, `pipeline_id` when the pipeline has one, `started_at`) and
  file naming remain compatible with existing single-pipeline consumers; dashboard lock
  indicators use this metadata to report the owning pipeline/workflow (blueprint `006` §3.5).

### 3.2 Python `>=3.12` Compatibility

- Set `requires-python = ">=3.12"`, update classifiers and tooling configuration accordingly.
- Update every hardcoded Python-version assumption with it: `tests/test_public_readiness.py`
  (`requires-python` assertion and `"Python 3.14" in contributing` check),
  `mypy.ini` (`python_version = 3.12`), `README.md`, and `CONTRIBUTING.md`. The container image
  may remain on Python 3.14.
- Replace every unparenthesized multi-exception handler with standard `except (A, B):` syntax.
- Avoid any 3.14-only language/stdlib feature in `src/`; CI runs the full offline suite on Python
  3.12, 3.13 and 3.14. The project container image may remain on 3.14 while library consumers on
  3.12+ install cleanly.
- Keep the stdlib-only runtime guarantee and dependency-governance allowlists unchanged.

### 3.3 Public Live-Source Protocol (`LiveFetchable`)

- Add a public runtime-checkable protocol in `eco_pipeline.interfaces` (exported from
  `eco_pipeline`):

  ```python
  class LiveFetchable(Protocol):
      def fetch_live(self, dest: Path, *, refresh: bool = False) -> Path: ...
  ```

- `steps.fetch_live_source` prefers `fetch_live` when present; legacy probing of
  `get_live_sheets_ref_data` / `get_live_epicollect` / `get_live` remains supported for a
  documented deprecation window, implemented via a thin compatibility adapter rather than
  hardcoded dispatch spread through step logic.
- Protocol signature errors fail fast with clear messages; returned paths are validated like the
  existing step contract.

### 3.4 Public Asset Resolution (`AssetResolver`)

- Replace private attribute sniffing in `WorkflowRunner` (`_resolve_asset_handle`,
  `_asset_missing`, `_collect_touched_databases`) with a public resolver protocol/hooks registered
  on `Pipeline`, e.g.:

  ```python
  class AssetResolver(Protocol):
      def handles(self, asset: Any) -> bool: ...
      def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any: ...
      def missing_reason(self, asset: Any) -> str | None: ...
      def touched_databases(self, asset: Any) -> Sequence[Database]: ...
  ```

- The engine registers default resolvers for its built-in asset kinds (`LocalFile`, `LocalDir`,
  `Database`, `TableSet`, `Table`, `RawSlice`, `MediaArchive`, `SheetTabSink`, etc.).
- Consumer/third-party asset specs can either implement the public contract or register a custom
  resolver via a public `Pipeline` API; no engine source edits or private attribute conventions
  are required.
- `WorkflowRunner` consumes only the public resolver API; existing handle resolution, missing
  prerequisite diagnostics and touched-database bookkeeping remain behaviourally identical for
  built-ins.

### 3.5 Provider-Neutral `RcloneSyncRunner`

- Move provider-specific rclone behaviour (remote name, root-folder addressing,
  `--drive-root-folder-id`, `--drive-acknowledge-abuse=true`, `--drive-skip-gdocs`) out of the
  generic runner and onto the provider (`GoogleDrive`) or a provider-supplied sync contract:
  - runners ask the provider for its rclone arguments/address for `(remote_id, relative_subdir)`;
  - sync calls (copy/pull/push/delete/list) pass those through without embedding Drive options in
    the generic runner.
- `SyncRunner` keeps a backwards-compatible-call contract (provider-neutral parameters/flags) and
  the in-process `FakeSyncRunner` follows the same contract.
- Google Drive command lines and behaviour remain byte-for-byte equivalent to `v0.3.0`; a
  synthetic non-Drive provider test proves no `--drive-*` flags or Drive-only address rules leak
  into the generic runner.
- **Sequencing with blueprint `005`:** land this provider-neutral contract before (or together
  with) blueprint `005`'s `remote_subdir`; provider-owned `(remote_id, remote_subdir)` addressing
  replaces any Drive-specific `remote_subdir` logic inside `RcloneSyncRunner`.

### 3.6 Built-In Step DAG Lineage & 0-Row Receipts

- **`stage_raw`:** automatically populate `Step.inputs` from the `FileSource`-bound
  `LocalFile`/`LocalDir` assets referenced by its tables (deduplicated, deterministic ordering).
  Live fetch steps then connect to staging in `.describe()` graphs, and `external_inputs`
  prerequisite checks can detect missing source files before Step 1. Tables without bound local
  source assets simply contribute no extra input.
- **`load_standard_tables`:** accept the staged `RawSlice` inputs explicitly
  (`staged: Sequence[RawSlice] = ()` or equivalent step signature), declare the produced
  `Table`/`TableSet` outputs in `Step.outputs`, and emit an initial `transform` batch receipt for a
  newly created table that projects zero rows. Subsequent 0-row no-op runs skip writing a receipt
  (matching the existing no-op receipt rule); non-empty projections keep current receipt semantics.
- `Workflow.describe()` must show complete edges from live fetch → raw staging → standard-table
  load/transform → downstream steps. Consumers can delete bespoke bridge steps that reached into
  private source attributes to attach outputs/receipts.

### 3.7 Streaming Validation, Chunked `map_fn` & Schema Evolution

- **Streaming change detection:** replace full-table `json.dumps` comparison with a streaming
  row-by-row SHA-256 digest over the same canonical row representation/order, preserving
  identical change/no-change semantics while bounding memory per row. Tests prove digest
  equivalence against the previous algorithm on representative tables.
- **Streaming/chunked `map_fn`:** allow an optional iterator/chunked `map_fn` execution path per
  `(version, branch)` (the default callable contract remains unchanged) so table projections can
  be consumed in bounded batches while preserving validation, quarantine/orphan dispositions and
  transactional replace semantics.
- **Schema-evolution policy:**
  - `Table`/register API supports `on_schema_drift: Literal["fail", "migrate", "recreate"]` with
    default `"fail"`; existing `evolve=True` maps to additive `"migrate"`.
  - `WriteTable.conn` honours the table's policy when ensuring the standard table instead of
    always failing.
  - `"migrate"` applies column-additive migration only (as today for `evolve=True`).
  - `"recreate"` drops and recreates the table and is permitted only for explicitly disposable,
    non-published output tables; publishable databases keep fail-safe defaults and reject
    destructive recreate.
- **Documentation:**
  - document canonical spatial conventions: GeoJSON payloads stored in `FieldSpec` `json`
    columns, CRS/SRID convention declared in `SiteConfig.rules`, and expectations for downstream
    map/report code;
  - state clearly that `FieldSpec.fk` remains logical-only (no DDL `REFERENCES` enforcement on
    standard tables) and remains logical-only on `WriteTable` outputs, with delete/order
    responsibilities on the consumer step.

### 3.8 Symbolic `start_of_year` Date Token (Prevents Frozen Dynamic Defaults)

- `eco_pipeline.config` accepts the symbolic `date` token `start_of_year` alongside `today`,
  persisted literally in `ConfigStore` and resolved through the injected `clock`
  (`YYYY-01-01` of the clock's calendar year). `ConfigField` default validation accepts it, and
  `config show`/dashboard forms display the effective date while retaining the symbolic value.
- This prevents a dashboard **Save Defaults** action from freezing a concrete pre-populated date
  (e.g. `2027-01-01`) into SQLite so it would remain stale in 2028. Blueprint `004`'s config
  handler also persists only values differing from code defaults, covering any concrete dynamic
  default.

## 4. Consequences

### Easier

- `pip install` / `uv add` works on Windows, macOS and Linux with Python 3.12+.
- External connectors (new live-source APIs, asset types, non-Drive storage providers) extend the
  engine through public protocols rather than private attributes.
- Built-in workflows produce accurate topology diagrams and prerequisite checks without custom
  glue; downstream marts can add columns cleanly and large tables validate with bounded memory.

### Harder / migration notes

- `WriteTable`/schema-policy defaults stay `"fail"`; opt-in is explicit per table. Destructive
  recreate is intentionally narrow and guarded for disposable outputs only.
- Legacy `get_live_*` adapters keep working during the deprecation window; new connectors should
  implement `fetch_live`.
- Streaming digest semantics must match existing receipts; any intentional canonicalization change
  is a documented breaking change only in a future major/minor release.
- `RcloneSyncRunner` custom tests/consumers relying on internal `_address`/`_flags` methods should
  migrate to the provider-supplied contract.

## 5. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `src/eco_pipeline/lock.py` | **Modify** | Platform lock backend (`fcntl`/`msvcrt`), metadata compatibility including `pipeline_id`, backend tests. |
| `src/eco_pipeline/pyproject.toml`, `.github/workflows/ci.yml` | **Modify** | Python `>=3.12`, classifiers, 3.12/3.13/3.14 CI matrix. |
| `tests/test_public_readiness.py`, `mypy.ini`, `README.md`, `CONTRIBUTING.md` | **Modify** | Update hardcoded Python 3.14 assertions/config (`mypy python_version = 3.12`, readiness assertions, docs). |
| `src/eco_pipeline/config.py` + config tests | **Modify** | Add symbolic `start_of_year` date token resolved via clock (persisted literally like `today`). |
| `src/eco_pipeline/{cli,describe,google_auth,media,orchestrator,steps,workflow}.py` | **Modify** | Parenthesized exception tuples; public protocol dispatch; resolver calls; step lineage; streaming validation/chunked mapping. |
| `src/eco_pipeline/interfaces.py`, `pipeline.py`, `rclone.py`, `folders.py` | **Modify** | Export `LiveFetchable`, `AssetResolver`/hooks, provider-neutral sync contract. |
| `src/eco_pipeline/{database,tables,orchestrator}.py` | **Modify** | `WriteTable` schema-drift policy implementation (`fail`/`migrate`/`recreate`). |
| `tests/*` | **Modify / New** | Lock backend, protocol/resolver extension, non-Drive sync, lineage/0-row receipts, streaming digest equivalence, chunked map, schema drift tests. |
| `doc/elt/consumer-guide.md`, `doc/elt/*.md`, `CHANGELOG.md` | **Modify** | Public extension contracts, spatial/FK conventions, schema policies, deprecations. |

## 6. Verification Requirements

- Offline unit/integration tests only (no live-service E2E): fake sync runners/adapters, injected
  OS lock backend, synthetic third-party `AssetSpec`/`LiveFetchable`, temp SQLite databases.
- Matrix CI green on Python 3.12, 3.13 and 3.14; `make lint`, `make mypy`, `make test` (zero
  skips), `make coverage-gate` (≥ 80%), `make sync-check`; `test_public_readiness.py` and the
  AST dependency guard remain green.
- Confirm legacy `get_live_*` adapters, Google Drive command lines, and existing public API
  tests remain backwards compatible.

## 7. Roadmap Implications

- Engine hardening issues should be implemented in phases (portability baseline; public extension
  seams; provider-neutral sync; DAG lineage/receipts; streaming/chunked + schema evolution +
  `start_of_year` + docs) **before** Wave 3 dashboard work (`006` + `004`); all three blueprints
  can ship together as `eco_pipeline v0.4.0`.
- The Wave 3 dashboard must use the public extension seams only; consumer-side custom tabs live on
  their registered `Pipeline` (blueprint `006`).
- Blueprint `005` (`remote_subdir`) should follow §3.5's provider-neutral sync contract so
  subpath addressing is written once on the provider contract, not in the generic runner.
