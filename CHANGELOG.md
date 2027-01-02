# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/).

## [2027-01-02] - v0.4.1

### Added
- Read-only custom-tab filters: `DashboardContext.query_param`/`query`/`query_string` expose URL query parameters, `FilterBar` renders a GET filter form from `ConfigField`s, and active query strings forward to `ImageCard` image URLs.
- Dashboard `Tables & Files` discovery improvements: auto-listed downloads scope to step outputs, dedupe nested `LocalDir`s and skip manifests/temp files (per-asset cap), SQLite browser shows total `COUNT(*)` rows with `?offset=` pagination, schema drawers include registered view SQL/`PRAGMA table_info` columns for views and system tables, and `GoogleSheetTab` outputs surface dev preview CSVs (downloadable) or production Google Sheet links.
- Live activity panel formats structured RunLog `data` (`step`, `metrics`, `duration_s`, `exc`), child runner `stderr` appends to `<logs_dir>/runner-stderr.log`, spawned children are reaped by a daemon waiter, and idle live panels poll every 15s (busy every 2s).
- `describe_pipeline` master topology includes workflow step-to-asset lineage, SQL views and `GoogleSheetTab`/`MediaArchive` sinks; database inventory lists registered views.
- `stage_raw(..., frozen_only=...)` now filters discovered input assets by frozen flag and derives folder assets through `folder.subdir`/`folder.file` (dev_mode-aware); `archive_media` declares `media_index` input lineage and `load_standard_tables` includes `media_index` in outputs.
- Blank optional `int`/`float`/`date` ConfigField values coerce to `None` (required fields still fail validation), fixing dashboard Run Now/Save Defaults submissions with cleared optional inputs.

### Changed
- Dashboard/PRODCUTION read-only safety: declarative `Pipeline` registration no longer runs clean-tree git checks; `_ConnectFactory` uses lazy `SQLiteReleaseAdapter.lazy_connect` and read-only probes (`is_consumable`, prerequisite/system-table checks) read local files with `sync=False` instead of creating files or hitting GitHub.
- `WorkflowRunner._publish_sessions` skips database/shard publish in dev mode and `SQLiteReleaseAdapter.publish()` is a no-op in dev mode, so `--dev` workflows with `publish_to_github=True` complete without `DevModeError` and dev sandboxes can resync from production releases.
- `doc/elt/dashboard.md` documents query filters, unblocked PRODUCTION inspection, Tables & Files discovery and live-panel behavior.

## [2027-01-01] - v0.4.0

### Added
- Multi-pipeline dashboard registry: public `DashboardApp`/`PipelineRegistration` config with slug/default validation, per-`(pipeline_id, dev_mode)` factory caching, clear per-pipeline construction errors, identity validation and legacy single-`Pipeline` auto-wrap as `default`.
- `Pipeline(..., pipeline_id=...)` namespaces engine-owned control state under `pipelines/<id>/config|cache|logs[-dev]` (legacy paths unchanged when absent); shared data-root databases/`.dev_sandbox`/`.pipeline.lock` preserved.
- CLI `--app` accepts `DashboardApp` factories plus global `--pipeline <id>` selection (required for multi-pipeline apps, optional for single/legacy apps).
- Built-in web dashboard package (`eco_pipeline.dashboard`): stdlib `ThreadingHTTPServer` fixed route table, `/p/<pipeline_id>/...` scoped routes for tabs/images/actions/workflows/config/runs-live-panel/health/data/downloads/topology/mode/brand logo, global `/static` and `/healthz`, top-right pipeline switcher and shared lock pill.
- Per-pipeline mode cookie (`eco_mode_<pipeline_id>`, path-scoped), config save/reset filtering (only values differing from code defaults persisted), workflow subprocess spawning under shared lock with 409 contention handling, and HTMX live RunLog panel.
- Custom tab/UIBlock API (`DashboardTab`, `DashboardContext`, `ActionOutcome`, `DownloadItem`, `WorkflowActionBar`, `MetricGrid`, `ImageGallery`, `MarkdownBlock`, `DataTable`, `CopyableText`, `FileDownloadList`, `ExternalLinkBar`, `Callout`, `ActionForm`, `Section`, `RawHTML`) and four standard tabs (Workflows & Runs, Data Health, Tables & Files, Topology).
- Governed `markdown-it-py>=3.0,<4.0` runtime dependency allowlisted solely in `dashboard/markdown_render.py` (two-tier AST `tests/test_dependency_guard.py`), SHA-256-pinned offline vendored browser assets (`VENDORED_ASSETS.json`, `scripts/vendor_dashboard_assets.sh`), and registered `DASHBOARD_ACTION_EXECUTED (INFO)` log code.
- `doc/elt/dashboard.md` contracts; blueprint `006` updated to `IMPLEMENTED` in `v0.4.0`.
- Portability baseline: cross-platform `PipelineLock` backend seam (`fcntl.flock` POSIX / `msvcrt.locking` Windows) with pipeline-id metadata, Python `>=3.12` metadata/docs and a 3.12/3.13/3.14 CI matrix.
- Public extension seams: `LiveFetchable` protocol with legacy live-method compatibility adapter, `AssetResolver`/`AssetResolutionContext` protocol with `Pipeline.register_asset_resolver` and built-in resolvers, and provider-owned rclone address/flags contract (`GoogleDrive` keeps Drive options out of generic `RcloneSyncRunner`).
- Built-in DAG lineage for `stage_raw` (auto-derived local source inputs) and `load_standard_tables` (`staged=[...]` inputs, target `Table`/`TableSet` outputs); newly created empty tables emit one initial 0-row `transform` receipt.
- Streaming row-by-row SHA-256 table-change digest, iterator/chunked `map_fn` output support with temp-table row staging, per-table `on_schema_drift` (`fail`/`migrate`/`recreate`) including `WriteTable.conn`, and symbolic `start_of_year` date config token.
- Generic canonical `blueprints` skill defining blueprint lifecycle statuses (`DRAFT`, `INFORMATIONAL`, `IMPLEMENTED` with `**Implemented in:**`, `SUPERSEDED` with `**Superseded by:**`, `WITHDRAWN`), DRAFT-editability and `**Depends on:**` rules.
- DRAFT blueprints `006-2027-01-multi_pipeline_dashboard_registry_and_switcher.md` (multi-pipeline dashboard registry/switcher/state isolation) and `007-2027-01-engine_portability_extensibility_and_lineage_hardening.md` (portability, extension seams, provider-neutral sync, DAG lineage, streaming/schema evolution and `start_of_year`); revised DRAFT `004` to depend on `006`; backfilled status headers across `001`–`005`.
- `tests/test_blueprints.py` guards blueprint status/version/supersession/dependency metadata and same-repo blueprint filename references.
- Polished, accessible dashboard UI built on the existing vendored assets: branded topbar/footer with repo links, skip link, pipeline switcher pills, clearer DEV/PRODUCTION banner and lock pill, responsive card-based layouts, styled forms/tables/callouts/logs, and improved clipboard/confirm/submit-feedback behaviour.
- Dashboard workflow cards with status badges, prerequisite callouts, field owner hints and one shared configuration form per workflow (`Save Defaults` posts via `formaction`; run-only flags are ignored by `/config`); unique DOM ids across workflows/forms.
- `DataTable` supports mapping rows in addition to sequences/SQLite rows; `ImageCard` adds a download link beside click-to-zoom; `render_config_field` accepts a DOM id prefix.
- Tables & Files groups large download sets by asset behind collapsible disclosures; Data Health and Topology use card-based layouts while preserving contract headings.
- `ExternalLinkResolver` / `Pipeline.register_link_resolver` chain with built-in `GoogleSheetsLinkResolver` for `*spreadsheet_id` / `*sheet_id` site rules; `CloudProvider.external_url` and mode-aware `CloudFolder` links (prod/dev remote ids).

### Changed
- `PipelineLock` metadata already carries the owning `pipeline_id`; dashboard lock probing surfaces it in the shared busy pill.
- `doc/elt/dashboard.md`, `interfaces.md` and `pipeline.md` document the UI layout/accessibility behaviour, external-link seams and updated UIBlock notes; blueprint `004` marked `IMPLEMENTED` in `v0.4.0`; package version `0.4.0`.

### Fixed
- Workflows tab no longer duplicates config inputs/ids for Run Now and Save Defaults; updating a workflow form now posts a single coherent field set.
- Topology/workflow introspection resolves clickable external links through `ExternalLinkResolver` and provider `external_url` links (dev/prod aware); Site rules appear once under the architecture document, the database inventory is a table with linked tables, Mermaid edge labels avoid ordered-list markdown, workflow subsections are collapsed by default, configuration tables are condensed, and step descriptions sit next to step names.

## [2026-12-23] - v0.3.0

### Added
- Composable core: `Database`/`TableSet`/`Table` hierarchy (legacy
  `register_tableset` compatibility preserved), asset specs and handles
  (`ReadTable`, `WriteTable`, `RawSlice`/`RawSliceHandle`, `MediaReader`,
  `MediaWriter`, `SheetTabSink`), `LocalFile`/`LocalDir` with `repo_static`
  dev/prod read-only resolution, and deferred-publish sessions with local
  `.wf-bak` rollback snapshots.
- First-class configuration and cache services (`config.py`, `cache.py`):
  frozen `SiteConfig` identity/rules with digest and secret-key rejection,
  `ConfigField`/`StepConfig` coercions (including clock-resolved `today`),
  per-machine SQLite `ConfigStore`, `Pipeline.get_config`/`set_config`/
  `reset_config`, and auto-salted per-machine `StepCache` with
  `verify_output_paths`, `no_cache`, and `prune_missing_keys`.
- Declarative `Step`/`Workflow` engine (`steps.py`, `workflow.py`) with
  built-in `fetch_live_source`, network-free `stage_raw`,
  `load_standard_tables`, and `archive_media`; six-phase `WorkflowRunner`
  (single-writer lock, git check, boundary folder sync, prerequisite
  pre-flight, deferred writes, guarded publish with media-before-db order,
  full folder push, `.keep_manifest.json` scoped remote pruning, log flush);
  `--ephemeral-outputs`, strict quarantine, summary output, and runtime media
  `max_age_days` propagation.
- Deterministic Markdown/Mermaid `.describe()` topology for assets, steps,
  workflows, and pipelines, plus unified
  `python -m eco_pipeline.cli` (`run`, `config show|set|reset`, `describe`).
- Registered `WORKFLOW_STARTED`, `WORKFLOW_COMPLETED`, and `CONFIG_UPDATED`
  log codes; public `doc/elt/` composition/config/cache documentation and
  updated generic skills; expanded public-readiness privacy scan over
  `doc/**` and `ai-tools/**`; fresh-checkout-safe `sync_skills.py --check`
  wired into CI as `make sync-check`.
- Google integrations (stdlib only): `GoogleOAuth` (`google_auth.py`) with lazy base64/raw-JSON authorized-user token parsing, client override precedence, `urllib.request` refresh-token exchange, expiry-aware in-memory access-token cache, `RunLog` secret registration, `.rclone_credentials()` bridge, and `Pipeline.register_google_auth`; `GoogleDrive(auth=...)` now consumes that handle lazily.
- `GoogleSheetsWorkbook` + `BundledJSON` (`gsheets.py`) for one-round-trip `values:batchGet` reference extraction with quoted repeated A1 ranges, deterministic UTF-8 `ref_data.json` envelope, 0-based header rows, short-row padding, blank-row skipping, trailing-empty-header trimming, and offline replay.
- `GoogleSheetTab` (`gsheets.py`) outbound Google Sheets v4 writer: cached `tab_name -> sheetId` lookup, non-destructive `values:update` from `A1` (`USER_ENTERED` default, `RAW` opt-in), combined `rowCount`/`columnCount` resize with empty-rows `A2` blanking, bounded 429/5xx retries, dev spreadsheet routing, and dev preview CSV + `SHEET_PUBLISH_SKIPPED_DEV`.
- Registered `GSHEETS_WORKBOOK_FETCHED`, `GSHEETS_TAB_PUBLISHED`, and `SHEET_PUBLISH_SKIPPED_DEV` log codes; top-level exports for the new Google adapters.
- Standalone public blueprint set under `doc/blueprints/`: `README.md`, `001` state of the union/roadmap, `002` composable steps/workflows & live/frozen engine evolution, `003` configuration & StepCache, `004` built-in web dashboard & client tabs, `005` ephemeral runner primitives & directional sync.
- Public-standalone boundary, milestone routing and blueprint checks codified in `ai-tools/` profile/skills (`issue-management` one-way cross-reference rules, `project-issue`, `project-release`, `eco-run-and-triage`), plus a `tests/test_public_readiness.py` blueprint/docs privacy guard.
- Safety and storage primitives: `PipelineLock`/`PipelineLockedError` (`lock.py`) with non-blocking `flock` on `<data_root>/.pipeline.lock` + run metadata; `LocalReleaseAdapter` dev copy-on-write `.dev_sandbox` routing with `resync()`/`purge()` (and pipeline local-factory dev wiring); `RawStore` live-source deletion mirroring with prior ingest-quarantine clearing, empty-source `EmptyLiveSourceError` circuit breaker, unseen `source_pk` pruning (TEMP `_seen_pks` over bind limits), `RAW_MIRROR_PRUNED` audit code and `BatchReport.deleted`; audited frozen `CorrectionSet`/`PatchRecord`/`DropRecord`/`CorrectionTargetMissingError` with pre-map patch/drop application, `allow_new_keys` guard, `RECORD_CORRECTION_APPLIED` audit logs, transform receipt correction count, and stale `TRANSFORM_VALIDATION_FAILED` quarantine cleanup.
- Top-level exports for the new safety/storage primitives and `Table.register_data_source` threading of frozen-only `corrections` and live `allow_empty` through full and scoped transforms.

### Changed
- Hardened the composable core: fast non-committing `ensure_schema` guard,
  bulk `WriteTable` writes with atomic views/receipts, deferred media-shard
  publishing, lazy `RunLog` file opening, propagated workflow dev mode and
  data-root previews for `GoogleSheetTab`, dated-directory/single-file live
  fetch freshness, `LocalFile` `BundledJSON` support, `Database.media_index_table`,
  nested keep-manifest discovery/cleanup, full-tab `GoogleSheetsWorkbook`
  ranges, removed legacy `NotImplementedError` interface stubs, and skipped
  publishing read-only input or byte-identical deferred databases.
- `MediaSourceAdapter.download` accepts optional runtime `max_age_days`,
  `MediaService.backfill` accepts `max_age_days`/`export_new_dir`, and
  `MediaReader.blob_hash` provides index-only hash lookup.
- `WorkflowRunner` treats workflow completion as the publish owner:
  folders push with `include_deferred=True` and `.keep_manifest.json` is
  excluded from copy pushes while scoped remote pruning runs after push.
- Closed blueprint contract gaps: `repo_static` and `media_ref` in asset/`FieldSpec` contracts, runtime `max_age_days` media plumbing, Phase 5 full push (`include_deferred=True`) + scoped keep-set pruning with local `.wf-bak` failure rollback, Google Sheets `GoogleSheetTab` sheetId/`columnCount`/`USER_ENTERED` and `BundledJSON` row/header normalization, explicit `DashboardTab`/`DashboardContext` contract, and documented `v0.3.0`/`v0.4.0`/`v0.5.0` milestones.
- Log-code registry AST scan now walks `src/eco_pipeline/**/*.py` recursively; added `RAW_MIRROR_PRUNED` and `RECORD_CORRECTION_APPLIED` to `codes.py` and `doc/elt/logging.md`; updated `raw-store.md`, `transform-orchestrator.md`, `tables.md`, `interfaces.md`, and `sqlite-release-adapter.md` contracts.

## [2026-12-22] - v0.2.1

### Added
- MIT `LICENSE` (`Copyright (c) 2026 Uncountable.uk`), public-facing
  `README.md`, `CONTRIBUTING.md`, and `SECURITY.md` (GitHub Private
  Vulnerability Reporting only).
- Public package metadata in `pyproject.toml` (version `0.2.1`, SPDX
  `license = "MIT"`, `uncountableuk/eco_pipeline` project URLs, Python 3.14
  classifiers) plus `src/eco_pipeline/py.typed` and packaged `schema.sql`.
- Public-readiness and repository-hygiene tests covering metadata, community
  files, devcontainer configuration, and fatal secret/private-ID patterns.
- Standalone `.devcontainer/` (Python 3.14 dev image, GitHub CLI feature,
  `rclone`, editable install and pre-commit hooks) with no consumer secrets, volumes,
  or dependencies.

### Changed
- Public-facing repository, docs, `ai-tools/` profile/auth, and E2E references
  now point at `uncountableuk/eco_pipeline`; `make e2e` defaults to that
  repository and accepts `ECO_PIPELINE_E2E_REPO` for fork runs.

## [2026-12-22] - v0.2.0

### Added
- Slice 2: `FieldSpec` `json` type (canonical validation) + logical `fk`
  with topological build order and explicit `on_orphan`
  (`fail`/`quarantine`/`drop`, no auto-cascade in v1); additive-only
  `<table>__new` schema migration with `migration` receipts (`evolve`
  opt-in); scoped upsert transform `Table.transform_scoped(version, pks)`
  (`TRANSFORM_SCOPED`); stdlib-only frame parity comparator (`parity.py`).
- Slice 2.5: multi-branch `DataSource`s (`branch` alongside `version`);
  ballast/scoping/quarantine per `(table, branch)`; `bindings` persists
  `on_orphan` and drift-checks it.
- Slice 3: media backfill/serve/retry (`MediaService`), size-rolling
  numbered archive shards with rebuild re-attachment, SHA-256 placeholder
  registry, `kind='media'` receipts (`TRANSFORM_SCOPED`, `ORPHAN_ROW_DROPPED`,
  `LOG_PRUNED`, `MEDIA_*` log codes).
- Slice 4: freeze ceremony (`freeze_collapse`, `unfreeze` with reason,
  `delete_today_package`, `kind='freeze'` receipts) + remote log pruning
  (`Pipeline.prune_remote_logs`, shared retention rule) + generic published-output
  pruning (`Pipeline.prune_remote_dir` over `SyncRunner.list_remote_files`
  / `rclone lsf --files-only --recursive`, guarded to a named subdir).
- Frozen verbatim pass-through for legacy-faithful historic values
  (unparseable strings ride through on frozen sources; live sources still
  quarantine/fail).
- Framework-owned Epicollect transport (`epicollect.py`, Slice 5):
  `EpicollectProject` (one instance per run — credentials + injected
  session + shared token) implementing `MediaSourceAdapter.download` and
  minting per-spec `LiveSourceAdapter`s via `pull_adapter(spec)`;
  explicit `EpicollectPullSpec` (entries + date range, zero consumer
  rules in eco); stdlib-only (session duck-typed/injected, never
  imported); offline-safe construction, loud first fetch.
- `media_index.captured_at` (ISO capture date from each table's declared
  `media_date_field`, NULL when unknown) + age-gated media fetching: the
  engine passes each row's date to `MediaSourceAdapter.download`, and
  `EpicollectProject(max_media_age_days=...)` skips stale captures without
  touching the network (`EPICOLLECT_MEDIA_SKIPPED_STALE`). No filename
  sniffing: the date comes from the survey record, and unparseable/missing
  dates always fetch. Out-of-season rebuilds never hit the API.

### Fixed

- Production SQLite release ancestry now accepts a source commit from a
  squash-merged PR only when that PR's merge commit is in local `HEAD`
  history; unmerged or unverifiable provenance remains blocked.
- `MediaService._index_row` returns an explicitly typed tuple instead of
  an untyped `fetchone()` result, so strict mypy stays green on mypy 2.5
  (CI resolves the unpinned `mypy>=2.4` dev dependency to the newest release).
- Stopped the per-photo GitHub release storm on prod backfill: one open
  write handle per touched shard per backfill (single publish each),
  in-memory size tracking, discovery once per run, fail-fast remote
  probing, no empty-shard pre-publish, read-path coalescing (memoized
  adapters, 300 s sync TTL + ETag, cached hashes), and idle runs that write
  nothing publish nothing (lazy ingest receipts, receipt-free no-op
  backfills). New `MEDIA_*` log codes throughout.
- Atomic rolling-asset swap (hash-suffixed payloads, manifest-first
  ordering, superseded pruning) with manifest-less self-healing
  (`RELEASE_RECOVERED`); dated snapshots compare newest-only and gate on a
  content hash (`content_sha256` in the manifest, `None` disables), with
  `PUBLISH_DEFERRED` while an ok=0 managed write is unreceipted.
- stdlib `http.client` pooling with cross-host auth stripping, reconnect
  handling and proxy bypass; 429/rate-limit backoff (`GITHUB_RATE_LIMITED`),
  300 s transfer timeouts with 3x retry + 422 ghost cleanup, gzip level 1
  for JPEG media shards; adapter upload/download INFO logging (`RELEASE_UPLOADED`,
  `RELEASE_DOWNLOADED`).

- Pre-PR audit pass (eco#8): `freeze_collapse` aborts with the missing-PK
  list unless the newest dated zip covers every staged `raw.source_pk`
  (explicit `allow_partial=True` bypass), and freeze/`delete_today_package`
  deletions propagate to the remote (a copy-only pull would otherwise
  resurrect them); `register_media_archive` dev-reroutes a relative
  `placeholders_dir` like `logs_dir`; `PRUNE_REMOTE` registered in
  `codes.py` + `logging.md` + registry AST tripwire; frozen valid values
  normalise before verbatim fallback; `transform_scoped` matches full-load
  options (media date field, drift mode, views); no more pre-published empty
  `seq + 1` shards; injectable `Clock` for the Epicollect age gate; blank-index
  shard discovery falls back to an explicit error-swallowing remote probe
  (`remote_exists`, never inside the side-effect-free `exists`).

- Rebuild probing no longer materialises shards: `MediaArchive.archive_exists`
  probes via the factory's side-effect-free `exists` (no creation, no network)
  instead of handle construction, which resolve-or-creates. The first real
  staging run looped forever creating thousands of empty shards without
  storing a single photo. `ReleaseAdapterFactory` is now a Protocol with
  `__call__` + `exists`; production and local factories implement both.

- Media archives share the tableset handle fallback: without an injected
  factory, shards resolve via the same connect/local rule (publish needs
  repo + token, else local) instead of failing at first backfill with a
  missing factory. New explicit per-archive `release_adapter_factory`
  override; first real staging run exposed the gap.

- Release-DB download staging now lives beside the destination (same
  filesystem), so the atomic install rename works when the data root is a
  different volume from system temp (first real staging run failed with
  EXDEV `/tmp/...` → data volume).
- RunLog console redaction leak (stdout now prints the redacted record).
- Audit #2 transport hardening (pre-prod, offline-proven): `User-Agent`
  on every request + `X-GitHub-Api-Version: 2022-11-28`; `_send` raises on
  any unexpected 4xx/5xx (kills the error-payload-as-release infinite
  shard-probe storm) with per-caller allowlists (404/304/422), status-based
  5xx retry with file rewind, unclamped `Retry-After`/`x-ratelimit-reset`
  backoff, and lowercase header handling (ETag/Link/rate-limit);
  `_ConnectFactory.remote_exists` honours `api_base`/`log`, never probes
  in dev, and maps transport errors (`status == 0`) to False; single
  conditional GET on sync (no double fetch on ETag miss); save/connect
  refresh the ETag baseline; shared pooled client per adapter (`close()`
  releases sockets); `_maybe_snapshot` reuses the listing (no refetch);
  `list_releases` reads dates from the listing (no per-release manifest
  downloads); blank-machine sync refuses to clobber orphan remote payloads;
  `write_path` converges when a prior save deferred; media backfill
  registers placeholders once (deduped names) and serves prefer local
  shards before syncing. `FakeGitHub` rejects missing `User-Agent` (403)
  and bad API versions (400) so regressions fail offline.
- `ZippedCSV.load_records` streams via `TextIOWrapper` (constant memory).
- `FROZEN_WRITE_REJECTED` aggregate WARN on mistaken unfrozen scopes.
- Unreceipted-write guard is durable across processes (`ok=0` markers).
- Identity-scoped ballast, spk-keyed transform quarantine, frozen
  short-circuit (no unzip/stream/fetch), `--config` on every rclone call,
  Drive conf refresh on rotation only, single-token media fetch with
  401 retry, dev-aware log home + log-dir dev rerouting, Clock threading
  (RunLog, ZippedCSV, tables).

## [2026-12-10]

### Added

- First major feature: `SQLiteReleaseAdapter` core (stdlib-only GitHub Releases sync for local SQLite Systems of Record) plus repo scaffolding (agent-skills methodology, auto-generated `AGENTS.md`, this changelog process).
