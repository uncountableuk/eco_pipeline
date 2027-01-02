# Composition, configuration, cache and topology (engine)

Part of the [ELT set](README.md). This document covers the composable core. Canonical signatures live in `interfaces.md` and the blueprint set under
`doc/blueprints/`.

## Storage hierarchy and assets

- `Database` owns one physical SQLite lifecycle (`db_id`, system tables,
  GitHub Release or local `.dev_sandbox` copy-on-write). Register it with
  `pipe.register_database(name, db_id=..., publish_to_github=..., ...)`.
- `TableSet` is a logical namespace inside a `Database`
  (`database.register_tableset(name)`), supporting `register_table(...)` and
  `register_view(name, sql)`. Legacy `pipe.register_tableset(...)` remains
  compatible and is backed by its own `Database`.
- `Table` is the atomic step input/output asset. `pipe.tableset(name)`
  resolves both legacy top-level registrations and TableSets inside any
  Database.
- `AssetSpec` is the shared protocol: `asset_id`, `kind`, `label`, and
  `describe_markdown(dev_mode=False)`.

Runtime handles injected into `Step.fn`:

| Asset | Handle | Surface |
|---|---|---|
| `Table` input / output | `ReadTable` / `WriteTable` | read-only `conn`, `fetch_dicts`; transactional `replace_rows`/`upsert_rows`, FieldSpec validation, automatic `batches(kind='transform')` receipt |
| `TableSet` input / output | `Mapping[str, ReadTable]` / `Mapping[str, WriteTable]` | tables (and read-only views on input) |
| `RawSlice` | `RawSliceHandle` | network-free raw staging / standard-table projection |
| `LocalFile` / `LocalDir` | `Path` | resolved local path; output parents auto-created; `repo_static=...` resolves read-only in both dev and prod |
| `MediaArchive` input / output | `MediaReader` / `MediaWriter` | `serve`/`blob_hash`; `backfill`/`retry` with `max_age_days` |
| `GoogleSheetTab` output | `SheetTabSink` | `write_rows(headers, rows)` |
| source client | bound client | configured with `pipe.log` and `pipe.clock` |

`pipe.local_file(rel_path, repo_static=...)` and
`pipe.local_dir(rel_path, repo_static=...)` declare local assets outside
synced folders; `CloudFolder.subdir(...)`/`.file(...)` declare synced assets.
`LocalReleaseAdapter` supports `dev_mode` sandbox routing, `resync()`, and
`purge()`.

## Configuration

Four tiers: environment/secrets, code-registered `SiteConfig` identity/rules,
per-run workflow flags, and operator `ConfigField` values.

- `SiteConfig` is frozen, validates `org_name`, repo slugs, immutable JSON
  rules, and rejects secret-like keys. `digest()` covers identity, canonical
  rules JSON, and logo bytes. Framework getters: `register_site_config`,
  `site_config`, `get_client_repo_name()`, `get_eco_pipeline_repo_name()`.
  When registered, `github_repo` defaults to the client repo for published
  databases/archives.
- `ConfigField` supports `str`, `int`, `float`, `bool`, `date`, `str_list`,
  `required`, `choices`, and rejects secret-like names at registration.
  `StepConfig` is immutable, coerces/validates values, supports `require(key)`
  and canonical `digest()`, and resolves `date="today"` and
  `date="start_of_year"` via `pipe.clock` at execution time.
- `ConfigStore` lives at `<data_root>/config/pipeline_config[.dev].sqlite`
  with table `step_config_values`. Precedence: code default → ConfigStore →
  invocation override. Literal `"today"` persists as JSON `"today"`.
  Addressing accepts broadcast `key` or step-qualified `step.key`; unknown
  steps/keys raise `UnknownConfigKeyError`, missing required values raise
  `MissingRequiredConfigError`, type/choices conflicts raise
  `ConfigRegistrationError`. Pipeline API: `pipe.get_config`,
  `pipe.set_config`, `pipe.reset_config`.
- CLI: `python3 -m eco_pipeline.cli --app pkg.mod:factory --data-root DIR
  [--pipeline <id>] [--dev|--prod] config show|set|reset`. `--app` may return
  a `DashboardApp` (use `--pipeline` when it registers more than one
  pipeline) or a legacy single `Pipeline`; see `dashboard.md`.

## StepCache

`StepCache` lives at `<data_root>/cache/step_cache[.dev].sqlite` with table
`step_cache`. It is strictly per-machine (never synced or published). Each
step receives a handle scoped to its name and salted with
`SHA256(site.digest() + ":" + step_config.digest())`. API: static `digest(*items)`,
`is_fresh(key, digest, required_path=...)`, `record(key, digest, meta=...)`,
`prune_missing_keys(active_keys)`. `--no-cache` bypasses freshness while still
updating stored digests; `--ephemeral-outputs` sets `verify_output_paths=False`
so restored cache entries are trusted without local output files.

## Steps, Workflows and the six-phase runner

- `Step` is a frozen dataclass with `name`, `inputs`, `outputs`, `fn`,
  `config`, `description`; registration validates names, disjoint keys and
  reserved service kwargs (`config`/`site`/`cache`), ConfigField match, callable
  signature, and deliberately exposes no `.run()` method. A step returns
  `None` or flat `StepMetrics`, logged in `span_end` and discarded.
- `Workflow(name, steps)` flattens nested workflows at declaration time and
  derives `config_schema()` from its steps. Register with
  `pipe.register_workflow(workflow)`; `Pipeline` enforces global config
  key/type consistency.
- Built-in factories (`eco_pipeline.steps`): `fetch_live_source`
  (prefers `LiveFetchable.fetch_live`), network-free `stage_raw` (auto-derived
  local source inputs filtered by `frozen_only` when set), `load_standard_tables`
  (`staged=[...]` inputs, target `Table`/`TableSet` outputs plus `media_index`),
  `archive_media` (declares `media_index` input lineage)
  (`max_media_age_days` runtime override propagated to `MediaService.backfill`
  and source adapters).
- `pipe.run_workflow(name, overrides=..., no_cache=..., ephemeral_outputs=...,
  strict_quarantine=..., summary_out=...)` runs six phases:
  1. resolve config and acquire `PipelineLock` on `<data_root>/.pipeline.lock`;
  2. check git cleanliness (published prod assets), pull all registered
     `CloudFolder`s, sync touched published databases;
  3. check required config and fail-fast external prerequisites
     (`MissingPrerequisiteError`);
  4. run steps sequentially over deferred write sessions with local
     `<db_path>.wf-bak` snapshots, automatic transform receipts, optional
     `strict_quarantine` (`QuarantineNotEmptyError`), and `span`/`span_end`
     metrics;
  5. verify touched databases consumable, publish media shards before
     databases once, remove snapshots, push every folder with
     `include_deferred=True`, and prune scoped output directories from
     `.keep_manifest.json` via `pipe.prune_remote_dir`;
  6. flush logs (best-effort logs-only cloud push on pre-publish failure),
     write optional summary, release lock.

## Topology and CLI

- `.describe()` returns deterministic Markdown + Mermaid `flowchart LR` for
  assets, steps, workflows, and pipelines (inventory, config tables, external
  prerequisites, and step tables); built-in stage/load declarations make the
  full fetch → stage → transform → downstream DAG visible.
- Custom asset kinds register an `AssetResolver` with
  `pipe.register_asset_resolver(...)`; `WorkflowRunner` resolves handles,
  prerequisites and touched databases only through that public seam.
- CLI commands: `run <workflow> [--set [step.]key=value ...] [--no-cache]
  [--ephemeral-outputs] [--strict-quarantine] [--summary-out PATH]`,
  `config show|set|reset`, and `describe [workflow]`.

See also: `pipeline.md` · `tables.md` · `cloud-folders.md` · `media.md` ·
`logging.md`.
