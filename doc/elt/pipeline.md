# `Pipeline` — registry + orchestration (engine)

Part of the [ELT set](README.md). The client constructs `Pipeline` with **no storage
opinions**: no data root layout, no Drive folder. It registers tablesets, media archives
and cloud folders, then orchestrates them. Canonical signatures: `interfaces.md`.

## Construction

```python
pipe = Pipeline(data_root, dev_mode=False,
                run_label="pipeline", secrets_to_redact=(...),
                release_adapter_factory=None, sync_runner=None, clock=None,
                logs_dir=None, pipeline_id=None)
```
(dev remotes live on each `register_cloud_folder(..., dev_remote_id=...)` — there is
deliberately no global dev folder on the pipeline.)

Optional `pipeline_id` (`^[a-z0-9][a-z0-9_-]*$`) namespaces engine-owned
mutable control state under `<data_root>/pipelines/<pipeline_id>/` (`config/`,
`cache/`, `logs[-dev]/`) while keeping physical databases, `.dev_sandbox`
and the shared `.pipeline.lock` rooted at `<data_root>`. With
`pipeline_id=None` legacy paths are unchanged. `register_dashboard_tab(...)`
attaches a per-pipeline custom tab (see `dashboard.md`).

`data_root` is only the local base (e.g. `/app/data`) under which registered folders live;
`dev_mode` reroutes every registered local dir to its dev counterpart (fail-loud if any
dev remote equals its prod remote). `pipe` builds `log` (`RunLog`, threaded with the
injected `Clock`); the log home defaults dev-aware (`logs/` vs `logs-dev/`, never
mixed) and accepts an explicit `logs_dir` — a relative `logs_dir` under a synced
folder (e.g. `gdrive/logs`) rides the exit-sync upload and is auto-rerouted to the
`-dev` tree in dev mode. Tablesets hold their
own connections, all sharing the injected clock. Test doubles inject via the three protocol
params — never by monkeypatching.

## Registration (flat; call order is default execution order)

```python
archive = pipe.register_media_archive("survey-media", publish_to_github=True, ...)
surveys = pipe.register_tableset("survey_data", db_id="survey-data", publish_to_github=True,
                                  github_repo=..., github_token=..., media_archive=archive)
gdrive  = pipe.register_cloud_folder(GoogleDrive(credentials={...}),
                                     local_dir="gdrive", remote_dir="<folder-id>",
                                     sync_type="twoway", dev_remote_id="<dev-folder-id>")
pipe.set_tableset_order("survey_data", "observations")   # default: registration order
```

Registration is declarative — `Pipeline` builds every adapter through its
`ReleaseAdapterFactory` (real `SQLiteReleaseAdapter(db_id=..., ...)` per handle, dev-aware;
10-line fake factory in tests). Local-first publishing: nothing publishes unless
`publish_to_github=True` (repo/token required iff `True`); clean-tree gates write/publish paths (not declarative registration),
warns locally.

## Running

```python
pipe.sync_cloud_folders()          # pull-side at start, push-side at end (per sync_type)
survey_data.load_all()             # or table.load_all_data_sources() — granular, no auto-sync
generate_reports(pipe)             # downstream reads published DBs via tableset.open_db()
                                    # + tableset.media.serve()
pipe.publish_outputs()             # guard: every tableset consumable, else fail loudly
pipe.run_all()                     # OPTIONAL bundle: sync → tablesets in order → sync
```

- `run_all()` is convenience sugar over the explicit steps above — same code path, no
  special semantics. Standalone calls are dev/diagnostic/test entrypoints and never publish.
- Each tableset runs `fetch → load → transform` in **one atomic transaction + one publish**,
  then its media backfill in separate transactions. A tableset publishes only after its own
  transform; archives publish before the main DB re-publish (crash-safe ordering).
- `is_consumable()` (per tableset, and `pipe`-wide) holds iff every registered table's
  newest ok `transform` batch ≥ its newest `ingest` batch. Failed runs leave no batch row;
  `RUN_FAILED` in the JSONL is the durable record.

See also: `interfaces.md` (canonical surface) · `tables.md` (TableSet/Table lifecycle) ·
`raw-store.md` · `transform-orchestrator.md` · `media.md` · `cloud-folders.md` ·
`composition.md` (Database/Step/Workflow, configuration, cache, CLI and
`.describe()`).


## Composable, configuration and workflow additions

- Register physical databases with `pipe.register_database(name, db_id=...,
  ...)` and logical TableSets inside them (`database.register_tableset(...)`);
  legacy `pipe.register_tableset(...)` stays supported and maps to a
  `TableSet` backed by its own `Database`.
- `pipe.register_site_config(SiteConfig(...))` registers frozen identity and
  rules; `pipe.site_config`, `pipe.get_client_repo_name()`, and
  `pipe.get_eco_pipeline_repo_name()` expose them, and published
  databases/archives default `github_repo` to the client repo.
- Local assets: `pipe.local_file(...)` / `pipe.local_dir(...)` (with optional
  read-only `repo_static=...`).
- Configuration: `pipe.get_config`, `pipe.set_config`, `pipe.reset_config`
  persist per machine in `ConfigStore`; step-qualified and broadcast keys are
  supported.
- Workflows: `pipe.register_step`, `pipe.register_workflow`, `pipe.workflow`,
  `pipe.run_workflow(name, overrides=..., no_cache=...,
  ephemeral_outputs=..., strict_quarantine=..., summary_out=...)` run the
  six-phase lifecycle (lock, boundary sync, prerequisites, deferred writes,
  guarded publish + folder push + keep-manifest pruning, log flush).
- Dev-mode workflow publication is a no-op for databases/shard archives
  (`SQLiteReleaseAdapter.publish()` returns `None`; save/sync stay
  production-only); dev sandboxes can still be seeded/resynced from the latest
  production release where configured.
- `pipe.describe(dev_mode=..., dashboard_base=...)` emits deterministic
  Markdown + Mermaid topology; `python -m eco_pipeline.cli` exposes `run`,
  `config`, and `describe`. Site-rule identifiers resolve to clickable
  external URLs through `pipe.register_link_resolver(...)` /
  `pipe.resolve_external_url(...)` (built-in `GoogleSheetsLinkResolver` for
  `*spreadsheet_id`/`*sheet_id` rules); cloud folders link through the
  provider's `external_url(remote_id)` and honour dev/prod remote ids.
