# Consumer bootstrap: code + docs + skills (engine)

Part of the [ELT set](README.md). How `eco_pipeline` reaches an ecologist's analysis repo.

## What ships

`eco_pipeline` installs as a stdlib-only Python package from a pinned release tag:

```bash
pip install git+https://github.com/uncountableuk/eco_pipeline.git@v0.2.1
```

The repository also carries canonical docs (`doc/`) and the generic AI skills library
(`ai-tools/`); consuming projects can either install the package or check out this repo as
a workspace sibling when they want the skills and local paths side by side. Docs and skills
version with the code they describe.

## Consumer repo layout

```text
analysis-repo/
  AGENTS.md            # own rules + imports from eco ai-tools/ + own skills/
  skills/              # consumer skills (workflow choices, code->action map)
  src/project/
    pipeline.py        # SiteConfig, assets, Steps, Workflows + CLI factory
    steps/             # thin Step adapters: read handles -> helpers -> write handles
    queries.py         # shared read-only SQLite query helpers
    domain/            # pure validation/enrichment/transform functions
    reports/           # pure programmatic report builders (atomic writes)
  tests/               # golden fixtures + offline unit tests
```

- `pipeline.py` exports a `build(data_root, dev_mode=False) -> Pipeline` factory (or
  equivalent) so the engine CLI can load it with `--app project.pipeline:build`.
- Steps keep I/O on injected handles (`ReadTable`, `WriteTable`, `Path`, media/sheet
  handles) and options on `ConfigField`/`StepConfig`; domain logic stays in plain
  functions testable without a `Pipeline`.
- The engine never inlines consumer concepts (no forms, Drive IDs, or surveys), so the
  same checkout serves unrelated wildlife projects — only client code differs.
- **Skills contract** (what engine guarantees skill authors): stable log-code registry
  (`logging.md`); stable registration/run APIs with changelog-noted deprecations; every
  operable behaviour (single-writer lock, ordered loads, freeze ceremony, no-op normality,
  media patience) restated in the consumer's skills doc, never buried in code.

## Extension seams (no engine forks)

- **Live sources:** implement the public `LiveFetchable` protocol
  (`fetch_live(dest: Path, *, refresh: bool = False) -> Path`) and pass the
  object as `api=` to `fetch_live_source`. The step validates the signature,
  requires the returned path to be the requested destination, and keeps the
  existing `get_live_sheets_ref_data` / `get_live_epicollect` / `get_live`
  probing path working through a compatibility adapter for legacy adapters.
- **Custom assets:** implement `AssetSpec` and register a resolver with
  `pipeline.register_asset_resolver(resolver)`. The public `AssetResolver`
  protocol exposes `handles(asset)`, `resolve_handle(asset, context)`,
  `missing_reason(asset)` and `touched_databases(asset)`; built-in resolvers
  cover `LocalFile`, `LocalDir`, `RawSlice`, `MediaArchive`, `TableSet`,
  `Table`/`SystemTable`, `SheetTabSink` and transparent source clients.
- **Sync providers:** `RcloneSyncRunner` is backend-neutral. A provider
  supplies rclone addressing and flags through `rclone_address(remote_id,
  relative_subdir) -> RcloneAddress`, `rclone_flags(operation)` and optional
  `rclone_push_flags()`. `GoogleDrive` owns Drive-specific addressing and
  options in its provider contract; third-party providers never leak
  `--drive-*` rules into generic sync code.

## Schema evolution, lineage and large tables

- `TableSet.register_table(..., on_schema_drift="fail"|"migrate"|"recreate")`
  defaults to `fail`; legacy `evolve=True` maps to additive `migrate`.
  `WriteTable.conn` and transforms honour the policy. `recreate` drops and
  recreates only explicitly disposable, non-published output tables; it is
  rejected for published databases.
- Built-in `stage_raw` derives its inputs from local file/dir assets bound to
  its tables, and `load_standard_tables(..., staged=[raw_slice])` declares
  staged inputs plus target `Table`/`TableSet` outputs, so `.describe()` graphs
  connect live fetch → raw stage → standard load → downstream steps. A newly
  created empty table gets one initial 0-row `transform` receipt; later 0-row
  no-ops skip receipts.
- Validation compares table changes with a streaming row-by-row SHA-256 digest
  over the canonical row representation (same change/no-change semantics and
  bounded per-row memory). `map_fn` may return a list, an iterator/generator
  of row dicts, or chunks of row dicts; validation, quarantine/orphan
  dispositions and transactional replace semantics are unchanged.
- Date config fields accept the symbolic token `start_of_year` alongside
  `today`. Both persist literally in `ConfigStore` and resolve through the
  pipeline clock (`YYYY-01-01` of the clock year); `config show` displays the
  effective date while retaining the symbolic saved value.

## Spatial and foreign-key conventions

- **Spatial data:** store GeoJSON payloads in `FieldSpec` `json` columns
  (canonical JSON text; query with SQLite JSON functions). Declare the
  project's CRS/SRID convention in `SiteConfig.rules` (for example a
  `crs_srid` rule string) and document it for downstream map/report code;
  the engine does not reproject coordinates or enable SpatiaLite.
- **Logical foreign keys:** `FieldSpec.fk` remains logical-only on standard
  tables and on `WriteTable` outputs: no SQLite `REFERENCES` DDL is emitted
  and no database-level cascade happens. The consumer step owns delete
  ordering and validation; transform runs enforce parent checks through
  `on_orphan` (`fail` / `quarantine` / `drop`), while managed `WriteTable`
  writers must respect parent/child order themselves.

See also: `logging.md` (codes) · `pipeline.md` (stages) · `composition.md`
(Step/Workflow, config, cache, CLI) · `testing.md`.
