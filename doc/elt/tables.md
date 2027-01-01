# Tables, tablesets, data sources (engine)

Part of the [ELT set](README.md). The execution model: a `Database` owns one physical
SQLite lifecycle; `TableSet` is a logical namespace inside it; each `Table` owns versioned
`DataSource`s plus optional managed writes and step-facing `ReadTable`/`WriteTable` handles.
Canonical signatures: `interfaces.md` and `composition.md`.

## TableSet — a logical namespace inside one Database

```python
ts = pipe.register_tableset("survey_data", db_id="survey-data", publish_to_github=True,
                            github_repo=..., github_token=..., media_archive=archive)
# Or the three-level hierarchy:
db = pipe.register_database("records", db_id="records", publish_to_github=True, ...)
ts = db.register_tableset("survey_data")  # logical namespace within one physical database
ts.register_table("surveys", schema=[...]) -> Table
ts.load_all()              # tables in client-safe order; fetch+load+transform+publish
ts.open_db()               # read-only downstream access (sqlite3 or SQLAlchemy URL)
ts.publish()               # explicit publish (prod normally via run_all/table flow)
ts.is_consumable() -> bool # per-table predicate over this DB only
pipe.tableset("survey_data") -> TableSet   # public lookups (never pipe._tablesets);
pipe.cloud_folder("gdrive") -> CloudFolder # by dir name, dev-aware; pipe.cloud_folders
pipe.media_archive("survey-media") -> MediaArchive
```

- The tableset DB holds system tables (`versions`, `bindings`, `raw`, `batches`,
  `batch_tables`), the `media_index`, and all standard tables. One atomic transaction per
  run covers raw upserts + standard writes + batch rows; only complete (transform-inclusive)
  runs publish.
- `open_db()` delegates to `factory("<db_id>").read_path()` — the **only** sanctioned read
  path for downstream code. Writers go through the pipeline or the managed API below.
- `record_managed_write(table_id, inserted=, updated=, deleted=, detail=)` writes a
  `kind='transform'` receipt (`detail.origin='managed-api'`) — managed writes land
  directly on standard tables (no raw→standard step), so they *are* the transform for
  predicate purposes. Without it the predicate correctly reports unconsumable.

## Table — versioned sources, explicit order, free-form mapping

```python
t.register_data_source(version="ec5-package-4", source=ZippedCSV(folder, zip_file=..., csv_file=...),
                       map_fn=..., pk_rule=..., merge_policy="first_version_wins",
                       on_error="fail", hash_exclude=[...], corrections=None,
                       allow_empty=False, frozen=True) -> DataSource
t.data_source_load_order(src1, src2)   # default: registration order
t.load_all_data_sources()              # ordered replay -> raw landing -> transform -> standard
src.is_frozen(); src.source.load_records()
```

- Each source lands rows in `raw` (`(table, version, source_pk)`, latest-only, hash-gated,
  frozen-triggered — the raw discipline is unchanged), then its `map_fn` produces **whatever
  the table needs**: 1:1 rows, filtered subsets, fan-outs, aggregations. No 1:1 enforcement;
  filtering/exclusions stay in client factory code that generates `map_fn`s. Frozen records
  accept an audited `corrections=CorrectionSet([...])` (patches/drops applied before `map_fn`;
  rejected on live sources), and live sources accept `allow_empty=True` to opt into pruning
  an empty upstream export. `map_fn` receives `(rows)` or `(rows, emit)`; `emit` is an
  orchestrator-supplied callback bound to `RunLog` (structured client annotations without
  breaking purity — no DB, no network inside `map_fn`). The result may be a list,
  an iterator/generator of row dicts, or chunks of row dicts; rows are validated
  and staged in bounded batches while preserving quarantine/orphan/receipt rules.
- `__source_pk__` is injected into every input dict and **should** be preserved on outputs
  (lineage + error attribution); where a mapping legitimately drops it, the offender
  itself is quarantined (`source_pk` NULL) with the ordinal cited in `error_detail`.
- A transform that reconciled a newer ingest **or** produced different rows writes its
  receipt; pure no-ops (nothing newer, identical output hash) skip. A newly
  created empty standard table writes one initial 0-row `transform` receipt,
  then later 0-row no-ops skip. Change detection uses a streaming row-by-row
  SHA-256 digest with identical change/no-change semantics.
- Schema drift is controlled per table by
  `register_table(..., on_schema_drift="fail"|"migrate"|"recreate")` (default
  `"fail"`; legacy `evolve=True` maps to additive `"migrate"`). `"recreate"` is
  only allowed for explicitly disposable non-published output tables; published
  databases reject it. `WriteTable.conn` honours the same policy, and migrations
  write a `migration` receipt.
- Scoped `transform(table, version, pks=[...])` filters **input** rows by `source_pk`
  (dev/diagnostic upsert semantics; never deletes unmapped rows).

## Managed writes (outputs and hand-maintained tables)

```python
with ts.write_connection() as conn: ...   # the ONLY write path outside the orchestrator
ts.record_managed_write(table_id, inserted=.., updated=.., deleted=..)  # kind='transform',
                                           # detail.origin='managed-api'; required after every escape-hatch write
```

Step outputs use `WriteTable.replace_rows(rows)` / `upsert_rows(rows)` for validated,
bulk transactional writes with automatic transform receipts. For ad-hoc SQL inside a step
or engine escape hatch, `write_connection()` remains the raw managed-write path; clients
already own SQLAlchemy/pandas, so the framework exposes only these narrow write surfaces
rather than a general query builder. Managed writes land through the client's own SQL; what
the framework owns is the receipt (`record_managed_write`, mandatory — a direct
`write_connection` marks the tableset unreceipted and `is_consumable()` stays `False` until
the receipt lands) and schema mechanics: `write_connection` auto-creates sourceless
(managed-only) tables from the registered spec (drift-guarded, idempotent — never
hand-duplicate DDL), and `record_managed_write` validates row shapes against the spec first
(gold tables keep schema + lineage + receipts without a DAG engine).

See also: `interfaces.md` · `raw-store.md` (landing rules) ·
`transform-orchestrator.md` (mapping execution) · `pipeline.md` (ordering, publish).


## Step-facing handles

`Table` assets implement `AssetSpec` (`asset_id`, `kind="table"`, `label`,
`describe_markdown`). Steps receive a read-only `ReadTable` (`conn`, `db_path`,
`table_name`, `spec`, `fetch_dicts(where=..., params=...)`) for inputs and a
transactional `WriteTable` (`conn`, `table_name`, `spec`, `replace_rows(rows)`,
`upsert_rows(rows)`) for outputs. `WriteTable` validates every row against the
registered `FieldSpec` list and the runner emits the automatic
`batches(kind='transform', ok=1)` receipt on step success. `TableSet` inputs
inject a `Mapping[str, ReadTable]` (tables and views); outputs inject
`Mapping[str, WriteTable]` for registered tables.
