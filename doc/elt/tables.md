# Tables, tablesets, data sources (engine)

Part of the [ELT set](README.md). The execution model: a `TableSet` owns one database and
its tables; each `Table` owns versioned `DataSource`s plus optional managed writes.
Canonical signatures: `interfaces.md`.

## TableSet — one database, one lifecycle

```python
ts = pipe.register_tableset("survey_data", db=adapter, media_archive=archive)
ts.register_table("surveys", schema=[...]) -> Table
ts.load_all()              # tables in client-safe order; fetch+load+transform+publish
ts.open_db()               # read-only downstream access (sqlite3 or SQLAlchemy URL)
ts.publish()               # explicit publish (prod normally via run_all/table flow)
ts.is_consumable() -> bool # per-table predicate over this DB only
```

- The tableset DB holds system tables (`versions`, `bindings`, `raw`, `batches`,
  `batch_tables`), the `media_index`, and all standard tables. One atomic transaction per
  run covers raw upserts + standard writes + batch rows; only complete (transform-inclusive)
  runs publish.
- `open_db()` delegates to `factory("<db_id>").read_path()` — the **only** sanctioned read
  path for downstream code. Writers go through the pipeline or the managed API below.
- `record_managed_write(table_id, inserted=, updated=, deleted=, detail=)` writes a
  `kind='ingest'` receipt (`detail.origin='managed-api'`) so the predicate keeps working
  across bypass writes.

## Table — versioned sources, explicit order, free-form mapping

```python
t.register_data_source(version="ec5-package-4", source=ZippedCSV(zip_file=..., csv_file=...),
                       map_fn=..., pk_rule=..., hash_exclude=[...], frozen=True) -> DataSource
t.data_source_load_order(src1, src2)   # default: registration order
t.load_all_data_sources()              # ordered replay -> raw landing -> transform -> standard
src.is_frozen(); src.source.load_records()
```

- Each source lands rows in `raw` (`(table, version, source_pk)`, latest-only, hash-gated,
  frozen-triggered — the raw discipline is unchanged), then its `map_fn` produces **whatever
  the table needs**: 1:1 rows, filtered subsets, fan-outs, aggregations. No 1:1 enforcement,
  no engine `corrections`/`exclusions` — those live in client factory code that generates
  `map_fn`s. `map_fn` receives `(rows)` or `(rows, emit)`; `emit` is an orchestrator-supplied
  callback bound to `RunLog` (structured client annotations without breaking purity —
  no DB, no network inside `map_fn`).
- `__source_pk__` is injected into every input dict and **should** be preserved on outputs
  (lineage + error attribution); where a mapping legitimately drops it, errors cite the
  input ordinal instead.
- A transform that reconciled a newer ingest **or** produced different rows writes its
  receipt; pure no-ops (nothing newer, identical output hash) skip. Schema evolution writes
  both `migration` and `transform` receipts in the same txn.
- Scoped `transform(table, version, pks=[...])` filters **input** rows by `source_pk`
  (dev/diagnostic upsert semantics; never deletes unmapped rows).

## Managed writes (outputs and hand-maintained tables)

```python
t.insert_many(rows) / t.upsert_many(rows, keys=[...]) / t.delete_where(pred, params)
with ts.write_connection() as conn: ...   # escape hatch; then ts.record_managed_write(...)
```

The managed API auto-records receipts; the escape hatch requires the explicit record call.
Validation on bypassed writes is the client's stated responsibility.

See also: `interfaces.md` · `raw-store.md` (landing rules) ·
`transform-orchestrator.md` (mapping execution) · `pipeline.md` (ordering, publish).
