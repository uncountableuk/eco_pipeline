# Transform orchestrator (engine)

Part of the [ELT set](README.md). Runs client-declared mappings inside the pipeline
transaction. All registration arrives via `pipe.register_table` / `pipe.register_package`;
the orchestrator validates shape and executes.

## Registration model

```python
TableSpec(name, schema: list[FieldSpec])   # FieldSpec(name, type, nullable, pk);
                                           # type in {int,float,str,bool,date,media_ref}
PackageSpec(version, frozen_target, source, tables: dict[str, TableBinding])
```

- `source`: exact frozen file path, or a live-adapter object yielding dated packages.
- `map_fn: (list[dict]) -> (list[dict])` — pure (no DB, no network; pandas allowed inside,
  invisible at the boundary). Media columns carry source **filenames**.
- `corrections: {source_pk: {field: value}}` (applied post-mapping; unknown PK fails the
  run) · `exclusions: [source_pk]` (declarative retirements) · `hash_exclude: [columns]`.

## Run semantics (fixed order, one transaction per run)

```python
orch.run(connection, table=None, version=None, pks=None)   # scoped; all-None = all
orch.rebuild_all(connection)
```

Per version, in registration order: ingest members → per-table `map_fn` → `corrections` →
media names resolved to pending `media_index` PKs (allocate-or-lookup by name, local DB op,
zero network; `None`/blank → `NULL`) → schema validation (types, nullability, PK
uniqueness; corrected values validate) → write standard rows. Any violation fails the run
with version + PK attached; mapping version = client code commit on every batch row.

- Schema evolution: build `<table>__new`, validate all rows, atomic `DROP` + `RENAME` swap
  in-transaction after checking dependent views/FKs. DDL runs log `kind='migration'`.
- Media never performs IO here: allocation only (see `media.md`); Stage 4 backfills.

Stdlib-only runtime stands; the waiver path is documented but unspent.

See also: `raw-store.md` · `media.md` · `pipeline.md` (scoped runs, receipts, predicate).
