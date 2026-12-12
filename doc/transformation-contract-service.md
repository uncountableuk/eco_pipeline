# Transformation-orchestrator service (engine side)

Draft 2 — revised per architectural review (unified package registration, swap migration,
media-name resolution, connection-injected). For iteration in `eco#7`. GG bindings:
`transformation-contract.md` on #27.

## Registration (pseudocode — the contract; package-first, order significant)

```python
t = TableSpec(name, schema: list[FieldSpec])  # FieldSpec(name, type, nullable, pk);
                                              # type in {int,float,str,bool,date,media_ref}
                                              # (media_ref: filename pre-resolution, int FK after)
p = PackageSpec(version, frozen_target, source, tables: dict[str, TableBinding])
# TableBinding(member, pk_rule, map_fn, corrections={}, exclusions=[],
#              hash_exclude=[]) — map_fn: (list[dict]) -> (list[dict]), pure
orch.register_table(t); orch.register_package(p)
```

## Run semantics

```python
orch.run(connection, table=None, version=None, pks=None)  # scoped re-run; all-None = all
orch.rebuild_all(connection)                              # ordered full replay
```

- The orchestrator takes a **connection** (Pipeline owns `write_path()`); one transaction
  per run covers raw upserts + standard writes + `batches` rows.
- Per version, in order: ingest package members → per-table `map_fn` over raw dicts
  (media columns carry source **filenames**) → `corrections` applied (unknown PK fails the
  run) → media names resolved to pending `media_index` PKs (allocate-or-lookup, local DB
  op, zero network; `None`/blank → `NULL`) → schema validation (corrected values
  validate) → write standard rows. Any violation fails the run with version + PK attached.
- Schema evolution: build `<table>__new`, validate all rows, atomic `DROP` + `RENAME` swap
  in-transaction after checking dependent views/FKs; failures raise. DDL runs log
  `batches(kind='migration')`.
- Mapping version = client code commit on every batch row. No per-row history is kept.

## Dependencies (locked posture)

Stdlib-only runtime stands; the waiver path (D17-amended) is documented but unspent — this
contract needs nothing heavier. If a future consumer proves otherwise, the waiver decision
is recorded on that consumer's issue, not here.
