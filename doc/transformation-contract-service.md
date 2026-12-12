# Transformation-orchestrator service (engine side)

First draft — for iteration in `eco#7`. The generic half of the GG transform contract
(`transformation-contract.md` on #27 binds tables and mappings).

## Registration (pseudocode — the contract)

```python
t = TableSpec(name, schema: list[FieldSpec])     # FieldSpec(name, type, nullable, pk) — plain data
v = VersionSpec(version, frozen, source, pk_rule, map_fn, bindings, corrections={})
orch.register_table(t); orch.register_version(table, v)   # order significant
```

- `source`: `FrozenPath` or `LiveAdapter` (yields the dated latest package). Engine never
  names schemes; GG supplies zip paths and Epicollect adapters.
- `map_fn: (list[dict]) -> list[dict]` — version-scoped latest raw rows in, standard rows
  out. Pure: no DB handles. May use anything importable internally (pandas is the client's
  business, invisible here).
- `corrections: {source_pk: {field: value}}` applied post-mapping, each application logged
  (`CORRECTION_APPLIED`). Versioned with client code by construction.

## Run semantics

```python
orch.transform(table=None, version=None, pks=None)  # scoped re-run; all-None = everything
orch.rebuild_all()                                   # ordered full replay
```

- Validation of every returned row against `TableSpec` (columns, types, nullability, PK
  uniqueness); violation fails the run with `TRANSFORM_VALIDATION_FAILED` (+ version + PK).
- Schema evolution: column-set change across registered versions → drop + recreate, running
  every version's mapping with client-supplied defaults for missing raw. Failures raise to
  the client. (DDL runs log `batches(kind='migration')`.)
- Transaction: raw upserts + standard writes + batch rows in one transaction per run
  (atomic handoff; single-file assumption is the client's topology — the orchestrator takes
  a connection, not a filename).
- Mapping version = client code commit on every batch row. No per-row history is kept
  (latest-only is a client-visible behaviour the engine simply implements).

## Dependencies (locked posture)

Stdlib-only runtime stands; the waiver path (D17-amended) is documented but unspent — this
contract needs nothing heavier. If a future consumer proves otherwise, the waiver decision
is recorded on that consumer's issue, not here.
