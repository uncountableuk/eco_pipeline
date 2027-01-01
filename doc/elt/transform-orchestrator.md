# Transform orchestrator (engine)

Part of the [ELT set](README.md). Executes client-declared mappings inside the tableset's
transaction. All registration arrives via `tableset.register_table` /
`table.register_data_source`.

## Registration model (canonical)

```python
@dataclass(frozen=True)
class FieldSpec:
    name: str; type: Literal["int","float","str","bool","date","media_ref"]
    nullable: bool = True; pk: bool = False

@dataclass(frozen=True)
class TableSpec:
    name: str; schema: list[FieldSpec]

@dataclass(frozen=True)
class PackageSpec:   # assembled from table.register_data_source(...) per table
    version: str; frozen: bool; source: FileSource
    binding: TableBinding   # TableBinding defined in raw-store.md
```

## Run semantics (fixed order, one transaction per run)

```python
orch.run(connection, table=None, version=None, pks=None)   # scoped; all-None = all
orch.rebuild_all(connection)                               # ordered full replay
```

Per version, in registration (or `data_source_load_order`) order: read `raw` rows for the
version → per-table `map_fn` over raw dicts → media-name resolution → schema validation →
write. (`transform` never ingests members — `load` does; it reads staged `raw`.)

- `map_fn` receives a `list[dict]` of raw payloads, optionally a second `emit` callback
  (`map_fn(rows)` or `map_fn(rows, emit)` — the factory chooses). Apart from `emit`, the fn
  is pure: no DB, no network (pandas allowed inside). The default callable contract
  stays list-in/list-out; an optional streaming path accepts a returned
  iterator/generator of row dicts or chunks of row dicts, consumed one row at a
  time per `(version, branch)`. Validated rows stage in a SQLite temp table and
  replace the live table transactionally when changed, preserving quarantine,
  orphan and receipt semantics with bounded Python memory.
- `emit(code, level, message, data)` writes to the run's `RunLog`; engine codes are bare,
  client factories use `<PROJECT>_*`.
- `map_fn` may do **whatever the table needs**: 1:1 rows, filtered subsets, fan-outs,
  aggregations. There is no 1:1 raw→standard enforcement; filtering and retirements are
  client factory logic, traceable through versioned client code. Frozen-record corrections
  are declarative engine input via `CorrectionSet` (below), never raw mutations.
- **Audited frozen corrections:** `Table.register_data_source(...,
  corrections=CorrectionSet([...]), frozen=True)` accepts `PatchRecord(source_pk, patches,
  reason, allow_new_keys=False)` and `DropRecord(source_pk, reason)`. A non-empty
  `CorrectionSet` on `frozen=False` raises `ValueError` ("live sources must be corrected
  upstream at source, not via frozen code patches"). After querying the staged raw slice,
  every declared `source_pk` must exist there (`CorrectionTargetMissingError` otherwise).
  Drops omit the input from `map_fn`; patches overlay a deserialized copy (unknown raw keys
  rejected unless `allow_new_keys=True`). Each applied action emits
  `RECORD_CORRECTION_APPLIED (INFO)` with table/version/source_pk/action/reason; the
  transform receipt detail includes `"corrections": <count>`. Because output comparison
  drives receipts, a changed `CorrectionSet` updates the standard table and writes a
  transform receipt even with zero new ingest batches.
- `__source_pk__` is injected into every input dict and **should** be preserved on outputs
  it derives from (lineage + error attribution). Where a mapping legitimately drops it,
  errors cite the input ordinal instead. It is stripped before writing in all cases.
- Media names resolve to pending `media_index` PKs (allocate-or-lookup by name, local DB op,
  zero network; `None`/blank → `NULL`). The row's `media_date_field` (when the table
  declares one) is captured as `media_index.captured_at` for age-based backfill gating.
- **Validation then write:** columns, types, nullability, PK uniqueness (multiple
  `FieldSpec(pk=True)` → table-level `PRIMARY KEY`). **Full-table runs** do a table-scoped
  full replace (`DELETE` all rows + `INSERT` every version's rows in registration order —
  fast and atomic at our scale). **Scoped runs** (`version=…`, `pks=…` as an *input*-row
  filter) are `INSERT OR REPLACE` upserts by target PK for local inspection only — they
  never delete unmapped rows. Violations fail the run with version + PK (or ordinal) —
  unless the source opted into `on_error="quarantine"`: then the bad
  row lands in `raw_quarantine` with the staged payload, `TRANSFORM_VALIDATION_FAILED`
  and a `QUARANTINE_ROW` count while valid rows proceed. Mapping crashes (`map_fn`
  raising) always fail loudly — quarantine covers bad values, never broken code.
- **Receipt rule:** the orchestrator computes a streaming row-by-row SHA-256
  digest over the canonical row representation of the new state and the existing
  standard table. It writes a `transform` receipt when a newer ingest was
  reconciled **or** the rows changed (code/mapping/config/correction edits with
  no new ingest); only true no-ops (nothing newer, identical output) skip. A
  newly created table that projects zero rows gets one initial 0-row
  `transform` receipt; subsequent 0-row runs skip. A schema evolution inside
  `transform()` writes **both** a `kind='migration'` receipt and a
  `kind='transform'` receipt in the same transaction.
- **Stale quarantine cleanup:** during `run_table_transform`, `TRANSFORM_VALIDATION_FAILED`
  quarantine rows for the processed slice whose `source_pk` is no longer in `raw` or passed
  validation on this run are deleted (NULL-source_pk rows and keys still failing are kept).
- Schema evolution trigger: compare the registered `TableSpec` against the live table's
  normalized signature — `PRAGMA table_info` reduced to `{name: (type, notnull, pk)}` plus
  the `PRAGMA foreign_key_list` set, **ignoring column ordinal position**. Any other
  difference (added/removed column, type, nullability, PK or `media_ref` target change)
  triggers a `<table>__new` build, full validation, and atomic `DROP` + `RENAME` swap
  in-transaction with `PRAGMA defer_foreign_keys = ON`, followed by `PRAGMA foreign_key_check`
  before commit (violations fail loudly). Views are first-class: clients declare SQL views
  in `TableSet.register_view(name, sql)`; the orchestrator `DROP`s them before any table
  swap and recreates them afterwards in the same transaction (instead of failing on their
  existence). Unregistered dependent objects still fail loudly (`TRANSFORM_VALIDATION_FAILED`).
  DDL runs log `kind='migration'`.
- Mapping version = client code commit on every batch row. No per-row history is kept.

## FieldSpec → SQLite & Python validation contract

| `type` | SQLite | Accepted `map_fn` output | Notes |
|---|---|---|---|
| `int` | `INTEGER` | `int`, strictly rejecting `bool` | `isinstance(v,int) and not isinstance(v,bool)` |
| `float` | `REAL` | `float` or `int` (no `bool`/`NaN`/`Inf`) | stored as `float` |
| `str` | `TEXT` | `str` | verbatim |
| `bool` | `INTEGER` | `bool` | stored `0`/`1` |
| `date` | `TEXT` | `datetime.date` or ISO `YYYY-MM-DD` | normalised to `YYYY-MM-DD` |
| `datetime` | `TEXT` | tz-aware `datetime` or ISO-8601 | normalised to UTC `YYYY-MM-DDTHH:MM:SS+00:00` |
| `json` | `TEXT` | `dict`/`list` or canonical JSON `str` | stored canonical; queryable via `json_extract` |
| `media_ref` | `INTEGER REFERENCES media_index(media_id)` | `str` filename or `None`/blank | blank → `NULL`; else allocated PK |

`FieldSpec.fk = (table, column)` stays logical (no `REFERENCES` in DDL — a hard
database FK would raise `IntegrityError` before the `on_orphan` policy runs).
Parents build first (topological table order); each child row with a non-NULL
FK value is checked against the parent's standard table in the same transaction
(`fail` / `quarantine` / `drop`, default `fail`; no auto-cascade in v1).
Full-table runs replace; scoped runs upsert by target PK. Additive schema drift
with `on_schema_drift="migrate"` (or legacy `evolve=True`) swaps via
`<table>__new` with a `migration` receipt; `"recreate"` drops and recreates
explicitly disposable non-published tables, and default `"fail"` raises.
(Deferred: native `geometry` — WKT/GeoJSON/GeoPackage support beyond GeoJSON
stored in `json` columns is recorded future work, not v1.)

Stdlib-only runtime stands; the waiver path is documented but unspent.

See also: `raw-store.md` (`TableBinding`, load rule) · `media.md` (allocation/backfill) ·
`pipeline.md` (scoped runs, receipts, predicate).
