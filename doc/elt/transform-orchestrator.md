# Transform orchestrator (engine)

Part of the [ELT set](README.md). Runs client-declared mappings inside the pipeline's
transaction. All registration arrives via `pipe.register_table` / `pipe.register_package`.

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
class PackageSpec:   # assembled by the Pipeline from register_package(...)
    version: str; frozen_target: bool; source: str | LiveSourceAdapter
    tables: dict[str, TableBinding]   # TableBinding defined in raw-store.md
```

## Run semantics (fixed order, one transaction per run)

```python
orch.run(connection, table=None, version=None, pks=None)   # scoped; all-None = all
orch.rebuild_all(connection)                               # ordered full replay
```

Per version, in registration order: ingest members → **filter `exclusions`** (pre-mapping,
so frozen `raw` is never touched and exclusions stay reversible) → per-table `map_fn` over
raw dicts → `corrections` → media-name resolution → schema validation → write:

- `map_fn` receives each raw payload dict with an injected `"__source_pk__"` key and **must
  preserve it** on every output dict. Output media columns carry source **filenames**.
- `corrections` match on `"__source_pk__"` (unknown PK fails the run with
  `TRANSFORM_VALIDATION_FAILED`; applied corrections log `CORRECTION_APPLIED`).
- Media names resolve to pending `media_index` PKs (allocate-or-lookup by name, local DB op,
  zero network; `None`/blank → `NULL`).
- **Validation then write:** columns, types, nullability, PK uniqueness; `map_fn` outputs are
  `__source_pk__`-stripped before writing. **Full-table runs** (no scope, or whole-table
  scope) do a table-scoped full replace (`DELETE` all rows + `INSERT` every version's rows
  in registration order — fast and atomic at our scale, and newly added `exclusions` take
  effect with no residue). **Scoped dev/diagnostic runs** (`version=…`/`pks=…`) are
  `INSERT OR REPLACE` upserts by target PK for local inspection only — they never delete
  unmapped rows. Violations fail the run with version + PK attached.
- Schema evolution: build `<table>__new`, validate all rows, atomic `DROP` + `RENAME` swap
  in-transaction. If dependent views or incoming FKs exist on the table being swapped, fail
  loudly (`TRANSFORM_VALIDATION_FAILED`) instead of rewriting them — fragile view surgery in
  stdlib is out of scope. DDL runs log `kind='migration'`.
- Mapping version = client code commit on every batch row. No per-row history is kept.

## FieldSpec → SQLite & Python validation contract

| `type` | SQLite | Accepted `map_fn` output | Notes |
|---|---|---|---|
| `int` | `INTEGER` | `int`, strictly rejecting `bool` | `isinstance(v,int) and not isinstance(v,bool)` |
| `float` | `REAL` | `float` or `int` (no `bool`/`NaN`/`Inf`) | stored as `float` |
| `str` | `TEXT` | `str` | verbatim |
| `bool` | `INTEGER` | `bool` | stored `0`/`1` |
| `date` | `TEXT` | `datetime.date` or ISO `YYYY-MM-DD` | normalised to `YYYY-MM-DD` |
| `media_ref` | `INTEGER REFERENCES media_index(media_id)` | `str` filename or `None`/blank | blank → `NULL`; else allocated PK |

Stdlib-only runtime stands; the waiver path is documented but unspent.

See also: `raw-store.md` (`TableBinding`, load rule) · `media.md` (allocation/backfill) ·
`pipeline.md` (scoped runs, receipts, predicate).
