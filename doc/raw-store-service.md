# Raw-store service (engine side)

First draft — for iteration in `eco#7`. Generic, stdlib-only service; GG bindings
(inner-file maps, Epicollect adapters, version schemes) stay in glorious-grasslands#27.

## Responsibility

Own the staged-raw layer for any project: version registry, canonical payloads, frozen
enforcement, idempotent upserts, batch audit rows — on top of `SQLiteReleaseAdapter`
storage (its `read_path()`/`write_path()` context managers supply sync, lineage and
publishing; this service never reimplements them).

## Model

- `versions(table_id, version_id, frozen)` — PK `(table_id, version_id)`. Opaque version
  strings. Audited freeze/unfreeze writes a `batches(kind='migration')` row.
- `raw(raw_id, table_id, version_id, source_pk, payload, payload_hash, ingested_at)` —
  `UNIQUE(table_id, version_id, source_pk)`; latest-only; canonical JSON payloads with
  SHA-256 gating; trigger rejects writes to frozen triples; index on `(table_id, source_pk)`
  for the known-from-frozen skip.
- `batches(..., kind ∈ ingest|transform|migration)` — one row per mutating run, same-transaction
  commit; no-op runs excluded (no hash churn); future `prune()`.

## Source abstraction (pseudocode — the contract)

```python
class SourcePackage(Protocol):   # e.g. a zip, a dated API pull shaped as one
    version: str                 # opaque; client-owned
    members: list[str]           # inner names (CSVs, sheets, ...)
    read(member) -> bytes

class TableBinding:              # client declares, per version
    table: str; member: str      # inner-file -> table
    pk_rule: Callable[[Mapping], str]
    frozen: bool

store.ingest(package, bindings: list[TableBinding]) -> BatchReport
```

The engine inspects members, decodes rows, canonicalises payloads, and applies the normative
load rule (ordered versions; frozen reject; known-from-frozen skip + count; hash-gated
upsert; atomic commit with batch row). `pk_rule` may be key, composite, or content-derived;
identity consequences (new identity on PK-field correction; stale-row retirement via delete
API) are documented, not prevented.

## Guarantees / non-guarantees

- Every ingest is idempotent and replayable; rebuild-from-retained-packages is byte-exact.
- History beyond latest is *not* kept (by GG decision; the service simply never needed it —
  a future consumer wanting chains would extend, not fork).
- No consumer concepts in this module: no forms, no Drive IDs, no surveys. Ever.
