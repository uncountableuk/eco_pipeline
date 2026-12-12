# Raw-store service (engine side)

Draft 2 — revised per architectural review (connection-injected, package-first, stdlib
decoders, declarative exclusions). For iteration in `eco#7`. GG bindings: #27
(`raw-data-table.md`).

## Responsibility

Own the staged-raw layer for any project: version registry, canonical payloads, frozen
enforcement, idempotent upserts, batch audit rows — on top of `SQLiteReleaseAdapter`
storage. The service takes an **active connection**; the top-level `Pipeline` owns
`write_path()` (one publish per `run_all()`). `RawStore` never opens its own
release-adapter scope — owning one would publish `raw`-new/standard-stale mid-pipeline,
breaking the atomic handoff.

## Model

- `versions(version_id PK, frozen)` — package-level freeze. Opaque strings; audited
  freeze/unfreeze writes `batches(kind='migration')`.
- `bindings(table_id, version_id, member, hash_exclude_json)` — PK `(table_id, version_id)`.
- `raw(raw_id, table_id, version_id, source_pk, payload, payload_hash, ingested_at,
  last_batch_id REFERENCES batches)` — `UNIQUE(table_id, version_id, source_pk)`,
  latest-only; index on `(table_id, source_pk)`.
- `batches(...)` — one row per mutating run, same-transaction commit; no-op runs excluded.

## Source abstraction (pseudocode — the contract)

```python
class SourcePackage(Protocol):   # e.g. a zip, a dated API pull shaped as one
    version: str                 # opaque; client-owned
    members: list[str]           # inner names

class TableBinding:              # per table, inside the package registration
    table: str; member: str
    pk_rule: Callable[[Mapping], str]   # single key, composite (normalised strings joined
                                        # with \x1f, hashed — never bare concatenation),
                                        # or content-derived
    hash_exclude: list[str] = []  # volatile columns: stored verbatim, omitted from hash only;
                                  # unknown names fail loudly
    corrections: dict = {}       # consumed by the orchestrator, not the store
    exclusions: list[str] = []   # retired source_pks, declarative

store.ingest(connection, package, bindings: dict[str, TableBinding]) -> BatchReport
```

Engine rules: built-in decoders limited to stdlib formats (CSV/TSV via `csv` with
`encoding="utf-8-sig"`, string-verbatim; JSON/NDJSON) — spreadsheet sheets need a
client-supplied decoder callable or pre-conversion. Canonical JSON payloads, SHA-256 over
bytes-minus-`hash_exclude`. Load rule (ordered versions; frozen reject; known-from-any-earlier-version
skip + count; hash-gated upsert with overwritten-PK + changed-field logging; fail the run
on missing PK column in header, null/empty/whitespace `source_pk`, duplicate `source_pk`
within one member, or unmapped member; `exclusions` applied as a final
declarative filter). Initial hydration: new `versions` rows start `frozen=0`, flip to target
at end of the package's load transaction — the frozen trigger needs no bypass.

## Guarantees / non-guarantees

- Every ingest idempotent and replayable; rebuilds verified by logical state equivalence.
- No history beyond latest; no per-row `source_ref` (batch-level `last_batch_id` instead).
- No consumer concepts: no forms, no Drive IDs, no surveys. Ever.
