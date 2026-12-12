# `RawStore` — staged raw layer (engine)

Part of the [ELT set](README.md). Owns the staged-raw tables and the normative load rule.
Takes an **active connection** (the `Pipeline` owns `write_path()`); never publishes alone.

## Tables

- `versions(version_id PK, frozen)` — package-level freeze. `frozen` is the **post-load
  target state**: new rows start `0` on a blank DB, flip to target at the end of the
  package's load transaction (audited). The trigger rejects *any* write to a `frozen=1`
  package's triples — no bypass paths.
- `bindings(table_id, version_id, member, hash_exclude_json)` — PK `(table_id, version_id)`.
- `raw(raw_id, table_id, version_id, source_pk, payload, payload_hash, ingested_at,
  last_batch_id REFERENCES batches)` — `UNIQUE(table_id, version_id, source_pk)`,
  latest-only; index on `(table_id, source_pk)`. Canonical JSON payloads (stdlib decode:
  `csv` with `encoding="utf-8-sig"`, string-verbatim; JSON/NDJSON; spreadsheet sheets need a
  client-supplied decoder). SHA-256 over bytes-minus-`hash_exclude` (volatile columns stored
  verbatim, omitted from the hash only; unknown `hash_exclude` names fail loudly).
- `batches(...)` — `kind ∈ ingest|transform|migration`, one row per mutating run in the
  run's own transaction; `detail` carries overwritten `source_pk`s (+ changed fields) and
  migration inventories (e.g. freeze-collapse removals). Pure no-ops log to file only.

## Source abstraction

```python
class SourcePackage(Protocol):
    version: str; members: list[str]
class TableBinding:
    member: str; pk_rule: Callable[[Mapping], str]  # single key, \x1f-joined composite, or content-derived
    hash_exclude: list[str] = []; corrections: dict = {}; exclusions: list[str] = []
store.ingest(connection, package, bindings: dict[str, TableBinding]) -> BatchReport
```

## Load rule (normative)

```text
for version in registration_order:
    ensure versions row (new = frozen 0)
    for each bound member (unmapped -> FAIL; missing PK column -> FAIL):
        decode rows (stdlib only)
        for row:
            spk = pk_rule(row); null/empty/whitespace spk -> FAIL; dup spk in member -> FAIL
            if versions.frozen = 1: REJECT (trigger; FROZEN_WRITE_REJECTED)
            elif (table, spk) known from any EARLIER version: SKIP (BALLAST_SKIP)
            elif (table, version, spk) exists:
                hash(payload minus hash_exclude) == stored? SKIP identical
                else OVERWRITE (ingested_at/last_batch_id refresh; log spk + fields)
            else INSERT; apply exclusions as final declarative filter
    flip versions.frozen to target; write batch row — same txn
```

Rebuild verification is **logical state equivalence** (canonical sorted row hash), never
byte-exact files. No history beyond latest; no per-row source pointers; no consumer
concepts (no forms, no Drive IDs — ever).

See also: `transform-orchestrator.md` · `pipeline.md` (transaction scope) ·
`logging.md` (codes).
