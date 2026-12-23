# `RawStore` — staged raw layer (engine)

Part of the [ELT set](README.md). Owns the staged-raw tables and the normative load rule.
Takes an **active connection** (the `Pipeline` owns `write_path()`); never publishes alone.

## Canonical DDL — main database (implementation must match)

```sql
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS versions (
    table_id      TEXT NOT NULL,
    version_id    TEXT NOT NULL,
    branch_id     TEXT NOT NULL DEFAULT '',
    frozen        INTEGER NOT NULL DEFAULT 0 CHECK (frozen IN (0, 1)),
    frozen_at     TEXT,
    PRIMARY KEY (table_id, version_id, branch_id)   -- per-table freeze lifecycles:
                                 -- the same version string may be frozen for
                                 -- surveys, live for quadrats; branches share it
);

CREATE TABLE IF NOT EXISTS bindings (
    table_id          TEXT NOT NULL,
    version_id        TEXT NOT NULL,
    branch_id         TEXT NOT NULL DEFAULT '',   -- REFERENCES versions triple; kept
                                     -- unenforced so bindings can be upserted before versions rows exist
    member            TEXT NOT NULL,
    hash_exclude_json TEXT NOT NULL DEFAULT '[]',
    merge_policy      TEXT NOT NULL DEFAULT 'first_version_wins'
                      CHECK (merge_policy IN ('first_version_wins','latest_version_wins','append_only')),
    on_error          TEXT NOT NULL DEFAULT 'fail' CHECK (on_error IN ('fail','quarantine')),
    on_orphan         TEXT NOT NULL DEFAULT 'fail' CHECK (on_orphan IN ('fail','quarantine','drop')),
    PRIMARY KEY (table_id, version_id, branch_id)
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    kind        TEXT NOT NULL CHECK (kind IN ('ingest','transform','migration','media')),
    ok          INTEGER NOT NULL CHECK (ok IN (0, 1)),
    code_commit TEXT,
    started_at  TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}'
);

-- Per-table receipts: scoped runs are tracked per table (the consumable predicate needs this)
CREATE TABLE IF NOT EXISTS batch_tables (
    batch_id  INTEGER NOT NULL REFERENCES batches(batch_id) ON DELETE CASCADE,
    table_id  TEXT NOT NULL,
    PRIMARY KEY (batch_id, table_id)
);

CREATE TABLE IF NOT EXISTS raw (
    raw_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    table_id       TEXT NOT NULL,
    version_id     TEXT NOT NULL,
    branch_id      TEXT NOT NULL DEFAULT '',  -- pairs with (table_id, version_id)
                                 -- against versions(table_id, version_id, branch_id);
                                 -- kept unenforced (upserted before versions rows exist)
    source_pk      TEXT NOT NULL,
    payload        TEXT NOT NULL,   -- canonical JSON: sort_keys, compact separators, UTF-8
    payload_hash   TEXT NOT NULL,   -- SHA-256 hex over payload minus hash_exclude
    ingested_at    TEXT NOT NULL,   -- UTC ISO-8601 from the injected Clock
    last_batch_id  INTEGER NOT NULL REFERENCES batches(batch_id),
    UNIQUE (table_id, version_id, branch_id, source_pk, last_batch_id)
                               -- widened business key; Python enforces latest-only
                               -- for first/latest_version_wins (hash-gated overwrite
                               -- in place, never a second row); append_only
                               -- inserts new rows, latest = max(ingested_at)
);
CREATE INDEX IF NOT EXISTS idx_raw_table_spk ON raw (table_id, source_pk);

CREATE TABLE IF NOT EXISTS raw_quarantine (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id      INTEGER NOT NULL REFERENCES batches(batch_id),
    table_id      TEXT NOT NULL,
    version_id    TEXT NOT NULL,
    branch_id     TEXT NOT NULL DEFAULT '',
    source_pk     TEXT,
    payload       TEXT NOT NULL,          -- verbatim offending row
    error_code    TEXT NOT NULL,
    error_detail  TEXT NOT NULL,
    quarantined_at TEXT NOT NULL
);
-- Opt-in dead-letter store (on_error='quarantine'): audited, countable, reprocessable.
-- Never silent: every quarantined row logs QUARANTINE_ROW (WARN) with batch + table + count.

-- Freeze enforcement: three triggers, no bypass paths (unfreeze goes through versions + audit)
CREATE TRIGGER IF NOT EXISTS trg_raw_no_insert_frozen BEFORE INSERT ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = NEW.table_id AND version_id = NEW.version_id AND branch_id = NEW.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot insert into frozen version'); END;
CREATE TRIGGER IF NOT EXISTS trg_raw_no_update_frozen BEFORE UPDATE ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = OLD.table_id AND version_id = OLD.version_id AND branch_id = OLD.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot update frozen version'); END;
CREATE TRIGGER IF NOT EXISTS trg_raw_no_delete_frozen BEFORE DELETE ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = OLD.table_id AND version_id = OLD.version_id AND branch_id = OLD.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot delete from frozen version'); END;
```

## Protocols (canonical)

```python
class LiveFileSource(FileSource):   # fetch-rule evaluation shared by zips, CSVs, JSON, ...
    fetch_rule: Literal["never", "always", "one_per_day"] = "one_per_day"
    def ensure_fresh(self, dest_dir: Path) -> Path: ...  # concrete
    @abstractmethod
    def fetch_new(self, dest_path: Path) -> Path: ...    # transport-specific

class LiveSourceAdapter(Protocol):   # Epicollect-style dated-pull providers (client-side)
    def get_zip(self, dest_path: Path) -> Path: ...

@dataclass(frozen=True)
class TableBinding:   # one source's contract against one table (no corrections/exclusions:
    source: FileSource     # ZippedCSV | CSVFile | JSONFile — exposes load_records()
    pk_rule: Callable[[Mapping], str]   # single key; \x1f-joined composite (never bare
                                        # concatenation); or content-derived
    map_fn: Callable[[list[dict]], list[dict]]   # owned by the orchestrator contract;
                                        # see tables.md for the optional emit variant
    hash_exclude: list[str] = field(default_factory=list)  # stored verbatim, omitted from hash only;
                                                           # unknown names fail loudly
    decoder: Callable[[Any], list[dict]] | None = None  # optional, non-CSV/JSON members
```
(`exclusions` stay client `map_fn` logic; frozen-record `corrections` are a declarative
engine seam on `Table.register_data_source` — see `transform-orchestrator.md`.
`pk_rule`/`map_fn`/`hash_exclude` arrive per data-source registration; see `tables.md`.)

@dataclass(frozen=True)
class BatchReport:
    batch_id: int | None      # None for pure no-ops
    kind: str                 # ingest | transform | migration | media (standalone backfill)
    tables_affected: list[str]   # [] for media-only receipts (never satisfies the predicate)
    inserted: int = 0; updated: int = 0
    skipped_ballast: int = 0; skipped_identical: int = 0; rejected_frozen: int = 0
    deleted: int = 0          # live-mirror pruned raw rows
```

Built-in decoders: CSV/TSV (`csv`, `encoding="utf-8-sig"`, string-verbatim) and JSON/NDJSON.
Spreadsheet sheets need a client-supplied `decoder` or pre-conversion.

## Load rule (normative)

```text
for table in scope: for version in table order (registration, or data_source_load_order):
    ensure versions row (table, version) (new rows start frozen=0; targets are per-table)
    if version missing from registration but present for this table: FAIL the run
        (append-only history — omitting a registered version is never silent)
    if versions.frozen = 1: SKIP whole package (log HASH_IDENTICAL_SKIP, reason=already_frozen)
    upsert bindings row from registration (member, hash_exclude, merge_policy, on_error):
        drift on a frozen (table, version) -> FAIL (frozen contracts can't change silently)
    live mirror (frozen=False, merge_policy != "append_only", slice not frozen):
        delete prior raw_quarantine rows for this slice where
            error_code != 'TRANSFORM_VALIDATION_FAILED'
    stream + decode rows (stdlib only; FileSource may yield lazily; loader batches
        executemany ~5k rows per txn chunk — never materializes millions of rows)
    for row:
        spk = pk_rule(row); null/empty/whitespace -> FAIL (or QUARANTINE if on_error=quarantine,
            writing raw_quarantine + QUARANTINE_ROW count); dup spk in member -> FAIL
        elif known from any EARLIER registered version of THIS table:
            merge_policy = first_version_wins -> SKIP (BALLAST_SKIP, INFO)      # engine default
            merge_policy = latest_version_wins -> treat as same-triple update below
            merge_policy = append_only -> INSERT (new row; is_latest = max(ingested_at))
        elif (table, version, spk) exists:
            hash(canonical payload minus hash_exclude) == stored? SKIP identical
            else OVERWRITE (ingested_at/last_batch_id refresh; log spk + changed fields)
        else INSERT
    live mirror only:
        ordinal == 0 AND existing raw rows > 0 AND allow_empty=False ->
            EmptyLiveSourceError (RUN_FAILED; transaction rolls back)
            (ordinal counts yielded records, so an all-quarantined null-PK stream does not trip it)
        prune raw rows in this slice whose source_pk is not in seen_pks
            (large seen_pks staged in TEMP table _seen_pks to respect bind limits)
        if rows were pruned: treat run as mutating; include deleted + deleted_pks in
            batches.detail_json; emit RAW_MIRROR_PRUNED (INFO); set BatchReport.deleted
    flip versions.frozen to its target (1) in the same txn; write batch + batch_tables rows
```

Live mirrors clean resolved/deleted ingest-stage quarantine automatically before each
stream; stale `TRANSFORM_VALIDATION_FAILED` quarantine rows are pruned by the orchestrator
(see `transform-orchestrator.md`). Pass `allow_empty=True` on a data source to opt into
pruning an empty upstream export.

Severity triad (when each fires):
- `BALLAST_SKIP` at INFO: routine, expected — cross-version
  ballast and already-frozen package skips on every normal run.
- `FROZEN_WRITE_REJECTED` at WARN: a Python-level guarded attempt (loader hitting a frozen
  triple) that was caught and counted without killing the run.
- Trigger `ABORT`: the hard backstop — only reachable by bypassing the loader (raw SQL,
  a bug). It rolls the transaction back and the run fails with `RUN_FAILED` (ERROR).

Notes: the store stages source rows verbatim — filtering and retirements are client
`map_fn` logic (traceable through versioned client code); frozen-record corrections are
audited `CorrectionSet` declarations applied by the orchestrator without mutating `raw`;
frozen `raw` is never mutated and replays stay deterministic.
Failed runs write **no** batch row (the transaction rolls back; `ok` stays `1` on every
written row and exists for forward-compat — the predicate counts `ok=1`). The durable
failure record is `RUN_FAILED` in the run's JSONL, which is what the AI reads. Rebuild
verification is logical state equivalence (canonical sorted row hash), never byte-exact files.

See also: `transform-orchestrator.md` (mapping, `__source_pk__`) ·
`pipeline.md` (transaction scope, predicate, helpers) · `logging.md` (codes).
