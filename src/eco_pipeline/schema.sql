-- Canonical DDL (engine) — implementation must match doc/elt/raw-store.md + media.md.
--
-- Two sections, split on the marker lines below:
--   main    — applied to every tableset database by rawstore.ensure_schema()
--   archive — applied per media archive database by the media module (Phase 5)
--
-- Per-table freeze lifecycles: the same version string may be frozen for
-- one table and live for another, hence versions PK
-- (table_id, version_id, branch_id) and the three triggers matching all
-- three columns. Branches (Slice 2.5) share a version string: one zip may
-- fan into several CSV members (e.g. lcg/lm quadrats), each an independent
-- stream with its own ballast, frozen flag, and binding.
--
-- Raw business key: UNIQUE (table_id, version_id, branch_id, source_pk,
-- last_batch_id). SQLite cannot conditionally widen the key per merge
-- policy, so the DDL carries the widened key and Python enforces
-- latest-only for first_version_wins / latest_version_wins (hash-gated
-- overwrite in place, never a second row); append_only inserts new rows
-- and reads latest as max(ingested_at), computed not stored.

-- -- section: main --

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS versions (
    table_id      TEXT NOT NULL,
    version_id    TEXT NOT NULL,
    branch_id     TEXT NOT NULL DEFAULT '',
    frozen        INTEGER NOT NULL DEFAULT 0 CHECK (frozen IN (0, 1)),
    frozen_at     TEXT,
    PRIMARY KEY (table_id, version_id, branch_id)
);

CREATE TABLE IF NOT EXISTS bindings (
    table_id          TEXT NOT NULL,
    version_id        TEXT NOT NULL,
    branch_id         TEXT NOT NULL DEFAULT '',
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
    kind        TEXT NOT NULL CHECK (kind IN ('ingest','transform','migration','media','freeze')),
    ok          INTEGER NOT NULL CHECK (ok IN (0, 1)),
    code_commit TEXT,
    started_at  TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS batch_tables (
    batch_id  INTEGER NOT NULL REFERENCES batches(batch_id) ON DELETE CASCADE,
    table_id  TEXT NOT NULL,
    PRIMARY KEY (batch_id, table_id)
);

CREATE TABLE IF NOT EXISTS raw (
    raw_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    table_id       TEXT NOT NULL,
    version_id     TEXT NOT NULL,
    branch_id      TEXT NOT NULL DEFAULT '',
    source_pk      TEXT NOT NULL,
    payload        TEXT NOT NULL,
    payload_hash   TEXT NOT NULL,
    ingested_at    TEXT NOT NULL,
    last_batch_id  INTEGER NOT NULL REFERENCES batches(batch_id),
    UNIQUE (table_id, version_id, branch_id, source_pk, last_batch_id)
);
CREATE INDEX IF NOT EXISTS idx_raw_table_spk ON raw (table_id, source_pk);

CREATE TABLE IF NOT EXISTS raw_quarantine (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id      INTEGER NOT NULL REFERENCES batches(batch_id),
    table_id      TEXT NOT NULL,
    version_id    TEXT NOT NULL,
    branch_id     TEXT NOT NULL DEFAULT '',
    source_pk     TEXT,
    payload       TEXT NOT NULL,
    error_code    TEXT NOT NULL,
    error_detail  TEXT NOT NULL,
    quarantined_at TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_raw_no_insert_frozen BEFORE INSERT ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = NEW.table_id AND version_id = NEW.version_id AND branch_id = NEW.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot insert into frozen version'); END;
CREATE TRIGGER IF NOT EXISTS trg_raw_no_update_frozen BEFORE UPDATE ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = OLD.table_id AND version_id = OLD.version_id AND branch_id = OLD.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot update frozen version'); END;
CREATE TRIGGER IF NOT EXISTS trg_raw_no_delete_frozen BEFORE DELETE ON raw
WHEN (SELECT frozen FROM versions WHERE table_id = OLD.table_id AND version_id = OLD.version_id AND branch_id = OLD.branch_id) = 1
BEGIN SELECT RAISE(ABORT, 'FROZEN_WRITE_REJECTED: cannot delete from frozen version'); END;

CREATE TABLE IF NOT EXISTS media_placeholders (
    sha256        TEXT PRIMARY KEY,
    filename      TEXT NOT NULL,
    is_default    INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    blob          BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS media_index (
    media_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL UNIQUE,
    status          TEXT NOT NULL CHECK (status IN ('pending','present','placeholder','missing')),
    archive_name    TEXT,
    blob_hash       TEXT,
    last_attempt_at TEXT,
    -- captured_at is fully derived (re-allocated from survey rows on replay):
    -- media schema changes deliberately have NO migration; wipe the tableset
    -- DB and replay (see runbook rollback) instead of ALTER machinery.
    captured_at     TEXT
);

-- -- section: archive --

CREATE TABLE IF NOT EXISTS blobs (
    blob_hash  TEXT PRIMARY KEY,
    data       BLOB NOT NULL,
    stored_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blob_names (
    name       TEXT PRIMARY KEY,
    blob_hash  TEXT NOT NULL REFERENCES blobs(blob_hash)
);
