# `Media` — index, archives, placeholders (engine)

Part of the [ELT set](README.md). Generic blob management with size-rolling archives and a
central index. Read side is reachable as `pipe.media`; backfill runs as a pipeline stage.

## Canonical DDL (implementation must match)

```sql
-- Reference placeholders, stored ONCE (flagged, hash-keyed; additive on change)
CREATE TABLE IF NOT EXISTS media_placeholders (
    sha256        TEXT PRIMARY KEY,
    filename      TEXT NOT NULL,
    is_default    INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    blob          BLOB NOT NULL
);

-- Central index: the single source of truth for blob location (readers never scan archives)
CREATE TABLE IF NOT EXISTS media_index (
    media_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL UNIQUE,   -- source filename
    status          TEXT NOT NULL CHECK (status IN ('pending','present','placeholder','missing')),
    archive_name    TEXT,                   -- e.g. 'media_current.sqlite' / 'media_0001.sqlite'
    blob_hash       TEXT,                   -- SHA-256 hex (archive blob or placeholder ref)
    last_attempt_at TEXT
);

-- Inside each archive (media_current.sqlite, media_000N.sqlite):
CREATE TABLE IF NOT EXISTS blobs (
    blob_hash  TEXT PRIMARY KEY,   -- SHA-256 hex
    data       BLOB NOT NULL,
    stored_at  TEXT NOT NULL
);
```

## Model

- **Archives:** one open `media_current.sqlite`; when it exceeds `max_archive_bytes`
  (default 1 GB, set at `Media` init) it is sealed (immutable, published once) and a new
  current opens. No calendar sharding, no migration/`VACUUM`. Each archive publishes through
  its own `ReleaseAdapter` handle; reads route **directly to the archive named in
  `media_index`** (no blanket `ATTACH`; `ATTACH` views stay available for ad-hoc work
  within the 10-database limit).
- **Scratch:** a local ephemeral directory (outside the synced tree) used during download
  only. The archives *are* the durable blob store — no synced blob cache anywhere.

## Flows (canonical)

```python
media.allocate_pending(names)        # transform-time; same txn; local DB op only
media.backfill(names=None)           # Stage 4; own transactions; see publish rule below
result: MediaResult = media.serve(ref)   # MediaResult(data, status, is_placeholder, name)
media.retry(names=None)              # client-paced re-request of missing/placeholder
```

- `backfill(name)`: blank → standard `NULL`, no index row. Else check archives (rebuild
  re-attach) → scratch → download via the client's `MediaSourceAdapter`
  (`download(name, dest) -> bool`; `False` = 404/missing). SHA-256 against the registered
  placeholder set: placeholder hit writes a **flag-only** entry (no blob); real bytes go to
  the current archive + index entry (`present`). Failures record `missing` + attempt
  timestamp and log `MEDIA_MISSING (WARN)` — they **do not fail the run**.
- **Publish rule:** `backfill_media()` runs **after** the tabular DB publishes. Index updates
  land in the main DB and are re-published through the same mechanism (archives publish
  independently); a standalone later backfill writes its own `kind='transform'` receipt row
  (`tables_affected=[]`, `detail={backfill_only: true}`). Reports always work against a
  published DB: `pending` serves the registered default (that's the designed fallback).
- `serve` returns a result object — never return-and-raise. Callers log
  `MEDIA_PLACEHOLDER_SUBSTITUTED` when `is_placeholder=True`. `retry` covers `missing` and
  `placeholder` (the uploader may have caught up); cadence is the client's policy.

## Configuration (via `pipe.configure_media`)

`source_adapter` (client `MediaSourceAdapter`), `placeholders_dir` + `default_placeholder`
(both relative to `project_folder`; references stored once, hash-keyed), `max_archive_bytes`.

See also: `transform-orchestrator.md` (allocation point) · `pipeline.md` (stage order,
publish rule) · `logging.md` (codes) · GG `pipeline-guide.md` (GG fields, cadence).
