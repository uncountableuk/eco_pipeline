# `Media` — index, archives, placeholders (engine)

Part of the [ELT set](README.md). Generic blob management with size-rolling archives and a
central index. Read side is reachable as `tableset.media`; backfill runs as a pipeline stage.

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
    archive_name    TEXT,                   -- e.g. 'media-current.sqlite' / 'media-0001.sqlite'
    blob_hash       TEXT,                   -- SHA-256 hex (archive blob or placeholder ref)
    last_attempt_at TEXT,
    captured_at     TEXT                    -- ISO capture date from the registering table's media_date_field (NULL when unknown)
);

-- Inside each archive (media-current.sqlite, media-000N.sqlite; db_ids use dashes to
-- satisfy the adapter's ^[a-z0-9-]+$ rule, e.g. db_id 'media-0001'):
CREATE TABLE IF NOT EXISTS blobs (
    blob_hash  TEXT PRIMARY KEY,   -- SHA-256 hex
    data       BLOB NOT NULL,
    stored_at  TEXT NOT NULL
);

-- Name->blob map inside each archive: lets a rebuilt-from-blank main DB re-attach blobs
-- by name without re-downloading (many names may share one deduplicated blob_hash)
CREATE TABLE IF NOT EXISTS blob_names (
    name       TEXT PRIMARY KEY,
    blob_hash  TEXT NOT NULL REFERENCES blobs(blob_hash)
);
```

## Model

- **Archives:** one open `media-current.sqlite`; when it exceeds `max_archive_bytes`
  (default 1 GB, set at `Media` init) it is sealed (immutable, published once) and a new
  current opens. No calendar sharding, no migration/`VACUUM`. File/archive/db_id names use
  dashes (`media-current`, `media-0001`) to satisfy the adapter's `^[a-z0-9-]+$` rule.
  Each archive publishes through its own factory-supplied `ReleaseAdapter` handle
  (`factory("main")`, `factory("media-current")`, `factory("media-0001")`, … — Slice 1
  needs only `"main"`); reads route **directly to the archive named in
  `media_index`** (no blanket `ATTACH`; `ATTACH` views stay available for ad-hoc work
  within the 10-database limit).
- **Scratch:** a local ephemeral directory (outside the synced tree) used during download
  only. The archives *are* the durable blob store — no synced blob cache anywhere.
- **Batched publishing:** one backfill holds one open write handle per touched
  shard and publishes each shard exactly once at close (plus one main-DB
  publish for the index); per-photo opens would publish per photo. Readers for
  re-attach are held open per shard for the run. Discovery runs once per
  backfill; a blank index additionally probes remote releases (fail-fast on
  API errors, never on local-only factories).

## Flows (canonical)

```python
media.allocate_pending(names)        # transform-time; same txn; local DB op only
media.backfill(names=None)           # Stage 4; own transactions; see publish rule below
result: MediaResult = media.serve(ref)   # ref: int media_id or str name
media.retry(names=None)              # client-paced re-request of missing/placeholder
```

- `backfill(name)`: blank → standard `NULL`, no index row. Else check archives (rebuild
  re-attach **by name** via each archive's `blob_names` table — no download needed) →
  scratch → download via the client's `MediaSourceAdapter`
  (`download(name, dest, captured_at=None, *, max_age_days=None) -> bool`; `False` = 404/missing → `missing` +
  `MEDIA_MISSING`). The backfill passes each index row's `captured_at`; adapters with a
  configured `max_media_age_days` skip stale captures *before* any fetch
  (`EPICOLLECT_MEDIA_SKIPPED_STALE`) — out-of-season rebuilds never touch the network.
  Transient failures (5xx, timeouts, connection errors — anything that raises) leave the
  prior status untouched, stamp `last_attempt_at`, and log `MEDIA_FETCH_RETRYABLE (WARN)`;
  `retry()` picks them up later. Nothing in backfill fails the run.
  SHA-256 new bytes against the registered placeholder set: placeholder hit writes a
  **flag-only** entry (no blob); real bytes go to the current archive + `blob_names` +
  index entry (`present`).
- **Publish rule:** `backfill_media()` runs **after** the tabular DB publishes. **Ordering
  invariant:** modified/newly sealed archives publish **first**; only then is the main DB
  re-published with the updated index — a crash mid-backfill can never leave the published
  index pointing at an unpublished archive or a missing `blob_hash`. A standalone later
  backfill writes its own `kind='media'` receipt row (`tables_affected=[]`, so the tabular
  predicate is untouched). Reports always work against a published DB: `pending` serves the
  registered default (that's the designed fallback).
- `serve(ref: int | str)` accepts a `media_id` or a `name` and returns `MediaResult`
  (canonical fields in `interfaces.md`: `data | status | is_placeholder | name |
  media_id? | blob_hash?`) — never return-and-raise.

  Unknown refs (no index row — a caller bug, since every `media_ref` is allocated at
  transform) raise `KeyError`. `present` serves the blob; `placeholder` serves the
  **matched** placeholder bytes (not always the default — the match is what was detected);
  `missing`/`pending` serve the registered default with `is_placeholder=True`, and callers
  log `MEDIA_PLACEHOLDER_SUBSTITUTED`. `retry` covers `missing` and `placeholder` (the
  uploader may have caught up); cadence is the client's policy.
- **Archive discovery on a fresh machine:** `media_index` names its archive, but a blank
  main DB knows no archives — so discovery probes `factory("media-0001")`,
  `factory("media-0002")`, … plus `"media-current"`, stopping at the first handle whose
  release does not exist (documented sequential probing; no registry needed). Rebuild then
  re-attaches via each archive's `blob_names` — zero downloads for known blobs.

## Configuration (via `pipe.register_media_archive` — declarative, factory-built)

```python
archive = pipe.register_media_archive(
    "survey-media",                            # db_id stem; handles: "survey-media-current", -0001, …
    publish_to_github=True,                    # archives publish like any release asset
    github_repo=..., github_token=...,          # (or ECO_* env fallback)
    source_adapter=...,                        # client MediaSourceAdapter (download fn)
    placeholders_dir="images/placeholders",    # project-tree-relative
    default_placeholder="image_not_uploaded.jpg",
    max_archive_bytes=1_000_000_000)
```

then `pipe.register_tableset(..., media_archive=archive)`; per-table `media_ref` columns
resolve through the tableset's `tableset.media` accessor (`serve`/`retry`), which the
orchestrator uses for allocation and Stage 4 uses for backfill. Path recording only — the
placeholder set is hashed and loaded into `media_placeholders` at the start of
`backfill_media()` (after remote sync), never at configuration time.

See also: `transform-orchestrator.md` (allocation point) · `pipeline.md` (stage order,
publish rule) · `logging.md` (codes) · `composition.md` (MediaReader/MediaWriter
handles and `archive_media`).


## Runtime media age and index lookup additions

- `MediaService.backfill(..., max_age_days=..., export_new_dir=...)`:
  runtime `max_age_days` overrides a source adapter's construction-time age
  gate when the adapter accepts the optional keyword; legacy adapters without
  it keep their construction-time gate. `export_new_dir` atomically copies
  only genuinely downloaded blobs (`"downloaded"` outcome).
- `MediaReader.blob_hash(ref)` is an index-only lookup returning `None` for
  unknown/blank hash; `MediaWriter.backfill(...)`/`.retry(...)` are the step
  output handle surfaces.
- `archive_media` built-in step declares a `max_media_age_days` ConfigField
  and injects the resolved runtime value into `MediaService.backfill`.
