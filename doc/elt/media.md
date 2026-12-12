# `Media` — index, archives, placeholders (engine)

Part of the [ELT set](README.md). Generic blob management with size-rolling archives and a
central index. Read side is reachable as `pipe.media`; backfill runs as a pipeline stage.

## Model

- **Index (main DB):** `(name, archive, key, status, blob_hash?, ...)` — `status` ∈
  `pending|present|placeholder|missing`. `pending` rows are allocated at transform time
  (name only, zero IO); the rest are resolved by backfill. The index is the **single source
  of truth for blob location** — readers never scan archives.
- **Archives:** one open `media_current.sqlite` plus sealed `media_000N.sqlite` files.
  When the current archive exceeds the size threshold (default 1 GB, configurable at `Media`
  init — sized under release asset limits), it is sealed (immutable, published once) and a
  new current opens. No calendar sharding, no migration/VACUUM: location-independent history
  via the index. Each archive publishes through its own `SQLiteReleaseAdapter` handle.
- **Scratch:** a local ephemeral directory (outside the synced tree) used during download
  only. The archives *are* the durable blob store — no synced blob cache anywhere.

## Flows

```python
media.allocate_pending(names)      # transform-time; same txn; local DB op only
media.backfill(names?)             # stage: scratch/download/hash/store; own transactions
result: MediaResult = media.serve(ref)   # MediaResult(bytes, status, is_placeholder)
media.retry(names?)                # client-paced re-request of missing/placeholder
```

- `backfill(name)`: blank → standard `NULL`, no index row. Else check archives (rebuild
  re-attach) → scratch → download via the client's source adapter → SHA-256 against the
  registered placeholder set: placeholder hit writes a **flag-only** entry (no blob);
  real bytes go to the current archive + index entry (`present`). Failures record `missing`
  + attempt timestamp.
- `serve` returns a result object — never return-and-raise. Callers log
  `MEDIA_PLACEHOLDER_SUBSTITUTED` when `is_placeholder=True`. Reads route **directly to
  the archive named in the index** (no blanket `ATTACH`; `ATTACH` views stay available for
  ad-hoc work within the 10-database limit).
- Placeholders are stored **once** (flagged, hash-keyed; additive on change) from the
  client's reference set; per-record hits are flag-only. Blank vs placeholder stays distinct
  forever. `retry` covers `missing` and `placeholder` (the uploader may have caught up).

See also: `transform-orchestrator.md` (allocation point) · `pipeline.md` (stage order) ·
`logging.md` (codes) · GG `pipeline-guide.md` (GG fields, reference set, cadence).
