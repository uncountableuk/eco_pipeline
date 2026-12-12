# Media service (engine side)

Draft 2 — revised per architectural review (pending allocation, `MediaResult`, routed reads,
ephemeral scratch). For iteration in `eco#7`.

## Model

- **Index (main DB):** `(name, shard, key, status, blob_hash?, ...)` —
  `status` ∈ `pending|present|placeholder|missing`. `pending` rows are allocated at
  transform time (name only, zero I/O); `present` rows point at a shard + key; `placeholder`
  rows are flag-only (no blob); `missing` rows record a failed fetch + attempt timestamp.
- **Shards:** `media_YYYY.sqlite`-style files behind a rotation hook, each published through
  its own `SQLiteReleaseAdapter` handle. Reads route **directly to the shard named in
  `media_index.shard`** — no blanket `ATTACH` (10-database limit); `ATTACH` + `UNION ALL`
  views stay available for ad-hoc analysis within the limit.
- **Scratch:** a local ephemeral directory (outside the synced tree) used during download
  only. There is no persistent synced blob cache — the shards *are* the durable store, so
  Drive/Release duplication and the unkeyable-cache problem both disappear.

## Flows (pseudocode — the contract)

```python
media = Media(index_db, shards, scratch, placeholders={hash: bytes}, default=hash0)
ref = media.allocate_pending(names)   # transform-time: local DB op, same txn, no network
media.backfill(names?)                # Stage 4: scratch/download/hash/placeholder/store,
                                      # own transaction(s); failures -> missing + timestamp
result: MediaResult = media.serve(ref)  # MediaResult(bytes, status, is_placeholder)
media.retry(names?)                   # client-paced re-request of missing/placeholder
```

- `serve` returns a result object — never return-and-raise. Callers log
  `MEDIA_PLACEHOLDER_SUBSTITUTED` when `is_placeholder=True`; that log code (not an
  exception) drives the "sync media / ask the surveyor" warning.
- Placeholders are stored **once** (flagged, hash-keyed; additive on change); per-record
  hits are flag-only. The set + default arrive at init from the client's data folder.
- Blank source fields never create index rows (standard NULL, no exception, no retry).

## GG binding notes

Epicollect adapter supplies downloads; GG's `images/placeholders/` supplies the reference
set; retry cadence is GG policy ("tell the surveyor, then retry" — never hammer the API).
