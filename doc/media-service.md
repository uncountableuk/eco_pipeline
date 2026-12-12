# Media service (engine side)

First draft — for iteration in `eco#7`. Generic blob + index management; GG binds field
names, placeholder set and shard sizing.

## Model

- **Index (in the main DB):** `(name, shard, key, status, blob_hash?, ...)` —
  `status` ∈ `present|placeholder|missing`. `present` rows point at a shard + key;
  `placeholder` rows are flag-only (no blob); `missing` is implicit (no row) unless a fetch
  was attempted and failed (then a `missing` row records the attempt + timestamp for the
  retry service).
- **Shards:** `media_YYYY.sqlite`-style files with a rotation policy hook
  (size/count/age threshold → new shard; GG uses yearly). Cross-shard reads via `ATTACH` +
  `UNION ALL` views. Blobs never live in the main DB.
- **Cache:** a plain directory of downloaded blobs (content-hash names) decoupling fetch
  from load; cache hits skip re-download.

## Flows (pseudocode — the contract)

```python
media = Media(index_db, shards, cache_dir, placeholders={hash: bytes}, default=hash0)
ref = media.resolve(name)        # -> index PK for the standard row (never a filename)
blob, hit = media.serve(ref)     # present -> bytes; else default placeholder bytes
                                 # + raises MediaMissing (catchable) when not present
media.retry(names?)              # re-request missing/placeholder via source adapter
```

- `resolve`: index hit → PK; cache hit → load blob, write index, PK; else download via the
  client's source adapter → hash-check against registered placeholders → placeholder hit
  writes flag-only entry, real blob goes to cache + shard with index entry.
- `serve`: uniform — every request resolves to bytes; absence surfaces as the default
  placeholder *plus* an exception the pipeline turns into user guidance. Blank source
  fields (no image captured) never create entries — standard NULL, no exception.
- `retry`: client-paced re-request of `missing`/`placeholder` entries (the uploader may have
  caught up). No background hammering; cadence is the client's policy.

## Placeholders

Reference images stored **once** (flagged, hash-keyed) so rotation is additive and serving is
branch-free; per-record hits are flag-only. The set + default arrive at init from the
client's data folder; changing the default is logged config. Blank-vs-placeholder stays
distinct in the index forever.
