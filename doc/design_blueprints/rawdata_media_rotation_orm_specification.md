# Initial Design Spec: `RawData`, Media Rotation & ORM Strategy (`eco_pipeline`)

## 1. Architectural Philosophy: Decouple *Sources* from *Storage*

To keep `eco_pipeline` modular, generic, and easy to unit-test without wiring up a full pipeline, we should split raw ingestion into **three independent, composable layers**:

```text
┌───────────────────────────┐     yields      ┌───────────────────────────┐     persists via     ┌─────────────────────────┐
│   RawSource (Protocol)    │ ──────────────▶ │      RawDataStore         │ ───────────────────▶ │  SQLiteReleaseAdapter   │
│  • CsvZipSource           │  RawRecord(s)   │  • Schema management      │   read_path() /      │  • Git checks & sync    │
│  • EpicollectApiSource    │                 │  • Hashing & deduping     │   write_path()       │  • Gzip & GitHub push   │
│  • SingleCsvSource        │                 │  • Frozen-version guard   │                      └─────────────────────────┘
│  • FutureJsonApiSource    │                 │  • Query / .df() helpers  │
└───────────────────────────┘                 └───────────────────────────┘
```

### 1.1 The Universal Data Contract (`RawRecord`)
Every source adapter—whether it reads an Epicollect API zip, a legacy zip on disk, or a loose CSV—emits the same lightweight, source-agnostic object:

```python
@dataclass(frozen=True)
class RawRecord:
    table_name: str          # Abstract logical table ID (e.g., "surveys", "quadrats")
    source_pk: str           # Native PK column value OR deterministic composite hash
    source_version: str      # Form/schema version (e.g., "v1", "v4", "2026-csv")
    payload: dict[str, str]  # Exact raw column -> string value mapping
    source_ref: str          # Provenance (e.g., "epicollect_live_2026-12-10.zip")
```

### 1.2 Primary Key Extraction (`PrimaryKeyStrategy`)
Because some CSVs have a single natural primary key (like Epicollect's `ec5_uuid`) while others do not, each CSV-to-table mapping takes a pluggable PK strategy:
* **`SingleColumnPK(column="ec5_uuid")`**: Extracts the value verbatim (fails loudly if the column is missing or blank).
* **`CompositeHashPK(columns=["site_id", "survey_date", "quadrat_no"])`**: Computes a deterministic SHA-256 hash across the specified columns.
  * *Critical detail:* Join column values using an unambiguous non-printable delimiter (e.g., ASCII Unit Separator `\x1f`) rather than plain concatenation or commas, so `("ab", "c")` can never collide with `("a", "bc")`.

### 1.3 Multi-CSV Zip Mapping (`CsvZipSource`)
A zip source is configured with a mapping from filename patterns (or regexes) to logical table definitions:

```python
zip_source = CsvZipSource(
    zip_path="downloads/epicollect_export.zip",
    source_version="v4",
    table_mappings=[
        TableMapping(
            file_pattern="form-1__*.csv",
            table_name="surveys",
            pk_strategy=SingleColumnPK("ec5_uuid"),
        ),
        TableMapping(
            file_pattern="branch-1__*.csv",
            table_name="quadrats",
            pk_strategy=SingleColumnPK("ec5_branch_uuid"),
        ),
    ],
)
```
* **Unmapped CSV guard:** By default, if a zip contains a CSV that doesn't match any mapping (e.g., Epicollect added a new branch form), `CsvZipSource` should either raise a warning/error or require an explicit `ignore_unmapped=True` flag so new data isn't silently dropped.

---

## 2. `RawDataStore` Schema & Versioning Semantics

All raw data across all logical tables and sources lands in a **single `raw_data` table**, paired with a tiny **`raw_versions` registry** to handle frozen legacy datasets.

### 2.1 Proposed Schema

```sql
-- Tracks registered source versions and whether they are frozen against live overwrites
CREATE TABLE IF NOT EXISTS raw_versions (
    table_name      TEXT NOT NULL,
    source_version  TEXT NOT NULL,
    is_frozen       INTEGER NOT NULL DEFAULT 0,  -- 1 = immutable legacy version
    registered_at   TEXT NOT NULL,
    PRIMARY KEY (table_name, source_version)
);

-- Single unified append-only raw data table
CREATE TABLE IF NOT EXISTS raw_data (
    record_id       TEXT PRIMARY KEY,            -- Internal UUIDv4 (or ULID) — shard-safe
    table_name      TEXT NOT NULL,               -- Logical table ID (e.g., 'surveys')
    source_pk       TEXT NOT NULL,               -- Native PK or synthetic composite hash
    source_version  TEXT NOT NULL,               -- Form/schema version (e.g., 'v1', 'v4')
    payload_sha256  TEXT NOT NULL,               -- SHA-256 of canonicalized payload_json
    ingested_at     TEXT NOT NULL,               -- ISO-8601 UTC timestamp
    source_ref      TEXT NOT NULL,               -- Zip filename / API fetch identifier
    is_latest       INTEGER NOT NULL DEFAULT 1,  -- 1 = current authoritative version for (table_name, source_pk)
    payload_json    TEXT NOT NULL                -- Canonical JSON (sort_keys=True) of full CSV row
);

-- Fast lookups for change detection and querying latest state
CREATE INDEX IF NOT EXISTS idx_raw_latest
    ON raw_data (table_name, source_pk)
    WHERE is_latest = 1;

CREATE INDEX IF NOT EXISTS idx_raw_table_version
    ON raw_data (table_name, source_version, is_latest);
```

### 2.2 Ingestion & History Rules
When `raw_store.ingest(source, freeze_version=False)` runs inside a single `adapter.write_path()` transaction:
1. **Canonicalize & Hash:** Serialize `record.payload` with `json.dumps(payload, sort_keys=True, ensure_ascii=False)` and compute `payload_sha256`.
2. **Fetch Current Latest:** Look up the existing row where `(table_name, source_pk)` has `is_latest = 1`.
3. **Decision Matrix:**
   * **No existing row:** `INSERT` new row with `is_latest = 1`.
   * **Existing row has identical `payload_sha256`:** **Skip** (no-op; avoids dirtying the SQLite file hash).
   * **Existing row belongs to a `frozen` version (`is_frozen = 1`) and incoming `source_version` is different (e.g., live `v4` zip containing a blanked-out `v1` record):** **Skip & log as `skipped_frozen`**! (Protects historical records from Epicollect's blanking regression.)
   * **Existing row is NOT frozen (or same version) and `payload_sha256` differs:**
     1. `UPDATE raw_data SET is_latest = 0 WHERE record_id = <old_id>`
     2. `INSERT` new row with `is_latest = 1` and current UTC `ingested_at`.

---

## 3. Edge Cases & Traps to Debate

Here are the trickiest edge cases worth deciding on early:

1. **The Epicollect "Blanking" Trap (Solved by `is_frozen`):**
   Live Epicollect zips contain *all* historical UUIDs, with older form fields blanked out. Because a blanked-out record has a *different* `payload_sha256` than the original `v1` capture, naive hash comparison would append the blanked-out record as the new `is_latest = 1`!
   * *Requirement:* Legacy zips (`v1`, `v2`, `v3`) must be ingested with `freeze_version=True` *before* (or marked frozen so) live `v4` zips never supersede them.
   * *Question:* What if a live `v4` zip is ingested *before* a missing legacy `v1` zip is discovered and replayed later? Should `ingest()` support a `backfill_priority` or `replace_if_older_version` mode?
2. **The `A -> B -> A` Revert Edge Case:**
   Notice we compare the incoming hash against **`is_latest = 1`**, *not* against all historical hashes for that PK. If someone accidentally edits a record from `A` to `B` in Epicollect and then fixes it back to `A`, comparing against `is_latest = 1` cleanly appends a 3rd row (`A`, newer timestamp) so `A` becomes latest again. (A `UNIQUE(table_name, source_pk, payload_sha256)` constraint would break this!)
3. **Volatile Metadata Columns in Epicollect CSVs:**
   Does Epicollect include any columns in its CSV export that change on every download even when the survey data didn't (e.g., export timestamps or ephemeral signed media URLs)? If a column changes on every API pull, every single record will get a new hash and duplicate on every run.
   * *Mitigation:* Allow an optional `hash_exclude_columns: list[str]` on `TableMapping`—still store the full row in `payload_json`, but exclude volatile columns when computing `payload_sha256`.
4. **CSV Whitespace, BOMs & Encoding Quirks:**
   Epicollect/Excel CSVs often include a UTF-8 BOM (`\ufeff`) on the first column name (turning `ec5_uuid` into `\ufeffec5_uuid`). Always open CSVs with `encoding="utf-8-sig"`.
5. **Composite PK Column Changes:**
   If a non-Epicollect CSV uses `CompositeHashPK(["site", "date"])` and someone corrects a typo in `date` upstream, the synthetic PK changes—creating a *new* record rather than updating the old one. This is an inherent limitation of synthetic keys, worth documenting clearly for users.

---

## 4. Media Storage & Rotation Strategy

### 4.1 Your Proposed Model (`media-current` + `media-archive-N`)
Using `SQLiteReleaseAdapter` instances with hyphenated IDs (consistent with our Git tag rules):
* **`media-current`** (Active/Hot DB): Receives all newly downloaded media.
* **`media-archive-1`, `media-archive-2`, ...** (Cold DBs): Immutable-once-full archive shards. When `media-archive-N.sqlite.gz` approaches a size ceiling (e.g., **1.0–1.5 GB**, safely below GitHub Releases' 2 GB asset cap), `N` increments to `N + 1`.
* **Master Index (`media_index` in `project_master.sqlite`):** Tracks `media_id`, `record_pk`, `sha256`, `captured_at`, and `storage_db_id` (`"media-current"` or `"media-archive-1"`), so any lookup knows *exactly* which DB to fetch.

### 4.2 Comparing Rotation Strategies

| Strategy | Trigger Rule | Pros | Cons |
| :--- | :--- | :--- | :--- |
| **A. Calendar Year (`current_year`)** *(Your proposal)* | Any media with `captured_at.year < current_year` migrates to `media-archive-N`. | Easy to reason about; aligns cleanly with annual field seasons. | **The "Jan 1st Cliff":** On Jan 2nd, a photo taken Dec 31st immediately migrates out of `media-current`, forcing a download of the archive just to view last week's survey. |
| **B. Rolling Time Window (Last `X` Days)** | Any media older than e.g. **180 or 365 days** migrates to `media-archive-N`. | Smooth; recent surveys *always* stay in `media-current` regardless of calendar rollover. | Slightly trickier to explain ("which DB is Nov 2025 in?" -> relies on `media_index`). |
| **C. Pure Size-Based (Hot/Cold Spillover)** | Keep everything in `media-current` until `media-current.sqlite.gz` exceeds e.g. **150 MB**; then flush the oldest 75% into `media-archive-N`. | **Zero unnecessary rotations** at low volume (at 20 MB/yr, you don't rotate for 7 years!); automatically adapts if a future plant-photo survey jumps to 1 GB/yr. | Doesn't enforce a strict age boundary (though `media_index` handles routing anyway). |
| **D. Hybrid (Recommended)** | Migrate media older than **X days (e.g., 365 days)** *OR* when `media-current` exceeds **150 MB** (whichever happens first). | Eliminates the Jan 1st cliff, keeps `media-current` fast and small at *both* 20 MB/yr and 2 GB/yr scales. | Slightly more logic in the rotation helper (still ~30 lines of code). |

### 4.3 Two Critical Implementation Details for Media Rotation
1. **Safe Two-Phase Cross-Database Migration:**
   Because `media-current` and `media-archive-N` are two separate `SQLiteReleaseAdapter` instances (and two separate GitHub Releases), moving blobs is **not** a single atomic transaction. To prevent data loss if a crash or network error happens mid-migration, you MUST follow this order:
   * **Phase 1:** Copy candidate blobs into `media-archive-N` (`INSERT OR IGNORE`) and **publish `media-archive-N` first**.
   * **Phase 2:** Update `media_index.storage_db_id` in `project_master.sqlite` to point to `media-archive-N` and publish `project_master`.
   * **Phase 3:** Delete the migrated blobs from `media-current`, run **`VACUUM;`**, and publish `media-current`.
   *(If anything crashes in Phase 1 or 2, the worst case is harmless temporary duplication—never lost photos.)*
2. **Don't Forget `VACUUM;` After Deleting Blobs!**
   In SQLite, `DELETE FROM media_blobs ...` marks pages as free space internally but **does not shrink the `.sqlite` file on disk**. You must run `VACUUM;` on `media-current` after migrating old blobs out so the file actually shrinks before gzipping and uploading.

---

## 5. Should `eco_pipeline` Standardize on an ORM Internally?

This is a great decision to make now before building `RawDataStore`, `MediaStore`, and `StandardData`. Here is how the four realistic Python options compare for a data-pipeline library built on SQLite:

| Option | Strengths | Weaknesses | Fit for `eco_pipeline` |
| :--- | :--- | :--- | :--- |
| **1. Pure `sqlite3` (stdlib)** | Zero external dependencies; fastest possible bulk inserts (`executemany`); total control over SQLite pragmas (`WAL`, `VACUUM`, `ATTACH`). | Repetitive manual SQL strings; no schema migration tooling (Alembic); manual mapping between rows and Python dataclasses. | **Strong** for `RawDataStore` & `MediaStore` (fixed, simple schemas), weaker once `StandardData` grows complex. |
| **2. SQLAlchemy 2.0 (Core + Optional ORM)** | Industry standard; **Core** gives near-raw-SQL bulk insert speed (`insert().on_conflict_do_nothing()`); **ORM** gives typed models + **Alembic** migrations; native `pandas.read_sql()` support; pairs cleanly with `read_path()`/`write_path()`. | Heavier dependency than `sqlite3`; slight learning curve if mixing Core and ORM. | **Best overall standard** for a multi-module library. |
| **3. SQLModel** | Combines SQLAlchemy + Pydantic into one clean class definition; great validation ergonomics. | Still young/thin wrapper over SQLAlchemy 2.0; occasionally lags behind SQLAlchemy features; extra Pydantic overhead on 44k+ row bulk loads. | Good for web APIs (FastAPI), slightly awkward for high-volume bulk ETL. |
| **4. Peewee** | Very lightweight, intuitive, Pythonic API; great SQLite support out of the box. | Smaller ecosystem than SQLAlchemy; no Alembic; less native interoperability with Pandas/data tooling. | Nice for small standalone scripts, less ideal as a long-term library standard. |

### Recommendation for `eco_pipeline`
**Standardize on SQLAlchemy 2.0** across `eco_pipeline`'s storage components—using a clear internal convention:
* **Use SQLAlchemy Core (`Table` definitions + `insert()` / `select()`)** for high-volume bulk operations like `RawDataStore.ingest()` and `MediaStore` blob transfers. You get composable, injection-safe SQL, clean dialect-aware SQLite upserts (`sqlalchemy.dialects.sqlite.insert`), and fast bulk execution without ORM object instantiation overhead on 44,000 rows.
* **Use SQLAlchemy ORM (Declarative Models + `Session`)** for low-volume metadata (`raw_versions`, `media_index`) and downstream `StandardData` / reporting queries where typed Python objects shine.
* **Keep `SQLiteReleaseAdapter` dependency-free** (pure `sqlite3`), and wrap it with the thin `SQLAlchemyReleaseAdapter` facade we sketched earlier so all `eco_pipeline` stores share one consistent session/engine lifecycle.

*(Alternatively, if keeping `eco_pipeline` ultra-lightweight with minimal dependencies is a top priority, using **pure `sqlite3` + `dataclasses`** for the foundational `RawDataStore` and `MediaStore` is completely viable—their schemas are only 2–3 tables and won't change often.)*

---

## 6. Questions to Kick Off Our Refinement

1. **Frozen Version Backfills:** If a live `v4` Epicollect zip is ingested first, and a legacy `v1` zip is replayed *later*, should `RawDataStore` allow the `v1` replay to reclaim `is_latest = 1` for those UUIDs?
2. **Media Rotation Trigger:** Do you prefer keeping strict **calendar-year** rotation, or does the **Hybrid (rolling X days OR size cap)** feel cleaner for your team's workflow?
3. **ORM Direction:** Between **SQLAlchemy 2.0 (Core for bulk + ORM for models)** and **pure `sqlite3` + `dataclasses`** for the core storage modules, which direction feels right for `eco_pipeline`?