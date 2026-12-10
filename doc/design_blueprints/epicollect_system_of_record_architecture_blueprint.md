# Epicollect System of Record: Architecture Blueprint

## 1. Problem Statement & Core Requirements

### The Problem
This project ingests field survey records from Epicollect (currently ~44,000 records, growing by ~15,000/year, plus ~150–200 images/year) and transforms them into standardized analysis spreadsheets. Because Epicollect forms evolve frequently:
1. **Epicollect is not a reliable historical master:** When dropdown options or fields are modified in newer form versions, older records exported via the API or newer zips can return blanked-out values. Restoring historical context requires reverting form versions.
2. **Resource constraints:** The project operates with minimal infrastructure budget, relying on free platforms (GitHub and Google Drive), and must remain durable and shareable among a small team for **10+ years**.
3. **Future growth:** While images are currently lightweight (~20 MB/year), future surveys (e.g., plant photography) may elevate images into first-class scientific data.

### Architectural Goals
* Establish a **durable, self-contained System of Record** independent of Epicollect's long-term availability.
* Preserve **immutable raw captures** alongside a **dynamically rebuildable standardized layer** mapped to a single canonical Data Dictionary.
* Keep **images cleanly linked** to tabular records without bloating the core database or causing "split-brain" file management issues.
* Support **ephemeral API ingestion** while allowing **full idempotent replay** of historical zip files.
* Distribute and version the System of Record automatically via **GitHub Releases** without polluting the Git commit history.

---

## 2. High-Level System Architecture

```text
                       ┌──────────────────────────────────────────┐
                       │         Git Repository (Code Only)       │
                       │  • Pipeline scripts & SQL schemas        │
                       │  • Canonical data_dictionary.yaml        │
                       │  • Per-form packages/ (v1, v2, v3...)    │
                       │  • .gitignore excludes all *.sqlite      │
                       └────────────────────┬─────────────────────┘
                                            │
         ┌──────────────────────────────────┼──────────────────────────────────┐
         ▼                                  ▼                                  ▼
┌─────────────────────┐        ┌─────────────────────────┐        ┌─────────────────────────┐
│  1. STARTUP SYNC    │        │  2. INGEST & TRANSFORM  │        │  3. PUBLISH & SNAPSHOT  │
│  Check local hashes │───────▶│  • Ephemeral API zips   │───────▶│  If hash changed:       │
│  & dates vs GitHub  │        │    & images             │        │  • Update rolling tag   │
│  rolling manifest.  │        │  • OR Replay old zips   │        │    (data-latest / media)│
│  Pull if stale.     │        │  • Store raw JSON       │        │  • If > X days since    │
└─────────────────────┘        │  • Map via form package │        │    last snapshot, mint  │
                               │    to standard tables   │        │    immutable release    │
                               └────────────┬────────────┘        └────────────┬────────────┘
                                            │                                  │
                                            ▼                                  ▼
                               ┌─────────────────────────┐        ┌─────────────────────────┐
                               │  LOCAL SYSTEM OF RECORD │        │     GITHUB RELEASES     │
                               │  • project_master.sqlite│◄──────▶│  • data-latest (rolling)│
                               │  • media_YYYY.sqlite    │        │  • media-latest(rolling)│
                               └────────────┬────────────┘        │  • data-YYYY-MM-DD      │
                                            │                     │    (immutable every X d)│
                                            ▼                     └─────────────────────────┘
                               ┌─────────────────────────┐
                               │  DOWNSTREAM OUTPUTS     │
                               │  • Analysis Spreadsheets│
                               │  • Ad-hoc SQL / Exports │
                               └─────────────────────────┘
```

---

## 3. Storage Layer: Split SQLite System of Record

SQLite is chosen as the archival format for its single-file portability, zero server overhead, and US Library of Congress endorsement for long-term preservation (backward compatibility pledged to 2050+).

### 3.1 Main Tabular Database (`project_master.sqlite`)
Holds all form metadata, raw JSON payloads, standardized records, and media index references.

```sql
-- 1. Tracks each Epicollect form version and its package config snapshot
CREATE TABLE form_packages (
    form_version      TEXT PRIMARY KEY,  -- e.g., 'v1', 'v2', '2025-spring'
    package_config    TEXT NOT NULL,     -- JSON/YAML snapshot of mapping rules used
    epicollect_schema TEXT,              -- Optional snapshot of dropdowns/questions
    is_frozen         INTEGER DEFAULT 0, -- 1 = retired form; blocks API blanking overwrites
    created_at        TEXT NOT NULL
);

-- 2. Permanent, immutable capture of raw Epicollect records
CREATE TABLE raw_captures (
    capture_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    record_uuid       TEXT NOT NULL,
    form_version      TEXT NOT NULL REFERENCES form_packages(form_version),
    content_hash      TEXT NOT NULL,     -- SHA-256 of canonicalized raw JSON payload
    raw_json          TEXT NOT NULL,     -- Exact raw record from Epicollect zip/API
    source_type       TEXT NOT NULL,     -- 'api_ephemeral' or 'zip_replay'
    source_ref        TEXT,              -- Zip filename or API fetch timestamp
    captured_at       TEXT NOT NULL,
    is_active         INTEGER DEFAULT 1, -- 1 = current authoritative version for this UUID
    UNIQUE(record_uuid, form_version, content_hash)
);

-- 3. Dynamically rebuildable standardized layer (mapped to Data Dictionary)
CREATE TABLE standardized_records (
    record_uuid       TEXT PRIMARY KEY,
    capture_id        INTEGER NOT NULL REFERENCES raw_captures(capture_id),
    form_version      TEXT NOT NULL,
    dictionary_ver    TEXT NOT NULL,     -- Version/commit hash of data_dictionary.yaml
    -- ... Standard Data Dictionary columns (typed & cleaned) ...
    standardized_at   TEXT NOT NULL
);

-- 4. Media metadata index (links tabular records to annual media SQLite shards)
CREATE TABLE media_index (
    media_id          TEXT PRIMARY KEY,  -- Epicollect image filename or UUID
    record_uuid       TEXT NOT NULL,
    form_version      TEXT NOT NULL,
    field_name        TEXT NOT NULL,
    capture_year      INTEGER NOT NULL,  -- Determines shard: media_<capture_year>.sqlite
    media_shard       TEXT NOT NULL,     -- e.g., 'media_2026.sqlite'
    sha256_hash       TEXT NOT NULL,     -- Bit-rot verification & deduplication
    mime_type         TEXT NOT NULL,     -- e.g., 'image/jpeg'
    file_size_bytes   INTEGER NOT NULL,
    captured_at       TEXT NOT NULL
);
```

### 3.2 Annual Media Shards (`media_YYYY.sqlite`)
Images are sharded into annual SQLite files (e.g., `media_2024.sqlite`, `media_2025.sqlite`, `media_2026.sqlite`) to keep `project_master.sqlite` fast and lean while avoiding loose-file link rot.

```sql
CREATE TABLE media_blobs (
    sha256_hash       TEXT PRIMARY KEY,
    media_id          TEXT NOT NULL,
    record_uuid       TEXT NOT NULL,
    mime_type         TEXT NOT NULL,
    image_bytes       BLOB NOT NULL,
    ingested_at       TEXT NOT NULL
);
```
* **Cross-Database Queries:** Any analysis script needing both records and photos simply runs `ATTACH DATABASE 'media_2026.sqlite' AS m2026;` and joins on `sha256_hash`.
* **Frozen Past Years:** Once a calendar year ends (and no historical replays add images to it), `media_2025.sqlite` becomes permanently static and never needs to be re-uploaded or re-downloaded.

### 3.3 Dynamic Rebuilding & Regression Protection
* **Rebuilding Standardized Data:** Because `raw_captures.raw_json` preserves every original field, if a mapping bug is discovered or `data_dictionary.yaml` evolves, a single command (`pipeline rebuild-standard`) truncates `standardized_records` and deterministically regenerates every row from `raw_captures` using each record's corresponding form package config—with zero calls to Epicollect.
* **Preventing the "Blanking" Regression:** Once a form version is retired (`is_frozen = 1`), incoming API pulls for newer form versions are blocked from superseding older records unless explicitly overridden. Additionally, ingestion checks can flag or reject updates where previously populated fields become empty.

---

## 4. Form Version Data Packages & Repo Layout

The Git repository remains strictly lightweight—storing code, the canonical dictionary, and per-form mapping packages, never `.sqlite` files.

```text
epicollect-pipeline/
├── .gitignore                      # Ignores *.sqlite, *.sqlite-wal, *.sqlite-shm, /tmp_ephemeral/
├── data_dictionary.yaml            # Single canonical schema (field names, types, allowed values)
├── packages/                       # One package configuration per Epicollect form version
│   ├── form_v1/
│   │   ├── mapping.yaml            # Maps raw v1 source fields -> data_dictionary.yaml
│   │   └── transforms.py           # Optional version-specific cleaning hooks
│   ├── form_v2/
│   │   └── mapping.yaml
│   └── form_v3/
│       └── mapping.yaml
├── src/
│   ├── sync_releases.py            # Start/End GitHub Releases sync & snapshot logic
│   ├── ingest.py                   # Ephemeral API fetch + Zip replay engine
│   ├── standardize.py              # Raw JSON -> Standardized table compiler
│   └── export_sheets.py            # Generates downstream analysis spreadsheets
└── local_store/                    # Ignored by Git; holds active local SQLite files
    ├── manifest.json
    ├── project_master.sqlite
    └── media_2026.sqlite
```

---

## 5. Ephemeral Ingestion & Historical Zip Replay

Both live API fetches and historical zip replays flow through the **exact same idempotent ingestion engine**:

1. **Normal Run (Ephemeral API Mode):**
   * Pipeline queries the Epicollect API into a temporary staging directory (`/tmp_ephemeral/`).
   * Downloads the latest zips and any newly referenced images.
   * Parses each record, computes `content_hash = SHA256(canonical_json)`, and inserts into `raw_captures` using `INSERT OR IGNORE` on `(record_uuid, form_version, content_hash)`.
   * Inserts new image bytes into the appropriate `media_YYYY.sqlite` shard and logs metadata in `media_index`.
   * Runs the form's package config to upsert into `standardized_records`.
   * Deletes `/tmp_ephemeral/` upon successful SQLite commit.

2. **Historical Verification (Zip Replay Mode):**
   * Command: `pipeline replay --zip ./archive/old_export_2024.zip --form-version v1`
   * Feeds the historical zip through the exact same parser, hashing, and `INSERT OR IGNORE` logic.
   * **Audit Output:** Reports `X records already present (hash match)`, `Y missing records backfilled`, and `Z records with differing hashes (conflict/version added)`.
   * Guarantees that historical zips can be replayed at any time to verify completeness without duplicating records.

---

## 6. GitHub Releases Sync & Versioning Lifecycle

GitHub Releases acts as the free, zero-bloat distribution and archival host for the binary SQLite files, organized into three clear release streams:

| Release Tag | Type | Assets Held | Update Cadence |
| :--- | :--- | :--- | :--- |
| **`data-latest`** | Rolling | `project_master.sqlite`, `data_manifest.json` | Updated at end of any pipeline run where DB hash changed |
| **`media-latest`** | Rolling | `media_2024.sqlite`, `media_2025.sqlite`, `media_2026.sqlite`, `media_manifest.json` | Updated at end of any pipeline run where a shard's hash changed |
| **`data-YYYY-MM-DD`** | Immutable | `project_master.sqlite`, `data_manifest.json` | Created automatically if `>= X` days since last immutable snapshot **and** hash differs |

### 6.1 Lightweight Manifests (`data_manifest.json` & `media_manifest.json`)
To avoid downloading large SQLite files just to check whether they changed, each rolling release includes a tiny (~300 byte) JSON manifest:

```json
{
  "updated_at": "2026-12-07T20:30:00Z",
  "last_immutable_tag": "data-2026-11-07",
  "last_immutable_sha256": "9f86d081884c7d659a2feaa0c55ad015...",
  "files": {
    "project_master.sqlite": {
      "sha256": "e3b0c44298fc1c149afbf4c8996fb924...",
      "size_bytes": 48234496,
      "record_count": 44250
    }
  }
}
```

### 6.2 Start-of-Pipeline Sync Logic (Pull Before Write)
Before ingesting any Epicollect data, the pipeline ensures the local machine is working from the latest authoritative state:
1. Download `data_manifest.json` (and `media_manifest.json`) from `data-latest` / `media-latest`.
2. Compute the local SHA-256 hash and file modification timestamp (`mtime`) for `project_master.sqlite` and active `media_YYYY.sqlite`.
3. **Comparison check:**
   * If local file is missing -> Download from rolling release.
   * If local hash differs from remote hash **and** remote `updated_at` is newer than local `mtime` -> Download latest from rolling release (safely backing up the stale local file to `.bak` first).
   * If local hash differs **and** local `mtime` is newer -> Halt and warn the user (prevents silently overwriting unpushed local changes).
   * If hashes match -> Proceed immediately (zero download overhead).

### 6.3 End-of-Pipeline Publish & Snapshot Logic
After ingestion and standardization finish:
1. **Change Detection:** Recompute SHA-256 hashes of `project_master.sqlite` and any touched `media_YYYY.sqlite` shards. Compare against the pre-run hashes.
   * *Note:* If no new records/images were inserted, **do not write to SQLite** (avoid unnecessary `VACUUM` or metadata touches) so the file hash stays identical and no upload is triggered.
2. **Update Rolling Releases (if hash changed):**
   * Update `data_manifest.json` / `media_manifest.json` with the new SHA-256 and UTC timestamp.
   * Push changed files to `data-latest` and/or `media-latest`.
3. **Periodic Immutable Snapshot Check (Every `X` Days):**
   * Inspect the date of the most recent `data-YYYY-MM-DD` release (stored in `data_manifest.json` or queried via `gh release list`).
   * If `(today - last_immutable_date) >= X days` **AND** `current_sha256 != last_immutable_sha256`:
     * Create a new immutable release tagged `data-YYYY-MM-DD` containing `project_master.sqlite` and `data_manifest.json`.
     * Update `last_immutable_tag` and `last_immutable_sha256` in `data-latest`'s manifest.

> **Important `gh` CLI Implementation Note (`--clobber` vs. No-Clobber):**
> * For **rolling releases** (`data-latest`, `media-latest`), `gh release upload` **requires the `--clobber` flag** to replace the existing `project_master.sqlite` asset in place (without `--clobber`, GitHub rejects the upload with an "asset already exists" error).
> * For **immutable releases** (`data-YYYY-MM-DD`), use `gh release create` **without `--clobber`**. That way, GitHub enforces strict immutability and guarantees an existing dated snapshot can never be overwritten.

```bash
# Example: Rolling update (replaces asset in place)
gh release upload data-latest \
  ./local_store/project_master.sqlite \
  ./local_store/data_manifest.json \
  --clobber

# Example: Immutable periodic snapshot (fails safely if tag already exists)
gh release create data-2026-12-07 \
  ./local_store/project_master.sqlite \
  ./local_store/data_manifest.json \
  --title "Immutable Data Snapshot — 2026-12-07" \
  --notes "Automated periodic snapshot. SHA-256: <hash>" \
  --latest=false
```

---

## 7. Operational Guardrails & 10-Year Best Practices

1. **Single-Writer Discipline:** SQLite + GitHub Releases is an optimistic sync model—it works reliably for small teams as long as only one person/runner executes the write pipeline at a time. The startup hash/timestamp check catches accidental divergence before data is lost.
2. **WAL Mode Checkpoint Before Upload:** If SQLite runs in WAL (`Write-Ahead Logging`) mode, always run `PRAGMA wal_checkpoint(TRUNCATE);` and close all connections cleanly before hashing or uploading, ensuring 100% of data is flushed into the single `.sqlite` file.
3. **3-2-1 Off-Platform Backup:** Periodically (e.g., annually or quarterly), copy the frozen `media_YYYY.sqlite` files and the latest immutable `data-YYYY-MM-DD` SQLite snapshot to the project's **Google Drive** as an independent off-GitHub safety net.
4. **Repository Visibility Check:** Keep the repository **Private** if survey records or image EXIF metadata contain any sensitive participant or location data, as GitHub Releases inherit the repository's public/private access rules.