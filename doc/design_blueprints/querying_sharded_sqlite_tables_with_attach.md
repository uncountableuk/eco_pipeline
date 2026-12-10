# Querying Sharded SQLite Tables as One with `ATTACH`

## 1. The Short Answer

SQLite does **not** automatically merge tables with the same name when you `ATTACH` multiple database files—each attached file lives in its own namespace (e.g., `m2024.media_blobs`, `m2025.media_blobs`).

However, you can easily "stack" them into a single virtual table at query time using a **`TEMP VIEW`** with **`UNION ALL`**.

---

## 2. How to Stack Shards in SQL

Assuming you open `project_master.sqlite` as your main connection and attach your yearly media shards:

```sql
-- 1. Attach each shard under its own alias
ATTACH DATABASE 'media_2024.sqlite' AS m2024;
ATTACH DATABASE 'media_2025.sqlite' AS m2025;
ATTACH DATABASE 'media_2026.sqlite' AS m2026;

-- 2. Stack them into a single virtual table
CREATE TEMP VIEW all_media_blobs AS
    SELECT '2024' AS shard_year, * FROM m2024.media_blobs
    UNION ALL
    SELECT '2025' AS shard_year, * FROM m2025.media_blobs
    UNION ALL
    SELECT '2026' AS shard_year, * FROM m2026.media_blobs;

-- 3. Query it seamlessly alongside your main tables
SELECT
    r.record_uuid,
    m.field_name,
    b.shard_year,
    b.image_bytes
FROM standardized_records r
JOIN media_index m     ON r.record_uuid = m.record_uuid
JOIN all_media_blobs b ON m.sha256_hash = b.sha256_hash
WHERE r.record_uuid = 'abc-123';
```

* **Use `UNION ALL` (not `UNION`):** `UNION` forces SQLite to sort and deduplicate every row (which is very slow on binary image BLOBs). `UNION ALL` simply stacks the tables with zero overhead.
* **Indexes still work:** SQLite's query planner pushes `WHERE` clauses down into each branch of a `UNION ALL`, so looking up a specific `sha256_hash` uses the Primary Key index in each shard and returns in milliseconds.

---

## 3. Three Important Gotchas for a 10+ Year Archive

### Gotcha 1: It *Must* Be a `TEMP VIEW`
SQLite forbids saving a permanent `VIEW` inside `project_master.sqlite` that references `ATTACH`ed databases (because those external files might not be attached the next time someone opens the file).
* **The fix:** Always use `CREATE TEMP VIEW` right after opening your connection. It lives only in memory for the duration of that session and takes < 1 millisecond to create.

### Gotcha 2: The Default Limit of 10 Attached Databases (`SQLITE_MAX_ATTACHED`)
By default, standard SQLite builds (including the one bundled with Python) only allow **10 attached databases per connection** at the same time.
* **What this means for you:** If you have one `media_YYYY.sqlite` shard per year, `ATTACH` + `UNION ALL` works effortlessly for **Years 1 through 10**. In **Year 11**, trying to attach an 11th shard simultaneously will raise:
  `OperationalError: too many attached databases - max 10`
* *(Note: SQLite can technically be recompiled to allow up to 125 attached databases, but relying on custom-compiled SQLite hurts your 10-year portability goal.)*

### Gotcha 3: `UNION ALL` Views Are Read-Only
You can `SELECT` from `all_media_blobs` as if it were one table, but you cannot `INSERT` into it. Your ingestion pipeline still routes writes directly to the specific shard (e.g., `INSERT INTO m2026.media_blobs ...`).

---

## 4. Clean Ways to Handle Both Simplicity & Year 11+

### Pattern A: Dynamic Helper Function (Best for Years 1–10)
In Python, write a 10-line helper that scans your local folder for `media_*.sqlite`, attaches them, and builds `all_media_blobs` automatically whenever a script opens the database:

```python
import glob
import os
import sqlite3

def connect_with_media(master_path: str, media_dir: str) -> sqlite3.Connection:
    conn = sqlite3.connect(master_path)
    shards = sorted(glob.glob(os.path.join(media_dir, "media_*.sqlite")))

    selects = []
    for i, shard_path in enumerate(shards):
        alias = f"shard_{i}"
        shard_name = os.path.basename(shard_path)
        conn.execute(f"ATTACH DATABASE ? AS {alias}", (shard_path,))
        selects.append(f"SELECT '{shard_name}' AS shard_file, * FROM {alias}.media_blobs")

    if selects:
        union_sql = "\nUNION ALL\n".join(selects)
        conn.execute(f"CREATE TEMP VIEW all_media_blobs AS {union_sql}")

    return conn
```

### Pattern B: Shard-Routing via `media_index` (Scales Beyond 10 Shards Forever)
Because your `project_master.sqlite` already has a `media_index` table with a `media_shard` column (`media_2024.sqlite`, `media_2025.sqlite`, etc.), you don't actually *need* to attach all 15 years at once:
1. Query `project_master.sqlite` first to find the records and which `media_shard` files they belong to.
2. Open (or `ATTACH`) **only the specific shard(s)** needed for that query or export, and `DETACH` when done.

---

## 5. What If `project_master.sqlite` Ever Approaches 2 GB?

First, the reassuring math: at ~15,000 tabular records per year (roughly 3–5 KB per record including raw JSON + standardized row + indexes), `project_master.sqlite` will only grow by **~50–75 MB per year**—meaning it would likely take **25+ years** to get anywhere near 2 GB.

Even so, if your survey volume ever explodes and `project_master.sqlite` *does* need to be split, you have two clean options:

### Option A: Vertical Split — Offload `raw_captures` First (Simplest)
In this architecture, `raw_captures` (which stores verbose raw JSON strings and every historical edit) typically makes up **70–85% of the database size**, while `standardized_records` is much smaller.
* Move `raw_captures` into its own file—or into frozen era shards (`raw_2020_2025.sqlite`, `raw_2026_2030.sqlite`).
* Keep **all** `standardized_records` unified inside `project_master.sqlite`.
* **Why this is great:** Day-to-day spreadsheet generation and analysis never have to `ATTACH` or stack anything! You only `ATTACH` and stack the `raw_*.sqlite` shards on the rare occasion you run `pipeline rebuild-standard`.

### Option B: Horizontal Sharding — Stack Multi-Year Eras
If `standardized_records` itself ever grew past 2 GB, you can shard it by **form-version group or 5-year era** (e.g., `master_2020_2025.sqlite`, `master_2026_2030.sqlite`) and stack them with the exact same `ATTACH` + `TEMP VIEW` + `UNION ALL` pattern:

```sql
ATTACH DATABASE 'master_2020_2025.sqlite' AS era1;
ATTACH DATABASE 'master_2026_2030.sqlite' AS era2;

CREATE TEMP VIEW all_standardized_records AS
    SELECT * FROM era1.standardized_records
    UNION ALL
    SELECT * FROM era2.standardized_records;
```
Sharding by 5-year eras (instead of single years) keeps you under SQLite's 10-database `ATTACH` limit for **50 years**.

### Two Small Rules to Keep `project_master.sqlite` Shard-Ready Today
If you want to leave the door wide open for painless sharding in the future:
1. **Don't rely on `AUTOINCREMENT` integer IDs across shards:** If you split `raw_captures` into two files, both files could independently generate `capture_id = 1`. Using a global key—like `(record_uuid, form_version, content_hash)` or a UUID for `capture_id`—means rows can be split across shards or merged back together later with zero ID collisions.
2. **Shard along frozen boundaries (Form Version):** SQLite cannot enforce `UNIQUE(record_uuid)` across two separate database files. Because your retired form versions are already frozen, sharding by form version (or era of retired forms) guarantees that a record belongs cleanly to one shard and avoids cross-shard duplicates.