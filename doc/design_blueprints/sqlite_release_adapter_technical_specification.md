# Technical Specification: `SQLiteReleaseAdapter`

## 1. Overview & Purpose

`SQLiteReleaseAdapter` is a standalone, tool-agnostic Python component that manages a local SQLite database as a durable System of Record, automatically synchronized with **GitHub Releases**.

It provides:
* **Single Entry Point (`connect()`):** One classmethod handles connecting to an existing local/remote database or—when explicitly opted in via `create_if_missing=True`—bootstrapping a brand-new database.
* **Automated Sync & Versioning:** Pulls the latest database snapshot before reads/writes and publishes compressed updates to a rolling release tag (`{db_id}-latest`) when data changes.
* **Immutable Snapshots:** Periodically cuts non-clobbered archival releases (`{db_id}-YYYY-MM-DD`) once a configurable day threshold has elapsed.
* **Code-Data Lineage & Integrity:** Enforces a clean Git working tree before publishing, records the exact analysis `git_commit` in release metadata, and blocks production syncs if the local analysis repository is older than the code that generated the latest remote dataset.
* **Tool-Agnostic Access:** Exposes core path-yielding context managers (`read_path()` / `write_path()`) so any database library (SQLAlchemy, Alembic, DuckDB, Polars, or raw `sqlite3`) inherits all sync, Git, and publishing guarantees automatically, alongside built-in `sqlite3.Connection` convenience wrappers (`read()` / `write()`).
* **Safe Local Development (`dev_mode`):** Provides a semi-permanent local sandbox copy of the database that bypasses Git checks and never publishes to GitHub.

---

## 2. GitHub Release & Naming Conventions

> **Important:** Git rejects colons (`:`) in tag names. All tags MUST use a hyphen separator (`-`).

| Release Type | Tag Pattern | Overwrite Behavior | Purpose |
| :--- | :--- | :--- | :--- |
| **Rolling Latest** | `{db_id}-latest` | **Clobber** (replace assets in-place) | Always holds the newest database state. |
| **Formal Snapshot** | `{db_id}-YYYY-MM-DD` | **No-Clobber** (strictly immutable) | Long-term point-in-time archive created every `min_days_between_releases` days. |

### Release Assets
Every release contains exactly two assets:
1. `{db_id}.sqlite.gz` — Gzip-compressed SQLite database file.
2. `{db_id}.metadata.json` — JSON manifest describing the snapshot.

### `metadata.json` Schema
```json
{
  "db_id": "epicollect_master",
  "released_on": "2026-12-10T08:52:00.123456+00:00",
  "git_commit": "a1b2c3d4e5f67890abcdef1234567890abcdef12",
  "sha256_uncompressed": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  "sha256_compressed": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a"
}
```
* `released_on` MUST be an ISO-8601 UTC timestamp with timezone offset (`+00:00`).

### Local Sidecar State (`.{db_id}.state.json`)
Stored alongside the production SQLite file (e.g., `/path/to/.epicollect_master.state.json`) to track the last synced/published baseline for optimistic conflict detection:
```json
{
  "base_released_on": "2026-12-10T08:52:00.123456+00:00",
  "base_git_commit": "a1b2c3d4e5f67890abcdef1234567890abcdef12",
  "base_sha256_uncompressed": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
}
```

---

## 3. Composed Internal Architecture

`SQLiteReleaseAdapter` acts as a facade composing four single-responsibility internal collaborators:

1. **`_GitInspector`**
   * Operates on `code_repo_path`.
   * `is_clean() -> bool`: Runs `git status --porcelain`; returns `True` only if output is empty.
   * `head_commit() -> str`: Runs `git rev-parse HEAD`.
   * `is_ancestor(commit_sha: str) -> bool`: Runs `git merge-base --is-ancestor <commit_sha> HEAD`.
     * Exit code `0` $\rightarrow$ `True` (`HEAD` is equal to or newer than `commit_sha`).
     * Exit code `1` (not an ancestor) or `128` (commit unknown locally) $\rightarrow$ `False`.
2. **`_GitHubReleaseClient`**
   * Communicates directly with the GitHub REST API (e.g., via `httpx` or `requests`) using `github_token` (avoids shelling out to `gh` CLI).
   * Fetches release metadata, downloads/uploads assets, deletes/replaces assets on `{db_id}-latest`, and creates immutable `{db_id}-YYYY-MM-DD` releases.
3. **`_FileArchiveManager`**
   * Streaming SHA-256 hashing (handles large files without loading into RAM).
   * Streaming gzip compression and decompression.
   * Atomic file replacement (write/decompress to `.tmp`, verify SHA-256, `os.replace()` into target path).
   * SQLite WAL checkpointing (`PRAGMA wal_checkpoint(TRUNCATE)`) before hashing/uploading.
4. **`_StateTracker`**
   * Reads and writes `.{db_id}.state.json` atomically.

---

## 4. Public API & Lifecycles

### 4.1 Entry Point (`connect` classmethod)

`SQLiteReleaseAdapter.connect(...)` is the **sole public entry point** for obtaining an adapter instance. `__init__` should be treated as internal (doing pure attribute wiring with zero disk, Git, or network I/O).

```python
class SQLiteReleaseAdapter:
    @classmethod
    def connect(
        cls,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int,
        github_token: str,
        code_repo_path: Path | str,
        dev_mode: bool = False,
        create_if_missing: bool = False,
    ) -> "SQLiteReleaseAdapter": ...
```

#### Connection & Bootstrap Rules

* **Production Mode (`dev_mode=False`):**
  1. If `db_path` exists locally: return the adapter immediately (remote sync occurs on `read_path()`/`read()`, `write_path()`/`write()`, or explicit `sync()`).
  2. If `db_path` does **not** exist locally:
     * Query GitHub for `{db_id}-latest`.
     * **If remote exists:**
       1. Run the **Git Commit Ancestry Check** (`_GitInspector.is_ancestor(remote.git_commit)`). If `False`, raise **`StaleCodeError`** *without downloading the database*.
       2. Download `{db_id}.sqlite.gz`, verify `sha256_compressed`, decompress atomically to `db_path`, verify `sha256_uncompressed`, write the local sidecar, and return the adapter.
     * **If remote does NOT exist:**
       * If `create_if_missing=False` (default): raise **`DatabaseNotFoundError`**. *(This guard prevents typos in `db_id` from silently creating and publishing a brand-new empty database.)*
       * If `create_if_missing=True`:
         1. Verify `_GitInspector.is_clean()` is `True`; otherwise raise **`DirtyGitRepoError`**.
         2. Create a valid, empty SQLite database at `db_path` (open connection, set `PRAGMA journal_mode=WAL`, close).
         3. Compute hashes, generate `metadata.json` with current `HEAD` commit and UTC timestamp, and publish the initial `{db_id}-latest` release to GitHub.
         4. Write the local sidecar and return the adapter.

* **Development Mode (`dev_mode=True`):**
  * Determines sandbox path: `{db_path.parent}/.dev_sandbox/{db_id}.dev.sqlite`.
  * **Git checks (clean tree and commit ancestry) are completely skipped.**
  * If the sandbox file **already exists**: reuse it as-is (semi-permanent across script runs; no sync performed).
  * If the sandbox file does **not** exist:
    1. If production `db_path` exists locally: copy it to the sandbox path.
    2. Else if remote `{db_id}-latest` exists: download and decompress it directly to the sandbox path (skipping Git ancestry check).
    3. Else (neither local production nor remote exists):
       * If `create_if_missing=True`: create a valid, empty SQLite database directly at the sandbox path (does **not** create `db_path` or publish to GitHub).
       * If `create_if_missing=False`: raise **`DatabaseNotFoundError`**.

---

### 4.2 Git Commit Ancestry Check (Production Integrity Gate)

Before downloading or syncing any production database from GitHub, the adapter MUST verify that the developer's local analysis code is at least as new as the code that produced the remote dataset:

1. Fetch `{db_id}.metadata.json` from `{db_id}-latest`.
2. Read `remote_commit = metadata["git_commit"]`.
3. Run `_GitInspector.is_ancestor(remote_commit)` in `code_repo_path`.
4. If `False`: **abort immediately without downloading or modifying local files**, and raise **`StaleCodeError`** with an actionable message:
   > *"Local analysis repository at `{code_repo_path}` is behind remote release `{db_id}-latest` (commit `{remote_commit}`). Run `git pull` before accessing production data."*
5. In `dev_mode=True`, this check is bypassed.

---

### 4.3 Context Managers (Primary User Interface)

Context managers are split into two cleanly layered pairs:
1. **Core Tool-Agnostic Layer (`read_path()` / `write_path()`):** Handles all Git checks, syncing, `dev_mode` routing, WAL flushing, hashing, and publishing, yielding the active `Path` to the SQLite file. Any external library (SQLAlchemy, Alembic, DuckDB, Polars, etc.) plugs into this layer.
2. **Built-in `sqlite3` Layer (`read()` / `write()`):** Thin convenience wrappers built directly on top of `read_path()` / `write_path()` that open, manage transactions for, and close a standard `sqlite3.Connection`.

#### Core Layer: `read_path(sync: bool = True) -> Iterator[Path]`
* **Production Mode:**
  * If `sync=True`: calls `self.sync()` (runs the Git Commit Ancestry Check first, then downloads if remote is newer).
  * If `sync=False`: skips remote checks (supports offline reads).
  * Yields `self.db_path`. Never publishes on exit.
* **Dev Mode:**
  * Ignores `sync` flag (never syncs).
  * Yields the sandbox path (`{db_path.parent}/.dev_sandbox/{db_id}.dev.sqlite`).

#### Core Layer: `write_path() -> Iterator[Path]`
* **Caller Contract:** Any external library using `write_path()` MUST close all of its database connections/engines (e.g., `engine.dispose()` in SQLAlchemy) **before** exiting the `with` block so no file handles remain open during WAL checkpointing and hashing.
* **Production Mode:**
  1. **Fail Fast (Git Cleanliness):** Verify `_GitInspector.is_clean()`. If dirty, raise **`DirtyGitRepoError`** before yielding.
  2. **Sync & Ancestry Check:** Call `self.sync()` (enforces `StaleCodeError` check and pulls newer remote state if present).
  3. **Pre-Write Hash:** Record `pre_sha = sha256(db_path)`.
  4. **Yield Path:** Yield `self.db_path`.
  5. **On Exception:** Do **not** publish; re-raise exception. *(Callers using external libraries are responsible for rolling back their own transactions.)*
  6. **On Normal Exit:**
     * Briefly open a short-lived internal `sqlite3` connection to run `PRAGMA wal_checkpoint(TRUNCATE)` and close it, ensuring 100% of committed data from any external library is flushed into the main `.sqlite` file.
     * Compute `post_sha = sha256(db_path)`.
     * If `post_sha == pre_sha`: no data changed; exit silently without publishing.
     * If `post_sha != pre_sha`: call `self.save()`.
* **Dev Mode:**
  1. Skip all Git checks and remote syncs.
  2. Yield the sandbox path.
  3. On normal exit: run `PRAGMA wal_checkpoint(TRUNCATE)` on the sandbox file. Never publishes.

#### Convenience Layer: `read(sync: bool = True) -> Iterator[sqlite3.Connection]`
* Implemented directly on top of `read_path(sync=sync)`.
* Opens `sqlite3.connect(f"file:{active_path}?mode=ro", uri=True)` (enforcing read-only at the SQLite level), yields the connection, and closes it on exit.

#### Convenience Layer: `write() -> Iterator[sqlite3.Connection]`
* Implemented directly on top of `write_path()`.
* Opens a writable `sqlite3.Connection` to `active_path` and yields it.
* On exception: rolls back the transaction, closes the connection, and re-raises (preventing `write_path()` from publishing).
* On normal exit: commits the transaction and closes the connection *before* `write_path()` runs its WAL checkpoint, hash diff, and publish step.

---

### 4.4 Explicit Sync & Save Methods (Production Only)

#### `sync() -> bool`
* Raises **`DevModeError`** if `dev_mode=True`.
* Fetches remote `{db_id}-latest` `metadata.json`.
* Runs the **Git Commit Ancestry Check** $\rightarrow$ raises **`StaleCodeError`** if local code is behind.
* Compares remote `released_on` and `sha256_uncompressed` against local file/sidecar.
* If remote is newer and hashes differ: downloads, verifies checksums, atomically replaces `db_path`, updates sidecar, and returns `True`.
* Otherwise returns `False`.

#### `save() -> ReleaseMetadata`
* Raises **`DevModeError`** if `dev_mode=True`.
* **Step 1 — Clean Git Check:** Verify `_GitInspector.is_clean()`; else raise **`DirtyGitRepoError`**.
* **Step 2 — Checkpoint & Hash:** Ensure WAL is checkpointed (`PRAGMA wal_checkpoint(TRUNCATE)`). Compute `sha256_uncompressed`, compress to temp `{db_id}.sqlite.gz`, compute `sha256_compressed`.
* **Step 3 — Build Metadata:** Create `metadata.json` with current UTC `released_on`, local `HEAD` `git_commit`, and both SHA-256 hashes.
* **Step 4 — Remote Integrity & Conflict Check:** Fetch current remote `{db_id}-latest` metadata (if it exists):
  * Verify `_GitInspector.is_ancestor(remote.git_commit)` $\rightarrow$ else **`StaleCodeError`**.
  * Verify `remote.released_on < new_metadata.released_on` $\rightarrow$ else **`RemoteConflictError`**.
  * Verify `remote.sha256_uncompressed == sidecar.base_sha256_uncompressed` (if sidecar exists) $\rightarrow$ else **`RemoteConflictError`** (another user published while this process was running).
* **Step 5 — Publish Rolling Release (Clobber):** Upload `{db_id}.sqlite.gz` and `{db_id}.metadata.json` to `{db_id}-latest`, overwriting existing assets.
* **Step 6 — Update Sidecar:** Persist new `released_on`, `git_commit`, and `sha256_uncompressed` to `.{db_id}.state.json`.
* **Step 7 — Formal Immutable Snapshot Check:**
  * List all releases for `db_id` matching `{db_id}-YYYY-MM-DD` (excluding `{db_id}-latest`).
  * Find the most recent formal release's `released_on` timestamp.
  * If no formal release exists **OR** `(new_metadata.released_on - last_formal_date).days >= min_days_between_releases`:
    * Construct tag `{db_id}-{YYYY-MM-DD}` using today's UTC date.
    * If that tag does not already exist, create a new immutable release with the same `.sqlite.gz` and `.metadata.json` (**never clobber**).

---

### 4.5 Dev Mode Lifecycle Methods

#### `resync() -> None`
* Raises **`DevModeRequiredError`** if `dev_mode=False`.
* Deletes the current sandbox file and creates a fresh copy from local production `db_path` (or downloads `{db_id}-latest` if no local production file exists).

#### `purge() -> None`
* Raises **`DevModeRequiredError`** if `dev_mode=False`.
* Deletes the sandbox `.dev.sqlite` file (and any accompanying `-wal`/`-shm` files). Guaranteed never to touch `db_path`.

---

### 4.6 Inspection & Recovery Methods

* `status() -> AdapterStatus`: Returns a dataclass summarizing `db_id`, `dev_mode`, `active_db_path`, local SHA-256, remote SHA-256, remote `released_on`, local/remote `git_commit`, `is_git_clean`, and `is_code_up_to_date`.
* `list_releases() -> list[ReleaseInfo]`: Lists all GitHub releases for `db_id` (both rolling and formal snapshots) with dates and tags.
* `restore_snapshot(tag: str, dest_path: Path | str) -> Path`: Downloads and verifies a specific historical `{db_id}-YYYY-MM-DD` snapshot to a separate destination path for auditing or replay without touching production.

---

## 5. Exception Hierarchy

```text
SQLiteAdapterError (Exception)
├── DatabaseNotFoundError       # Neither local nor remote DB exists on connect(create_if_missing=False)
├── DirtyGitRepoError           # Uncommitted changes in code_repo_path during prod write/save/create
├── StaleCodeError              # Local HEAD is behind/missing remote release's git_commit
├── RemoteConflictError         # Remote changed since last sync or clock skew detected
├── DevModeError                # Prod-only operation (sync/save) called in dev_mode=True
├── DevModeRequiredError        # Dev-only operation (resync/purge) called in dev_mode=False
└── ChecksumMismatchError       # Downloaded/decompressed SHA-256 does not match metadata.json
```

---

## 6. Usage Examples

### First-Time Database Creation (`create_if_missing=True`)
```python
adapter = SQLiteReleaseAdapter.connect(
    db_path="data/master.sqlite",
    github_repo="my-org/survey-pipeline",
    db_id="master",
    min_days_between_releases=7,
    github_token=os.environ["GITHUB_TOKEN"],
    code_repo_path=".",
    create_if_missing=True,
)
```

### Standard Production Pipeline (`sqlite3` Convenience Layer)
```python
adapter = SQLiteReleaseAdapter.connect(
    db_path="data/master.sqlite",
    github_repo="my-org/survey-pipeline",
    db_id="master",
    min_days_between_releases=7,
    github_token=os.environ["GITHUB_TOKEN"],
    code_repo_path=".",
)

# Read (checks Git ancestry, syncs if newer, opens read-only)
with adapter.read() as conn:
    count = conn.execute("SELECT COUNT(*) FROM raw_captures").fetchone()[0]

# Write (checks clean Git + ancestry, syncs, commits, publishes if hash changed)
with adapter.write() as conn:
    conn.executemany("INSERT OR IGNORE INTO raw_captures VALUES (?, ?, ?)", new_rows)
```

### Using SQLAlchemy or Other External Libraries (`read_path()` / `write_path()`)
```python
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

# Automatically routes to production DB or dev sandbox, enforces Git/sync rules,
# checkpoints WAL, and publishes to GitHub on exit if the DB hash changed.
with adapter.write_path() as db_path:
    engine = create_engine(f"sqlite:///{db_path}")
    try:
        with Session(engine) as session:
            session.add(SurveyRecord(uuid="abc-123", site="North"))
            session.commit()
    finally:
        engine.dispose()  # Must close all handles before exiting write_path()
```

### Local Development / Experimentation
```python
dev_adapter = SQLiteReleaseAdapter.connect(
    db_path="data/master.sqlite",
    github_repo="my-org/survey-pipeline",
    db_id="master",
    min_days_between_releases=7,
    github_token=os.environ["GITHUB_TOKEN"],
    code_repo_path=".",
    dev_mode=True,
)

# Works with dirty Git tree; changes persist across runs in local sandbox only
with dev_adapter.write() as conn:
    conn.execute("UPDATE standardized_records SET site = 'TEST'")

# Reset sandbox back to fresh production copy, or delete it when done
dev_adapter.resync()
dev_adapter.purge()
```

---

## 7. Developer Implementation & Test Checklist

* [ ] **Git Ancestry Tests:** Verify `StaleCodeError` is raised without downloading when `remote.git_commit` is ahead of local `HEAD`, on another branch, or unknown locally (exit code 128). Verify `dev_mode=True` bypasses this check.
* [ ] **`connect()` & Creation Safety Tests:** Verify `connect(create_if_missing=False)` raises `DatabaseNotFoundError` when neither local nor remote exists; verify `connect(create_if_missing=True)` creates an empty DB and publishes `{db_id}-latest` in prod mode (or creates an empty local sandbox only in `dev_mode=True`), and connects normally if the DB already exists.
* [ ] **Path-Layer & External Library Tests:** Verify `read_path()` and `write_path()` yield the correct path in both prod and `dev_mode=True`, checkpoint WAL after an external connection writes and closes, and publish only when the file hash changes.
* [ ] **WAL Flushing:** Confirm `PRAGMA wal_checkpoint(TRUNCATE)` runs before hashing so `.sqlite` contains 100% of committed rows and no data is stranded in `-wal`.
* [ ] **No-Op Write Test:** Verify a `write()` or `write_path()` block that makes no net changes does not trigger a GitHub upload.
* [ ] **Conflict Detection:** Simulate a second user updating `{db_id}-latest` between `sync()` and `save()`, confirming `RemoteConflictError` is raised.
* [ ] **Formal Snapshot Cadence:** Mock timestamps to confirm `{db_id}-YYYY-MM-DD` is created only when `>= min_days_between_releases` have elapsed and never clobbers an existing tag.
* [ ] **Dev Mode Isolation:** Verify `write()`, `write_path()`, `resync()`, `purge()`, and `connect(dev_mode=True, create_if_missing=True)` never modify `db_path` or make write calls to GitHub.