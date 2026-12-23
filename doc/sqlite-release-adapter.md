# SQLite Release Adapter — usage

`SQLiteReleaseAdapter` keeps one local SQLite file as a durable System of
Record and syncs it through GitHub Releases. Rolling tag
`{db_id}-latest` always holds the newest state; `{db_id}-YYYY-MM-DD`
tags are immutable snapshots cut every `min_days_between_releases`
days (default 7) once the bytes actually changed.

Spec: `doc/elt/` (canonical ELT set; the old design-blueprints folder was removed).

## Quick start

```python
import os
from eco_pipeline import SQLiteReleaseAdapter

adapter = SQLiteReleaseAdapter.connect(
    db_path="data/master.sqlite",
    github_repo="my-org/my-repo",
    db_id="master",
    github_token=os.environ["GITHUB_TOKEN"],
    code_repo_path=".",
    create_if_missing=True,  # first run only: publishes the empty DB
)
```

`connect` is the only entry point. With a local database present it
returns immediately (sync happens on first read/write). Without one it
downloads `{db_id}-latest` after verifying your checkout is at least as
new as the code that published it (`StaleCodeError` otherwise — run
`git pull`, nothing is downloaded). `create_if_missing=True` publishes
a fresh empty database instead of raising `DatabaseNotFoundError`;
without it, typos in `db_id` can never conjure an empty release.

## Reading and writing

Built-in `sqlite3` layer:

```python
with adapter.read() as conn:
    (count,) = conn.execute("SELECT COUNT(*) FROM t").fetchone()

with adapter.write() as conn:
    conn.execute("INSERT INTO t VALUES (?)", ("b",))
# commit -> WAL checkpoint -> publish to {db_id}-latest if bytes changed
```

Any other library plugs into the path layer. Close every handle before
leaving the block:

```python
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

with adapter.write_path() as db_path:
    engine = create_engine(f"sqlite:///{db_path}")
    try:
        with Session(engine) as session:
            session.add(...)
            session.commit()
    finally:
        engine.dispose()  # must run before exiting write_path()
```

Rules enforced on `write_path` entry (production): clean Git tree
(`DirtyGitRepoError` otherwise), then `sync()` (ancestry + pull). On a
clean exit the WAL is checkpointed and the file re-hashed — no byte
change means no upload. Exceptions propagate with no publish. `read()`
opens `mode=ro`, so writes fail at the SQLite level.

## Local development

```python
dev = SQLiteReleaseAdapter.connect(..., dev_mode=True)
with dev.write() as conn:
    conn.execute("UPDATE t SET v = 'TEST'")
dev.resync()  # reset sandbox from production (or the remote release)
dev.purge()   # delete the sandbox copy
```

Dev mode uses `{db}.parent/.dev_sandbox/{db_id}.dev.sqlite`: semi-
permanent across runs, skips every Git check, never syncs, never
publishes.

`LocalReleaseAdapter` (local-only tablesets, `publish_to_github=False`)
mirrors the same sandbox contract with `dev_mode=True`: reads and writes
route to the same `.dev_sandbox/<db_id>.dev.sqlite`, seeded
copy-on-write from the local production `.sqlite` when present, with
`resync()`/`purge()` and no mutation of production local data.

## Inspection & recovery

```python
status = adapter.status()          # local/remote SHAs, commits, clean, fresh
releases = adapter.list_releases() # rolling + dated snapshots
adapter.restore_snapshot(f"{adapter.db_id}-2026-01-01", "audit/copy.sqlite")
```

`restore_snapshot` verifies checksums and never touches production.

## Live end-to-end proof

Unit tests never touch the network (`make test` uses a fake in-process
GitHub server). The live proof is opt-in and self-cleaning:

```bash
GH_TOKEN="$ECO_PIPELINE_TOKEN" make e2e
```

It publishes throwaway `e2e-probe-*` releases with tiny synthetic
databases, round-trips them, then deletes every release, tag, and asset
it created and asserts the repo is clean. Never point E2E at real data.
