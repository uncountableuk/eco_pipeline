# eco_pipeline

Generic, stdlib-only Python pipeline engine for ecologist workflow pipelines.

`eco_pipeline` provides a reusable ELT layer for conservation and wildlife
survey projects: SQLite systems of record synced through GitHub Releases,
canonical raw-store staging with freeze and quarantine rules, size-rolling
media archives, Epicollect export ingestion, `rclone`-backed cloud folders, and
secret-redacted JSONL run logs. Project-specific forms, schemas, mappings, and
reports stay in the consuming project repository.

## Requirements

- Python 3.14+
- No third-party runtime dependencies — the engine imports only the Python
  standard library (`tests/test_stdlib_guard.py` enforces this).

## Install

Install from a pinned release tag:

```bash
pip install git+https://github.com/uncountableuk/eco_pipeline.git@v0.2.1
```

## Quickstart

```python
import os

from eco_pipeline import SQLiteReleaseAdapter

adapter = SQLiteReleaseAdapter.connect(
    db_path="data/survey.sqlite",
    github_repo="my-org/my-survey-data",
    db_id="survey",
    github_token=os.environ["GITHUB_TOKEN"],
    code_repo_path=".",
    create_if_missing=True,
)

with adapter.write() as conn:
    conn.execute("CREATE TABLE IF NOT EXISTS surveys (id TEXT PRIMARY KEY)")
    conn.execute("INSERT OR REPLACE INTO surveys VALUES (?)", ("S-001",))

with adapter.read() as conn:
    rows = conn.execute("SELECT id FROM surveys").fetchall()
```

Pass credentials through environment variables or a secret store; never commit
tokens or paste them into issues.

## Documentation

- [`doc/elt/README.md`](doc/elt/README.md) — canonical ELT specification set
  (interfaces, raw store, tables, media, composition/configuration/cache,
  logging, testing, and the consumer guide).
- [`doc/sqlite-release-adapter.md`](doc/sqlite-release-adapter.md) — usage
  guide for SQLite systems of record on GitHub Releases.
- [`doc/elt/consumer-guide.md`](doc/elt/consumer-guide.md) — how a project
  repository consumes the engine and its skills.

## Development

The repository ships a standalone devcontainer (`.devcontainer/`) with Python
3.14, `rclone`, the GitHub CLI, and pre-commit hooks; opening the folder in
VS Code or Codespaces is sufficient — no project secrets are required.

Local commands use the same entrypoints as CI:

```bash
make install
make lint
make mypy
make test
make coverage-gate
make sync && make sync-check
```

Unit tests are fully offline (in-process fakes, no network calls). The opt-in
live E2E suite publishes and deletes throwaway releases with tiny synthetic
databases:

```bash
GH_TOKEN="<token>" make e2e
```

It targets `uncountableuk/eco_pipeline` by default; set
`ECO_PIPELINE_E2E_REPO=owner/repo` to run it against a fork. Never point E2E at
real survey data.

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the contributor workflow.

## Skills

The canonical AI methodology and skills library lives in
[`ai-tools/`](ai-tools/) and is consumed by project repositories as an upstream
skills source.

## Security

Report vulnerabilities through GitHub Private Vulnerability Reporting only —
see [`SECURITY.md`](SECURITY.md).

## License

MIT — see [`LICENSE`](LICENSE). Copyright (c) 2026 Uncountable.uk.
