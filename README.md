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

### Composable pipeline

```python
from pathlib import Path

from eco_pipeline import (
    ConfigField,
    Pipeline,
    ReadTable,
    SiteConfig,
    Step,
    StepConfig,
    Workflow,
    WriteTable,
)
from eco_pipeline.interfaces import FieldSpec

pipe = Pipeline("data", run_label="survey")
pipe.register_site_config(SiteConfig(org_name="Example Trust", client_repo="example/trust-data"))

db = pipe.register_database("records", db_id="records")
field_data = db.register_tableset("field_data")
samples = field_data.register_table(
    "samples",
    schema=[
        FieldSpec("id", "str", nullable=False, pk=True),
        FieldSpec("count", "int", nullable=False),
    ],
)
report = pipe.local_file("output/summary.txt")


def collect(items: WriteTable) -> dict[str, int]:
    items.replace_rows([{"id": "S-001", "count": 3}])
    return {"rows": 1}


def summarise(items: ReadTable, report: Path, config: StepConfig) -> None:
    rows = items.fetch_dicts()
    label = config.require("label")
    report.write_text(f"{label}: {len(rows)} rows\n", encoding="utf-8")


pipe.register_workflow(
    Workflow(
        "survey",
        [
            Step("collect", {}, {"items": samples}, collect),
            Step(
                "summarise",
                {"items": samples},
                {"report": report},
                summarise,
                config={"label": ConfigField("label", "str", default="Survey summary")},
            ),
        ],
    )
)
pipe.run_workflow("survey")
```

Inspect the topology or manage per-machine configuration from the CLI:

```bash
python3 -m eco_pipeline.cli --app my_project.pipeline:build --data-root data describe survey
python3 -m eco_pipeline.cli --app my_project.pipeline:build --data-root data config show
```

### Standalone release adapter

The lower-level SQLite release handle remains available directly:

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
