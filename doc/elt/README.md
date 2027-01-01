# ELT spec set — index (engine)

Part of `uncountableuk/eco_pipeline`, `doc/elt/`. Cold-reader rule: these docs
are implementable with no knowledge of any issue thread. Decision history lives
in the repository's issues and pull requests; it explains *why*, never required
to build.

## The object model (read this first — every doc below uses these names)

The client touches a small graph, all rooted at one entry point:

```python
from eco_pipeline import (
    ConfigField, Database, Pipeline, SiteConfig, Step, Workflow,
)

pipe = Pipeline(data_root, dev_mode=False, ...)         # no storage opinions
pipe.register_site_config(SiteConfig(
    org_name="Example Trust",
    client_repo="example/trust-data",
    rules={"min_individuals_per_sample": 3},
))

records = pipe.register_database("records", db_id="records",
                                   publish_to_github=True,
                                   github_token=os.environ["GITHUB_TOKEN"])
field_data = records.register_tableset("field_data")
samples = field_data.register_table("samples", schema=[...])  # list[FieldSpec]
view = field_data.register_view("samples_view", "SELECT ...")

gdrive = pipe.register_cloud_folder(GoogleDrive(auth=...), local_dir="gdrive",
                                    remote_id="<folder-id>", sync_type="twoway")
inputs = gdrive.subdir("inputs")
report = gdrive.file("output/report.txt")

step = Step(
    "write_report",
    inputs={"samples": samples},
    outputs={"report": report},
    fn=write_report,
    config={"period": ConfigField("period", "str", required=True)},
)
pipe.register_workflow(Workflow("reporting", [step]))
pipe.run_workflow("reporting", overrides={"period": "2026"})
```

`TableSet` also keeps a backwards-compatible flat registration path:
`pipe.register_tableset("survey_data", db_id="survey-data", ...)` creates one
concrete `TableSet` backed by a `Database` lifecycle. `Database` owns one
physical `.sqlite` file and release/sandbox lifecycle, `TableSet` is a logical
namespace inside it, and `Table` is the atomic step input/output currency.
`ReadTable`/`WriteTable` are injected handles; local files resolve to `Path`
assets; `MediaReader`/`MediaWriter` and `SheetTabSink` wrap media and Sheets
sinks; source clients bind the run log/clock.

Configuration is registered in code (`SiteConfig` identity/rules; per-step
`ConfigField` schemas) and operator values persist per machine in SQLite
`ConfigStore`. `StepCache` stores per-step digests salted automatically by the
`SiteConfig` and resolved `StepConfig` digests. Every asset, `Step`,
`Workflow`, and `Pipeline` exposes deterministic Markdown/Mermaid `.describe()`
output, and `python -m eco_pipeline.cli` provides `run`, `config`, and
`describe`.

Everything else — `RawStore`, orchestrator internals, media backfill,
triggers, `rclone`, shard routing, the six-phase workflow runner — lives behind
those calls and is specified only here.

## Reading orders

- **Cold start:** this index → `interfaces.md` (the complete contract) →
  `elt-principles.md` → `pipeline.md` → `composition.md` → the service your
  task touches.
- **Engine implementer:** `interfaces.md` → `pipeline.md` → `composition.md` →
  `tables.md` → `raw-store.md` → `transform-orchestrator.md` → `media.md` →
  `cloud-folders.md` → `logging.md`; `consumer-guide.md` + `testing.md` last.

## Docs

| Doc | Owns |
|---|---|
| `interfaces.md` | Canonical surface: value objects, ABCs, protocols, full class APIs |
| `elt-principles.md` | Generic ELT principles, non-goals, terminology, dependency posture |
| `pipeline.md` | `Pipeline`: registry, run methods, transaction/publish rules, factories |
| `composition.md` | `Database`/`TableSet`/`Table`, assets/handles, `Step`/`Workflow`, six-phase runner, config/store/cache, CLI and `.describe()` |
| `tables.md` | `TableSet`/`Table`/`DataSource` lifecycle, ordering, managed writes |
| `cloud-folders.md` | Providers, registered folders, sync semantics, dev remotes, local assets |
| `raw-store.md` | `RawStore`: tables, triggers, canonicalisation, load rule, hydration, receipts |
| `transform-orchestrator.md` | Free-form mapping execution, validation, swap migration, scoped runs |
| `media.md` | `media_index`, size-rolling archives, pending/backfill, `serve`, placeholders, retry |
| `logging.md` | `RunLog`: JSONL, code registry (`<PROJECT>_*`), redaction, retention |
| `dashboard.md` | Dashboard server, multi-pipeline registry/switcher, scoped routes, UIBlock kit |
| `testing.md` | Seams, verification matrix, CI gates |
| `consumer-guide.md` | Distribution, bootstrap assembly, skills contract, pinning |
