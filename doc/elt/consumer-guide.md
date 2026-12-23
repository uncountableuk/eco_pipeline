# Consumer bootstrap: code + docs + skills (engine)

Part of the [ELT set](README.md). How `eco_pipeline` reaches an ecologist's analysis repo.

## What ships

`eco_pipeline` installs as a stdlib-only Python package from a pinned release tag:

```bash
pip install git+https://github.com/uncountableuk/eco_pipeline.git@v0.2.1
```

The repository also carries canonical docs (`doc/`) and the generic AI skills library
(`ai-tools/`); consuming projects can either install the package or check out this repo as
a workspace sibling when they want the skills and local paths side by side. Docs and skills
version with the code they describe.

## Consumer repo layout

```text
analysis-repo/
  AGENTS.md            # own rules + imports from eco ai-tools/ + own skills/
  skills/              # consumer skills (workflow choices, code->action map)
  src/project/
    pipeline.py        # SiteConfig, assets, Steps, Workflows + CLI factory
    steps/             # thin Step adapters: read handles -> helpers -> write handles
    queries.py         # shared read-only SQLite query helpers
    domain/            # pure validation/enrichment/transform functions
    reports/           # pure programmatic report builders (atomic writes)
  tests/               # golden fixtures + offline unit tests
```

- `pipeline.py` exports a `build(data_root, dev_mode=False) -> Pipeline` factory (or
  equivalent) so the engine CLI can load it with `--app project.pipeline:build`.
- Steps keep I/O on injected handles (`ReadTable`, `WriteTable`, `Path`, media/sheet
  handles) and options on `ConfigField`/`StepConfig`; domain logic stays in plain
  functions testable without a `Pipeline`.
- The engine never inlines consumer concepts (no forms, Drive IDs, or surveys), so the
  same checkout serves unrelated wildlife projects — only client code differs.
- **Skills contract** (what engine guarantees skill authors): stable log-code registry
  (`logging.md`); stable registration/run APIs with changelog-noted deprecations; every
  operable behaviour (single-writer lock, ordered loads, freeze ceremony, no-op normality,
  media patience) restated in the consumer's skills doc, never buried in code.

See also: `logging.md` (codes) · `pipeline.md` (stages) · `composition.md`
(Step/Workflow, config, cache, CLI) · `testing.md`.
