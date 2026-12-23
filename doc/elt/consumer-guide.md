# Consumer bootstrap: code + docs + skills (engine)

Part of the [ELT set](README.md). How `eco_pipeline` reaches an ecologist's analysis repo.

## What ships

The repo *is* the distribution — checked out alongside the analysis repo (workspace second
root), it carries `src/` (runtime), `doc/` (these canonical specs) and
`ai-tools/` (skills library). No packaging step, no registry: docs and skills version with
the code they describe.

## Consumer assembly (consumer-owned)

```text
analysis-repo/
  AGENTS.md            # own rules + imports from eco ai-tools/ + own skills/
  skills/              # consumer skills (single-writer, ordered loads, code->action map)
  eco_pipeline/        # checkout, commit-pinned (floating only by explicit recorded decision)
```

- The engine never inlines consumer concepts (no forms, no Drive IDs, no surveys), so the
  same checkout serves unrelated wildlife projects — only contract code differs.
- **Skills contract** (what engine guarantees skill authors): stable log-code registry
  (`logging.md`); stable registration/run APIs with changelog-noted deprecations; every
  operable behaviour (single-writer, ordered loads, freeze ceremony, no-op normality, media
  patience) restated in the consumer's skills doc, never buried in code.

## Implementation sequencing

Build in four risk-retiring slices: (1) core tabular loop (`RunLog` + `RawStore` +
orchestrator, no `rclone`, no media — replay against local files); (2) cutover parity +
schema-drift guard; (3) decoupled Stage-4 `Media`; (4) `ProjectFolder` (`rclone`) +
freeze-collapse. Implementation issues are cut along these lines; Slice 1 starts by
encoding the canonical contracts (`Pipeline` surface incl. `ReleaseAdapterFactory` matching
the real db_id-bound adapter API, protocols, DDL in `pipeline.md`, `raw-store.md`,
`transform-orchestrator.md`, `media.md`) as `interfaces.py` + `schema.sql`
with the Slice 1 harness from `testing.md` (triggers, atomic rollback, rebuild-equivalence,
redaction) standing first.

See also: `logging.md` (codes) · `pipeline.md` (stages) · `composition.md`
(Step/Workflow, config, cache, CLI) · `testing.md`.
