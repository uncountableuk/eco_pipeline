# Consumer bootstrap: skills + docs (engine side)

First draft — for iteration in `eco#7`. How `eco_pipeline` reaches an ecologist's analysis
repo so analyses build on the rock-solid base — the "everything to the right" story.

## What ships

The engine repo is consumed whole (checked out alongside the analysis repo, e.g. workspace
second root): `src/` (runtime), `doc/` (these specs + blueprint background), `ai-tools/`
(skills library + project profile). No packaging step, no registry — a git checkout *is*
the distribution, so docs and skills version with the code they describe.

## Consumer assembly (consumer-owned)

```text
analysis-repo/
  AGENTS.md            # consumer assembles: own rules + imports from eco ai-tools/ + own skills/
  skills/              # consumer skills (single-writer, ordered loads, code->action map, ...)
  eco_pipeline/        # checkout (commit-pinned; floating only by explicit decision)
```

- The consumer's `AGENTS.md` imports engine skill content and mixes project rules (GG's
  `ecologist-skills.md` is the reference instance). Import mechanics per TUI (as today);
  drift between engine version and consumer specs is resolved by the pin, not by luck.
- **Pinning:** commit-pin by default; floating (`main`) only by explicit operator decision
  with the risk recorded on the consumer's issue. (Open point carried for implementation.)
- Engine never inlines consumer concepts, so the same checkout serves unrelated wildlife
  projects: only the consumer's contract code (tables, versions, mappings, folder IDs)
  differs.

## Skills contract (what the engine guarantees to skill authors)

- Stable log-code registry (see `logging-service.md`) — skills match on codes, not prose.
- Stable orchestrator/registration APIs with deprecation notes in the changelog.
- Every behaviour a skill depends on (single-writer, ordered loads, freeze ceremony,
  no-op normality) is restated in the consumer-facing doc above, not buried in code.
