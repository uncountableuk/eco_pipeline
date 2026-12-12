# Logging service (engine side)

First draft — for iteration in `eco#7`. The dual-sink design locked on #27
(per-run JSONL + console mirror + stable codes).

## Sinks

```python
log = RunLog(logs_dir, run_label, render="auto")  # auto -> notebook if detectable else cli
log.info("load.complete", stage="load", data={...})
log.warn("FROZEN_SKIP", stage="load", data={"table":..., "version":..., "skipped": n})
with log.span("transform", version="ec5-package-8"): ...
log.path  # the run's JSONL file — the AI reads this, not the DB
```

- Every run opens `logs/<timestamp>-<host>-<label>.jsonl`; entries are one JSON object per
  line (`ts, level, code, stage, message, data`). `message` is human prose; `code + data`
  is the machine contract.
- The same stream feeds a console renderer (plain progress for bash, rich pretty-format for
  notebooks — engine ships both). Humans and agents read the same truth.
- `logs_dir` arrives at pipeline init and obeys dev-routing like all client paths.
  Retention: prune files older than 30 days / beyond 200 runs (configurable).

## Code registry (initial; eco publishes, consumers map to actions)

`FROZEN_SKIP, HASH_IDENTICAL_SKIP, CORRECTION_APPLIED, MEDIA_PLACEHOLDER_SUBSTITUTED,
MEDIA_MISSING, TRANSFORM_MAPPING_MISSING, TRANSFORM_VALIDATION_FAILED, PARITY_MISMATCH,
FETCH_REUSED_TODAY, FREEZE_COLLAPSE, SCHEMA_MIGRATION, RUN_FAILED`. Codes are stable
API: renaming one is a breaking change noted in the changelog. Consumers (GG skills) map
codes → {info, warn-user, raise-issue}; `ERROR` always fails the run.

## Rotation and robustness

No single ever-growing app log (runs would interleave and agents would grep); per-run files
*are* the rotation story, via age/count pruning. Writes are line-buffered JSON so a killed
run still leaves a readable partial. Log content never includes secrets (env values are
redacted by key-name convention at the call site).
