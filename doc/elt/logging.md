# `RunLog` — logging service (engine)

Part of the [ELT set](README.md). Dual-sink run logging: humans and agents read the same
truth. Obtained as `pipe.log`.

## Sinks

```python
log = RunLog(logs_dir, run_label, render="auto", clock=None)  # auto -> notebook if detectable else cli
log.info("load.complete", stage="load", data={...})
log.info("BALLAST_SKIP", stage="load", data={"table":..., "version":..., "skipped": n})
with log.span("transform", version="ec5-package-8"): ...
log.path  # this run's JSONL file — the AI reads this, never the DB
```

- Every run opens `logs/<timestamp>-<host>-<label>.jsonl`; one JSON object per line
  (`ts, level, code, message, data`). `message` is prose; `code + data` is the machine
  contract. The same stream feeds a console renderer (plain bash / rich notebook).
  `with log.span(name, **ctx)` emits `span_start` on entry and `span_end` on clean exit
  (both carrying the context); an exception emits `span_error` with the redacted
  exception type + message + traceback instead of `span_end`.
- `logs_dir` defaults dev-aware (`logs/` in prod, `logs-dev/` in dev — dev runs never
  mix into the prod tree); pass an explicit `logs_dir` to relocate. To ride the
  exit-sync upload, point it under a synced folder (e.g. `logs_dir="gdrive/logs"`).
  `Pipeline` threads its injected `Clock` into the log (stamp, `ts`, prune).
  Retention: prune beyond 30 days /
  200 runs (configurable). Line-buffered writes — a killed run leaves a readable partial.
- `emit(code, level, message, data)` — available inside `map_fn` as the optional second
  argument (`map_fn(rows)` or `map_fn(rows, emit)`), and to all client orchestration code
  via `pipe.log`. Engine codes are bare (`BALLAST_SKIP`, …); client factories and pipeline
  scripts emit `<PROJECT>_*` codes (e.g. `ACME_CORRECTION_APPLIED`) — namespaced, documented
  in the consumer's skills doc, outside the engine sync test.
- Secrets are redacted **centrally in `RunLog`** (key-name patterns plus the values passed
  via `secrets_to_redact` at `Pipeline` construction). Default patterns (case-insensitive):
  `secret`, `token`, `passwd`/`password`, `api[_-]?key`, `auth`, `bearer`, `session`;
  replacement token `"[REDACTED]"`; scrubbing is recursive over dicts, lists, and strings —
  including exception messages and tracebacks. `log.add_secrets(...)` registers
  late-discovered values (e.g. refreshed Google OAuth bearer tokens). Call-site discipline is not relied upon —
  one forgotten `data=cfg` must not survive the Drive sync.

## Code registry (stable API — renaming is a breaking change)

`BALLAST_SKIP (INFO)` · `FROZEN_WRITE_REJECTED (WARN)` · `HASH_IDENTICAL_SKIP (INFO)` ·
`MEDIA_PLACEHOLDER_SUBSTITUTED (WARN)` · `QUARANTINE_ROW (WARN)` ·
`MEDIA_MISSING (WARN)` · `MEDIA_FETCH_RETRYABLE (WARN)` · `MEDIA_BACKFILL_STARTED (INFO)` ·
`MEDIA_SHARD_PUBLISHED (INFO)` · `MEDIA_BACKFILL_COMPLETE (INFO)` ·
`TRANSFORM_MAPPING_MISSING (ERROR)` ·
`TRANSFORM_VALIDATION_FAILED (ERROR)` · `PARITY_MISMATCH (ERROR)` ·
`FETCH_REUSED_TODAY (INFO)` · `FREEZE_COLLAPSE (INFO)` · `SCHEMA_MIGRATION (WARN)` ·
`RUN_FAILED (ERROR)` · `ORPHAN_ROW_DROPPED (INFO)` ·
`TRANSFORM_SCOPED (INFO)` · `LOG_PRUNED (INFO)` · `PRUNE_REMOTE (INFO)` ·
`RAW_MIRROR_PRUNED (INFO)` · `RECORD_CORRECTION_APPLIED (INFO)` ·
`GSHEETS_WORKBOOK_FETCHED (INFO)` · `GSHEETS_TAB_PUBLISHED (INFO)` ·
`SHEET_PUBLISH_SKIPPED_DEV (INFO)` · `WORKFLOW_STARTED (INFO)` ·
`WORKFLOW_COMPLETED (INFO)` · `CONFIG_UPDATED (INFO)` · `DASHBOARD_ACTION_EXECUTED (INFO)` ·
`RELEASE_UPLOADED (INFO)` · `RELEASE_DOWNLOADED (INFO)` · `RELEASE_RECOVERED (WARN)` ·
`PUBLISH_DEFERRED (INFO)` · `GITHUB_RATE_LIMITED (WARN)` ·
`EPICOLLECT_TOKEN_REFRESHED (INFO)` · `EPICOLLECT_PROJECT_FETCHED (INFO)` ·
`EPICOLLECT_EXPORT_FETCHED (INFO)` · `EPICOLLECT_PULL_PACKED (INFO)` ·
`EPICOLLECT_MEDIA_FETCHED (INFO)` · `EPICOLLECT_MEDIA_MISSING (INFO)` ·
`EPICOLLECT_MEDIA_SKIPPED_STALE (INFO)` · `EPICOLLECT_RATE_LIMITED (WARN)`.
Routine ballast skips log at INFO (thousands of normal skips must
never train anyone to ignore warnings); `ERROR` always fails the run. Consumers map codes →
actions in their own documentation.

See also: `pipeline.md` (log ownership) · `consumer-guide.md` (skills contract).
