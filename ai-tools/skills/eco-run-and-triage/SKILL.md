---
name: eco-run-and-triage
description: Run a pipeline in dev or prod and triage the outcome — single-writer rule, RunLog-only reading, plain-English follow-ups, quarantine without touching frozen raw.
scope: generic
technology: eco-pipeline
requires: workflow-contract, issue-management
---

# Eco Run and Triage (operational workflow)

The generic base for every pipeline run (consumer repositories
specialise it with their own run workflows). Running is executing;
triaging is reading. The agent never edits data to fix a run — it
reports, the operator decides.

## Session protocol

Follow `session-protocol`: open with `**[eco-run-and-triage · Step 1: mode]**`,
banner every step. Runs are recorded against the issue that ordered them.

## Steps

**[eco-run-and-triage · Step 1: mode]** Dev or prod — stated explicitly, never
assumed. Dev (`dev_mode=True`, fake or dev remotes, temp or `-dev` trees) for
rehearsal; prod only on operator order with the runbook. One writer at a time:
overlapping runs against the same `data_root` are refused, never queued.

**[eco-run-and-triage · Step 2: run]** Prefer a registered `Workflow` through
`pipe.run_workflow(name, ...)` or `python -m eco_pipeline.cli --app ...
--data-root ... [--dev|--prod] run <workflow> [--set [step.]key=value ...]
[--no-cache] [--ephemeral-outputs] [--strict-quarantine] [--summary-out PATH]`.
The six-phase runner acquires `PipelineLock`, pulls every registered cloud
folder, syncs touched published databases, checks external prerequisites
(`MissingPrerequisiteError`), runs steps sequentially over deferred write
sessions (local `.wf-bak` restored on failure), refuses to publish unless every
touched database is consumable, publishes media shards before databases,
pushes folders, prunes scoped keep-manifest outputs, and releases the lock.
Legacy explicit flows (`sync_cloud_folders()` → `load_all()` in
`set_tableset_order` → reports → `publish_outputs()`) remain valid for
incremental migration; `run_all()` shares the same code path.

**[eco-run-and-triage · Step 3: read the log]** Read ONLY `pipe.log.path`
(JSONL: `ts, level, code, message, data`) — never the DB for run outcome.
Translate engine codes to plain ecologist English:
- `QUARANTINE_ROW` (WARN) → "N rows need your eyes" (which table/version,
  examinable in `raw_quarantine`, valid rows already flowed).
- `MEDIA_PLACEHOLDER_SUBSTITUTED` / `MEDIA_MISSING` (WARN) → which photos
  are placeholders/absent and whether a revisit is owed.
- `FROZEN_WRITE_REJECTED` (WARN) → something wrote to a frozen package;
  treat as an alarm, not a task.
- `TRANSFORM_VALIDATION_FAILED` (ERROR) → the run failed; the receipt,
  not the tables, says where.
- `FETCH_REUSED_TODAY` / `HASH_IDENTICAL_SKIP` (INFO) → routine reuse,
  thousands are normal; never alarm.
- `WORKFLOW_STARTED` / `WORKFLOW_COMPLETED` (INFO) → workflow boundary
  markers; `CONFIG_UPDATED` (INFO) → persisted operator config changed.
- `span_error` / `RUN_FAILED` (ERROR) → a step or phase failed and halted;
  deferred publishes never happened and `.wf-bak` restored local databases.

**[eco-run-and-triage · Step 4: quarantine without touching frozen raw]**
Inspect `raw_quarantine` (payload + `error_code` + `error_detail`) via
read-only queries. Triage each row: fix the SOURCE (field app, export,
factory map) and re-run — never hand-edit `raw`, never mutate a frozen
version. Resolved rows are fixed by a new run superseding them, not by
deleting quarantine rows. Unresolvable rows stay quarantined and loudly
listed — silent drops are the only failure.

## Options (surface the relevant ones at every step)

- Dev or prod unclear → ask explicitly; never assume. Default to dev.
- Second writer detected (lock held, parallel run) → refuse the run, never queue behind it.
- Quarantine rows need eyes → list table/version/counts + first payloads, propose source fixes, stop.
- Live failure (`TRANSFORM_VALIDATION_FAILED`, `RUN_FAILED`) → cite the receipt and span, propose the fix as a new issue.
- Clean run → post the receipt summary and stop.
- Talk about the process → `pause`. Leave entirely → `abort`.

## Rules

- Secrets stay redacted: `RunLog` scrubs centrally, but triage output
  posted to issues must never include tokens or raw credential blocks.
- Dev runs never touch prod trees or prod remotes (`dev_mode` routing is
  fail-loud; mixed trees stop the run, never warn-and-continue).
- Inspect configuration with `cli config show` and topology with `cli
describe` before blaming a step; configuration is `SiteConfig` + per-step
`ConfigField` values in per-machine `ConfigStore`, never env vars.
- Estimators (parity, cutover) are separate workflows — this one ends at a
  verified, reported run.
