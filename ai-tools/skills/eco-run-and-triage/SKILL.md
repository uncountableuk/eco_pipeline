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

**[eco-run-and-triage · Step 2: run]** Explicit flow, never shortcuts:
`sync_cloud_folders()` (pull) → tableset `load_all()` in `set_tableset_order`
→ reports/probes → `publish_outputs()` (guarded: every tableset consumable,
else fail loudly). `run_all()` shares the code path — prefer the explicit
steps so a failure names its stage. The exit sync runs in a `finally`
(best-effort, logged) so a `RUN_FAILED` JSONL still reaches the remote.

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
- Phase-5+ estimators (parity, cutover) are separate workflows — this one
  ends at a verified, reported run.
