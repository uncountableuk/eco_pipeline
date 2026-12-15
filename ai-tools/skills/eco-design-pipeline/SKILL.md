---
name: eco-design-pipeline
description: Bootstrap a new wildlife survey pipeline — quiz the ecologist, inspect a sample export, scaffold TableSets, FieldSpecs, map_fns, and golden fixtures.
scope: generic
technology: eco-pipeline
requires: workflow-contract, issue-management, testing, implementation
---

# Eco Design Pipeline (workflow)

Bootstrap for a new wildlife project on the eco engine (`connectedblue/eco_pipeline`).
The operator is an ecologist (or an AI assisting one) with survey exports in hand —
Epicollect5, KoboToolbox, Fulcrum, Survey123, bat-acoustic CSVs, Camtrap DP —
not a software project. Quiz in plain language, inspect one real sample, and
scaffold a running `dev_mode` pipeline before any production wiring.

## Session protocol

Follow `session-protocol`: open with `**[eco-design-pipeline · Step 1: survey shape]**`,
banner every step, `**[agent aside]**` for remarks, pause/resume/abort honored.
Plan lives in the issue (`issue-management` rule 1) before scaffolding.

## Steps

**[eco-design-pipeline · Step 1: survey shape]** Quiz the ecologist — one question
at a time, no jargon:
1. What did you survey (quadrats, transects, deployments, traps) and what repeats
   inside one visit (branches, counts, media)?
2. Which export holds what — one CSV per repeat group? Which columns join child
   to parent (Epicollect `ec5_branch_owner_uuid`-style keys)?
3. What identifies one row forever (stable id), and what is a re-export of the same
   row (cumulative vs windowed packages)?
4. Which values are free text vs controlled lists, which columns are photos/audio,
   and what must never change identity (site names that degrade across exports)?

**[eco-design-pipeline · Step 2: sample inspection]** Read ONE small real export
(anonymised if sensitive). Record: exact headers per file, parent/child key
columns, date formats, media columns, and any junk columns (accuracy/UTM-style —
drop candidates, never hash-excluded identity). Do not guess headers.

**[eco-design-pipeline · Step 3: hierarchy proposal]** Propose, then confirm:
- `TableSet` per database lifecycle (survey data vs derived outputs are separate
  tablesets — see `doc/elt/tables.md`).
- One `Table` per repeat level (`surveys` → `quadrats`, `deployments` →
  `sequences` → `classifications`); one `DataSource` per (version, branch) with
  `branch` alongside `version` when a zip fans into several CSVs.
- `FieldSpec` per column: `str`/`int`/`float`/`bool`/`date`/`datetime`/`media_ref`;
  PKs non-nullable; parent links as `fk` with an explicit `on_orphan`
  (`fail` default — quarantine/drop only on request, never cascade).
  NOTE: `fk`/`on_orphan` land in Slice 2 and multi-branch `branch`
  support in Slice 2.5 — until those merge, model branches as suffixed
  versions and enforce parentage in `map_fn` (fail loudly on orphans).
- `pk_rule` per version (system id columns, never free text), `merge_policy`
  per version (`first_version_wins` for cumulative re-exports,
  `latest_version_wins` for live edits, `append_only` for history).
- Identity rule: ballast keys off `source_pk`, never the hash — every real
  edit to a live row must change the payload (no volatile exclusions except
  true export-metadata drops).

**[eco-design-pipeline · Step 4: scaffold]** Generate, never hand-write twice:
- Pure `map_fn`s (row in → rows out; free-form: 1:1, filter, fan-out,
  aggregate) preserving `__source_pk__`; factory data (column maps,
  corrections) lives in the client, never engine concepts.
- One golden fixture per version: small anonymised CSV in → expected JSON
  out (versions share maps by reference, never by copy-paste).
- `dev_mode=True` smoke on a temp `data_root` (fake remotes only).

**[eco-design-pipeline · Step 5: gates]** `make lint` (ruff incl. `S`), `make mypy`
strict, full suite green, coverage at the profile bar — per `testing` and
`implementation`. Post evidence to the issue; operator merges.

## Options (surface the relevant ones at every step)

- Survey shape unclear → quiz again with a concrete example row, then proceed.
- Sample export messy (junk columns, odd dates) → record drop/parse rules in the factory map, never in the engine.
- Hierarchy disputed (what repeats inside what) → sketch the smallest hierarchy that fits the sample; grow later.
- Done and approved → scaffold the TableSet + goldens, run the dev smoke.
- Talk about the process → `pause`. Leave entirely → `abort`.

## Rules

- No ORM, no mini-ORM, no engine `corrections` — factory code generates `map_fn`s.
- Frozen-first: historic packages register `frozen=True` static zips; exactly one
  live version (`one_per_day`) until the freeze ceremony (`eco-add-form-version`).
- Logs are read from `pipe.log.path` (JSONL), never the DB (`eco-run-and-triage`).
