---
name: eco-design-pipeline
description: Bootstrap a new wildlife survey pipeline — quiz the ecologist, inspect a sample export, scaffold Databases/TableSets/Table assets, FieldSpecs, map_fns, Steps/Workflows, SiteConfig/ConfigFields, and golden fixtures.
scope: generic
technology: eco-pipeline
requires: workflow-contract, issue-management, testing, implementation
---

# Eco Design Pipeline (workflow)

Bootstrap for a new wildlife project on the eco engine (`uncountableuk/eco_pipeline`).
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
- `Database` per physical SQLite lifecycle (survey data vs derived outputs are
  separate databases); `TableSet` is a logical namespace inside a database
  (`db.register_tableset(...)`). Legacy flat `pipe.register_tableset(...)`
  remains valid for incremental adoption — see `doc/elt/composition.md`.
- One `Table` per repeat level (`surveys` → `quadrats`, `deployments` →
  `sequences` → `classifications`); one `DataSource` per (version, branch) with
  `branch` alongside `version` when a zip fans into several CSVs.
- `FieldSpec` per column: `str`/`int`/`float`/`bool`/`date`/`datetime`/`json`/
  `media_ref`; PKs non-nullable; parent links as `fk` with an explicit
  `on_orphan` (`fail` default — quarantine/drop only on request, never
  cascade). `TableSet.register_view(name, sql)` exposes read-only views.
- `pk_rule` per version (system id columns, never free text), `merge_policy`
  per version (`first_version_wins` for cumulative re-exports,
  `latest_version_wins` for live edits, `append_only` for history).
- Identity rule: ballast keys off `source_pk`, never the hash — every real
  edit to a live row must change the payload (no volatile exclusions except
  true export-metadata drops).

**[eco-design-pipeline · Step 4: scaffold]** Generate, never hand-write twice:
- Register `SiteConfig` identity/rules (`pipe.register_site_config`) and
  declare step options as `ConfigField`s on the consuming `Step` (never
  `os.environ` inside steps).
- Pure `map_fn`s (row in → rows out; free-form: 1:1, filter, fan-out,
  aggregate) preserving `__source_pk__`; factory data (column maps,
  corrections) lives in the client, never engine concepts.
- Declare assets (`Database`/`TableSet`/`Table`, `LocalFile`/`LocalDir`,
  `MediaArchive`, source clients) and compose `Step`s into named `Workflow`s;
  use built-in `fetch_live_source`, `stage_raw`, `load_standard_tables`, and
  `archive_media` where they fit. Steps return metrics or `None` and declare
  optional `config`/`site`/`cache` handles.
- One golden fixture per version: small anonymised CSV in → expected JSON
  out (versions share maps by reference, never by copy-paste).
- `dev_mode=True` smoke on a temp `data_root` using `pipe.run_workflow(...)`
  or `python -m eco_pipeline.cli ... describe` (fake remotes only).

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

- No ORM or mini-ORM — factory code generates `map_fn`s. Keep domain normalization in `map_fn`; rare defects in frozen archives use an audited `CorrectionSet` (`PatchRecord` / `DropRecord`) instead of editing raw.
- Frozen-first: historic packages register `frozen=True` static zips; exactly one
  live version (`one_per_day`) until the freeze ceremony (`eco-add-form-version`).
- Logs are read from `pipe.log.path` (JSONL), never the DB (`eco-run-and-triage`).
