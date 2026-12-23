---
name: eco-add-form-version
description: Roll a survey form to a new season version — diff headers, golden fixture, retire the old live package with the freeze ceremony, and verify the described Workflow topology.
scope: generic
technology: eco-pipeline
requires: workflow-contract, issue-management, testing, implementation
---

# Eco Add Form Version (workflow)

Season rollover / form change for a live eco pipeline: the field app gains,
loses, or renames questions and the new export headers no longer match the
previous version's column map. Adds the new version alongside the old, pins it
with a golden fixture, and retires the old live package — never edits history.

## Session protocol

Follow `session-protocol`: open with `**[eco-add-form-version · Step 1: header diff]**`,
banner every step. Plan lives in the issue (`issue-management` rule 1) first:
name the new version, the retired version, and whether the new package is
cumulative or windowed.

## Steps

**[eco-add-form-version · Step 1: header diff]** Diff the new export's headers
against the previous version's column map, column by column:
renamed (map, never guess) · added (extend the `FieldSpec` — opt into additive
schema migration when the standard table gains a column) · removed (map_fn fills
`""`, never drops the spec) · retyped (dates, numbers — update the golden, not
the engine).
Unmapped columns fail loudly — the factory map is the contract.

**[eco-add-form-version · Step 2: register + golden]** Register the new
`DataSource` (`frozen=False`, `fetch_rule="one_per_day"` if live) with its
`pk_rule`/`map_fn`/`merge_policy` (usually the same policy as its predecessor).
Add the golden fixture (small anonymised CSV in → expected JSON out) and run
the suite: new version green, old versions untouched.

**[eco-add-form-version · Step 3: freeze ceremony]** Retire the previous live
package with `tableset.freeze_collapse(version)`: the standard
ceremony promotes the single static `source_packages/<version>.zip`,
logs/removes superseded dated zips, flips `versions.frozen = 1`, and
requires updating the Python `DataSource` registration from
`zip_dir=..., frozen=False` to `zip_file="source_packages/<version>.zip"`,
`frozen=True`. (The `allow_partial=True` fallback keeps the dated
directory as the frozen set instead — explicit opt-in, never the
default.) Multi-branch tables freeze atomically — all branches of the
package in one call.

**[eco-add-form-version · Step 4: verify]** Ordered replay equivalence: reload
all versions from scratch and confirm the standard tables match the pre-ceremony
state plus the new version's rows (`logical_state_hash` moves only where the new
rows land). Check the registered `Step`/`Workflow` contract with
`workflow.describe()` / `cli describe` and run through `pipe.run_workflow`
(with `--strict-quarantine` when validating the new map). Post the freeze
receipt + replay evidence to the issue.

## Options (surface the relevant ones at every step)

- Header diff ambiguous (renamed vs added) → ask the ecologist what changed in the field app, then map.
- Golden mismatch on old versions → stop: the new version must not move old rows; fix the map.
- Freeze window disputed (when the old package retires) → set the cutover date in the issue, freeze then.
- Done and approved → register, freeze, verify with replay evidence.
- Talk about the process → `pause`. Leave entirely → `abort`.

## Rules

- Never mutate a frozen version (`versions.frozen = 1` + drift-checked bindings
  fail loudly on contract change; `unfreeze` is audited and exceptional).
- New versions accumulate; old ones are never edited, deleted, or re-fetched
  (dated zips are history — `delete_today_package` covers today's pull only).
- `map_fn`s stay pure: no DB, no network, `__source_pk__` preserved.
