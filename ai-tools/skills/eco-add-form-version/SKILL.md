---
name: eco-add-form-version
description: Roll a survey form to a new season version — diff headers, golden fixture, retire the old live package with the freeze ceremony.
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
renamed (map, never guess) · added (extend the `FieldSpec` — Slice-2 migration
if the standard table gains a column) · removed (map_fn fills `""`, never drops
the spec) · retyped (dates, numbers — update the golden, not the engine).
Unmapped columns fail loudly — the factory map is the contract.

**[eco-add-form-version · Step 2: register + golden]** Register the new
`DataSource` (`frozen=False`, `fetch_rule="one_per_day"` if live) with its
`pk_rule`/`map_fn`/`merge_policy` (usually the same policy as its predecessor).
Add the golden fixture (small anonymised CSV in → expected JSON out) and run
the suite: new version green, old versions untouched.

**[eco-add-form-version · Step 3: freeze ceremony]** Retire the previous live
package with `tableset.freeze_collapse(version)` (Slice 4): the dated directory
is kept as the frozen set, later edits to it are rejected (`frozen` bindings
are drift-checked), and the new version becomes the only live one. Multi-branch
tables freeze atomically — all branches of the package in one call.

**[eco-add-form-version · Step 4: verify]** Ordered replay equivalence: reload
all versions from scratch and confirm the standard tables match the pre-ceremony
state plus the new version's rows (`logical_state_hash` moves only where the new
rows land). Post the freeze receipt + replay evidence to the issue.

## Rules

- Never mutate a frozen version (`versions.frozen = 1` + drift-checked bindings
  fail loudly on contract change; `unfreeze` is audited and exceptional).
- New versions accumulate; old ones are never edited, deleted, or re-fetched
  (dated zips are history — `delete_today_package` covers today's pull only).
- `map_fn`s stay pure: no DB, no network, `__source_pk__` preserved.
