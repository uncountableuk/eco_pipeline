---
name: blueprints
description: How doc/blueprints/ works — blueprint lifecycle status, append-only numbering, dependency metadata, binding guidance, halt-on-divergence, and blueprint activities.
scope: generic
requires: issue-management
---

# Blueprints

Task skill: how to read, obey and write the architecture blueprints in
`doc/blueprints/` (the project profile names the exact folder and any
public-repo boundary rules).

## What a blueprint is

A blueprint is long-form architectural thinking: broad principles and
synthesis of the current state plus the intended direction. It is **not**
documentation for a specific issue, and never a restatement of an
issue's plan.

## Two levels of decision record

- **High level — blueprints** (`doc/blueprints/`): durable,
  project-wide architecture decisions, trade-offs and direction. They
  outlive any single change.
- **Low level — issues and comments** (GitHub): the plan, evidence and
  outcome of one change (see `issue-management`).

When they disagree, the blueprint wins until it is deliberately
superseded — issues implement within a blueprint, not around it.

## Naming and history

Format: `NNN-YYYY-MM-slug.ext`

- `NNN` — zero-padded sequence, monotonically increasing, shared by
  every file in the folder (markdown and assets alike). Never reused,
  never renumbered.
- `YYYY-MM` — month of release.
- `slug` — short snake_case summary of the content.

The record is append-only: **never edit or rename a released
(implemented or informational) blueprint**. A revision is a new file
with the next number; the old file stays as the historic record. A
companion asset (diagram, data file) takes its own next number with a
matching slug; companion binary assets inherit the status of the
markdown blueprint that references them.

## Status lifecycle

Every blueprint markdown document must carry a status near the top
(after the title/date block), using exactly one of:

```markdown
**Status:** DRAFT
**Status:** INFORMATIONAL
**Status:** IMPLEMENTED
**Status:** SUPERSEDED
**Status:** WITHDRAWN
```

- **`DRAFT`** — not yet implemented. Drafts may be modified freely at
  any time (including revision of decisions) as understanding evolves.
  Every **new** blueprint starts as `DRAFT`.
- **`INFORMATIONAL`** — approved reference/context material such as a
  state-of-the-union or architecture overview. Informational documents
  move to `INFORMATIONAL` when approved. When a newer informational
  document replaces one, mark the old one `SUPERSEDED` and point to the
  replacement.
- **`IMPLEMENTED`** — implemented and in use. The implementing issue
  updates the status at the appropriate point and adds the release tag
  implemented in:

  ```markdown
  **Status:** IMPLEMENTED
  **Implemented in:** `vX.Y.Z`
  ```

- **`SUPERSEDED`** — fundamentally changed or replaced (before or after
  implementation) by another blueprint. The old document stays untouched
  as history and records the replacement:

  ```markdown
  **Status:** SUPERSEDED
  **Superseded by:** `NNN-YYYY-MM-slug.md` — one-line summary of what changed
  ```

  The new blueprint belongs in a new number and states what it
  supersedes/amends up front.
- **`WITHDRAWN`** — abandoned, either before or after implementation.
  Record why and what (if anything) replaces it.

Rules for issues:

- All new blueprints must be created in `DRAFT`.
- The issue that implements a blueprint updates its status to
  `IMPLEMENTED` + `**Implemented in:**` tag at the appropriate point.
- If an implemented blueprint is fundamentally changed, the revising
  issue creates a new blueprint and updates the old one to `SUPERSEDED`
  with `**Superseded by:**`. Never silently rewrite an implemented
  blueprint.
- A `DRAFT` blueprint may be edited in place until implemented; the
  issue/blueprint activity records what changed.

## Dependencies

If a blueprint depends on another blueprint **being implemented**, add a
`**Depends on:**` line near the top naming the dependency:

```markdown
**Depends on:** `006-2027-01-multi_pipeline_dashboard_registry_and_switcher.md` (implemented in this repository)
```

For cross-repository dependencies name the repository and blueprint
(e.g. `<owner>/<repo>` blueprint `NNN-...`). A dependent blueprint must
not be implemented before its dependency is implemented (or the issue
must explicitly record an agreed ordering/exception).

## Working an issue

1. Before planning, read the blueprints that bear on the issue
   (issue bodies may cite specific ones).
2. A blueprint cited by an issue is **binding guidance** — follow it.
3. If the work starts drifting from a blueprint (scope, approach or
   consequences), **halt the issue work and ask the operator for
   guidance**. Never silently diverge.
4. If a proposed solution has strategic gaps, or several approaches
   would each bind future implementations differently, propose a
   **blueprint activity** instead of baking an arbitrary choice into
   code.

## Writing a blueprint (blueprint activity)

A blueprint activity resolves direction: the operator agrees to write or
revise a blueprint before implementation continues. Suggest it on the
issue; once agreed:

1. Take the next number: highest existing `NNN` plus one.
2. Draft with, at minimum:
   - **Context** — what problem or decision triggered it.
   - **Options considered** — including the rejected ones and why.
   - **Decision** — the principle(s) adopted.
   - **Consequences** — what becomes easier or harder, migration notes.
   - **Roadmap implications** — phases or issues it unblocks.
3. Start with `**Status:** DRAFT`; add `**Depends on:**` if another
   blueprint must be implemented first.
4. If revising, state `Supersedes NNN` / `Amends NNN` up front and leave
   the old file untouched (unless it is still `DRAFT`, in which case edit
   it in place).
5. Get operator review; move a `DRAFT` to `IMPLEMENTED` (with
   `**Implemented in:**`) via the implementing issue, or to
   `INFORMATIONAL` when an informational document is approved.

## Public repo boundary

Project profiles state which repositories are public and which are
private. Every blueprint in a public repository must read, make sense
and be complete for someone who knows nothing about any consumer
repository or its history. Never include consumer-specific names,
identifiers, domain schemas, data, credentials, or backlinks in a
public blueprint; use generic examples only. Consumer blueprints may
cross-reference public engine blueprints one-way.
