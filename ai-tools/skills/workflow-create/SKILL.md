---
name: workflow-create
description: Builds a new Workflow skill from the shared contract template. Quizzes the operator on trigger, steps, and options, then scaffolds the skill for dogfood testing.
scope: generic
requires: workflow-contract, issue-management, session-protocol, skills-audit, workflows
---

# Workflow Create (builder)

Scaffolds `ai-tools/skills/<workflow-id>/SKILL.md` on top of the
`workflow-contract` template. The new workflow inherits everything
generic; this skill only captures what is specific to the job.

Session protocol: `session-protocol`. Contract:
`workflow-contract` — every step below honours it (issue quiz,
pausable navigation, phased commits, skills-changed checkpoint, PR /
abandon / close-issue endings).

**[workflow-create · Step 0: issue & branch]** Per `issue-management` rule 1. If no
issue exists, quiz the operator (goal, trigger for invoking the workflow,
numbered steps, definition of done, testing expectations incl. the
E2E judgement), draft the body, rewrite until approved, create the issue,
open the `issue-NNN` branch.

**[workflow-create · Step 1: define]** Agree with the operator:

- `workflow-id`, group-first (kebab-case): `workflow-*` for harness
  machinery, `project-*` for project-scoped flows,
  `project-<name>-*` when the flow is also capability-specific.
  Entry-point ids must sort next to their group in the @ menu.
- `scope`: `generic` (portable machinery) or `project` (this repo's
  paths, gates, and conventions) — machinery is generic by default, repo
  paths make it project. If `project`, also agree the `project:` name
  (must match a profile in `ai-tools/projects/`).
- `technology`: optional stack affinity (`python-pipeline`, `node`, …) for
  skills that apply across projects sharing a stack. A skill carrying
  both `project:` and `technology:` is tech-shaped but still bound to
  that project's paths — splitting it into a tech skill + thin binding
  is separate backlog, not this build.
- The numbered steps (5–12; each step names the task skills it delegates
  to, if any — a workflow orchestrates, task skills do).
- The Options list (the relevant next/previous moves at every step).
- Tooling: any helpers go under `scripts/<area>/` (name agreed now).
- Done criteria: what "green" means (gates, evidence, E2E in or out with
  reasons — per the profile's E2E convention).

**[workflow-create · Step 2: scaffold]** Write the skill file:

```md
---
name: <workflow-id, group-first>
description: <one line: what job this workflow does>
scope: <generic|project — machinery portable to other repos, or this repo's paths/gates>
project: <name|omit — required when scope is project; must match ai-tools/projects/>
technology: <slug|omit — stack affinity when the skill applies across projects sharing a stack>
requires: <ids — every skill whose rules this workflow cites (contract, issue-management, pr-management, ...); sync fails on dangling ids>
---

# <Title> (workflow)

<Trigger: when to invoke. Prefer this over ... directly.>

Contract: `workflow-contract` (session protocol, issue management, phased
commits, PR/abandon/close-issue endings). Job specifics below.

## Session protocol

See `session-protocol` — banner, asides, pause/resume/abort,
options reminder.

## Options (surface the relevant ones at every step)

- <next/previous move> → <what it re-runs or undoes>
- Talk about the process → `pause`. Leave entirely → `abort`.

## Workflow

0. **Issue & branch first — no exceptions.** Per `issue-management` rule 1.
   <job-specific issue shape: title pattern, body checklist, base branch
   (`main` or parent `issue-NNN`)>
1. <First job step — delegate to <task-skill> where one exists>
...

## Rules

- <Job-specific guardrails only — nothing the contract already says>
```

**[workflow-create · Step 3: wire + audit]** Add the router row in `workflows`
(router maintenance rule, with a `(formerly …)` note if renaming).
Confirm the id follows the group-first rule. Then run the `skills-audit`
(`ai-tools/skills/skills-audit/SKILL.md`) skill over the library: the new
skill must introduce no duplicated rule — every rule it needs already has
a single home, which it references by id (path form on first mention) and
declares in `requires:`. Fix the audit's findings before finishing
(either in the new skill or, with operator approval, by moving the home).
Re-run
`python3 scripts/ai-tools/sync_skills.py` and `--check` — frontmatter,
naming-quiz answers, `requires:` refs, and intra-library refs are validated
automatically;
spot-check the generated file starts with `---` (frontmatter first).

**[workflow-create · Step 4: dogfood]** Drive the new workflow's steps
0–2 for real (real issue, real branch, pause/resume/abort exercised).
Gaps found feed back into this builder skill first, then the workflow.
Commit the builder fix and the workflow separately (rollback-friendly).

## Rules

- Never copy the contract or session protocol into the new skill —
  reference the `workflow-contract` / `session-protocol` skills so fixes land once.
- Never duplicate another skill's rules (PR mechanics, milestones, board
  sync, changelog discipline all have single homes) — reference by skill
  id with the path form on first mention and declare every cited skill in
  `requires:` frontmatter so sync fails loudly on drift.
- Never invent a task skill inline when an issue-scoped separate skill
  (`issue-management` rule 3) is the honest shape — discuss it with the operator.
