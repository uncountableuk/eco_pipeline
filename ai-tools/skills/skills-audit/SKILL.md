---
name: skills-audit
description: Audits the skill library for duplicated, contradicted, or stale rules and proposes single-home fixes. Run whenever skills change.
scope: generic
requires: issue-management
---

# Skills audit (library hygiene)

Keeps the canonical library (`ai-tools/skills/`) modular: one home per
rule, references everywhere else, machine-checked links. Usable
standalone or from `workflow-create`
(`ai-tools/skills/workflow-create/SKILL.md`).

## When to run

- A skill is added, renamed, retired, or substantially rewritten.
- A workflow is built or changed (the builder runs this audit before
  finishing — see `workflow-create`).
- Periodically, or as the agent-instructions leg of a release audit
  (see `project-release` (`ai-tools/skills/project-release/SKILL.md`)
  step 2).
- Anyone suspects drift: two places saying the same rule differently.

## Procedure

1. **Collect the corpus.** Canonical skills (`ai-tools/skills/*/SKILL.md`),
   the bootstrap (`ai-tools/agent-initial-context.md`), the project
   profiles (`ai-tools/projects/*.md`), plus the docs that restate rules:
   `CONTRIBUTING.md` (when it exists), `doc/` operator docs, and the
   changelog header.
2. **Sweep rule families** (title/body format, milestones, board sync,
   squash/merge method, PR timing, sub-PR discipline, lint/test/coverage
   gates, zero-skip, plan-first, E2E decision, branch naming, commit
   format, snippet safety, push policy, temp files, phased commits,
   tooling-only helpers, changelog routing, versioning/tagging,
   close-out, CI legs, staging/deploy, historical notes). Grep for each
   family's keywords across the corpus.
3. **Report**, grouped by rule: one-line summary, every location as
   `file:line-number`, which location is most complete (the single-home
   candidate), and any contradictions or staleness (counts, dates,
   superseded paths, conflicting trailers). Do not edit yet.
4. **Propose fixes** to the operator: single home per rule, reference-by-id
   everywhere else (path form on first mention:
   `` `id` (`ai-tools/skills/<id>/SKILL.md`) ``), `requires:` frontmatter
   on every skill whose rules are cited (sync fails on dangling ids),
   contradictions resolved toward the home. Small stale facts (counts,
   dates, paths) fixed in passing; structural moves only on approval.
5. **Implement on approval**, phase by phase, then verify:
   `python3 scripts/ai-tools/sync_skills.py` + `--check` clean,
   `scripts/ai-tools/tests/test_sync_skills.py` green. No `src/` impact
   expected — confirm with `git diff` before claiming so.

## Rules

- Reference, don't copy: a rule restated in two places will diverge.
  The audit's whole job is collapsing copies to references.
- `requires:` is load-bearing citations only (rules cited as `Per <id>`),
  not every "see also". Cycles are allowed; dangling ids are not.
- Counts and dates rot: prefer pointers to the measuring command or the
  home document over hardcoded figures; when figures are needed, date
  them.
- Never re-sync mid-issue while skills are under development; regen at
  close-out per `issue-management`
  (`ai-tools/skills/issue-management/SKILL.md`) rule 5.
