---
name: project-issue
description: Feature/fix workflow for the active project. Starts from a given issue number or chats to create issues, then plans, implements with TDD, gates, and PRs.
scope: project
project: eco-pipeline
requires: workflow-contract, issue-management, pr-management, changelog
---

# Project Issue (feature/fix workflow)

For new features or bug fixes on the **active project**. Resolves the
project first, loads its profile (`ai-tools/projects/eco-pipeline.md`),
and every repo-specific value below binds to that profile. Consumer-repo
work (downstream wiring, other projects' code, cross-cutting tooling)
is redirected — this run owns one project's gates only.

Contract: `workflow-contract` (session protocol, issue management,
phased commits, PR/abandon/close-issue endings). Job specifics below.

## Session protocol

See `session-protocol` — banner, asides, pause/resume/abort,
options reminder.

## Options (surface the relevant ones at every step)

- Existing issue given → verify and read it, then plan (mode A).
- Vague request → chat, then create one-or-many issues (mode B).
- Plan rejected → revise the issue body, re-quiz, re-submit.
- Phase red → document, commit state, fix, re-run gates.
- Out-of-scope finding → new issue for later, or widen scope (mode B applies).
- E2E question → add/extend the E2E suite per the profile's E2E docs, or record why not.
- Done and approved → PR for the operator to merge.
- Talk about the process → `pause`. Leave entirely → `abort`.

## Workflow

0. **Issue, project & branch first — no exceptions.** Per
   `issue-management` rule 1. Two entries:
   - **Mode A (number given):** verify the issue exists and names the
     project; read it fully; confirm understanding with the operator.
   - **Mode B (chat first):** discuss the request, then create issues per
     the granularity rule (`issue-management` rule 4): one issue per
     independently-mergeable package (`gh issue create`, bodies with goal,
     files, config, testing, phased plan); multi-stage work toward one
     deliverable is phases in ONE issue, not an issue per stage.
     Rewrite until approved. Small pieces —
     even unrelated ones — fold into an existing issue's scope (noted
     explicitly) rather than spawning issues for their own sake.
   Resolve the active project: this repo is single-project
   (`eco-pipeline`, per `python3 scripts/ai-tools/sync_skills.py
   --list-projects`); consumer work goes to its own repo's issue
   (`issue-management` rules 6–7). Route milestones per the profile:
   target engine SemVer milestones (`v0.3.0` Wave 2, `v0.4.0` Wave 3,
   `v0.5.0` Wave 4 per `doc/blueprints/001`). Load
   `ai-tools/projects/eco-pipeline.md` — its paths, commands, and
   guardrails bind every step below.
   Blueprint check before planning: read the `doc/blueprints/` that bear
   on the issue; a blueprint cited by the issue is binding. If the plan
   would drift from one, halt and ask the operator (or propose a
   blueprint activity). All public artifacts — issues, PRs, commits,
   code, tests, docs, and blueprints — must remain standalone and make
   complete sense to a public reader who knows nothing about any
   consumer repository or its history; never include consumer names,
   IDs, domain schemas, or backlinks.
   Then open the `issue-NNN` branch (sub-issue branch off the parent
   `issue-NNN` where one applies per `issue-management` rule 4, else off
   `main`) and write the implementation plan into the issue —
   including the explicit E2E-coverage decision
   (profile's E2E convention: extend `tests/e2e/`, or state why not).
   Per `issue-management` (`ai-tools/skills/issue-management/SKILL.md`)
   rule 2 the issue is the approval surface: never ask for approval of
   a chat-only plan.
1. **Plan approval gate.** No code until the plan is written in the
   issue AND the operator approves that issue content. Address feedback
   by revising the issue (re-write there until approved), not by
   iterating in chat.
2. **Implement phase by phase.** Concurrent TDD: engine code lands with
   its unit tests in the same phase. Follow the profile's coding
   standards (stdlib-only runtime — no bespoke third-party workaround
   where the stdlib names a canonical tool); no hard-coded credentials
   or paths; network behind testable seams. Post phased progress notes
   to the issue.
3. **Gate every phase.** All of the profile's gates, e.g.: lint exit 0
   on the full output (zero errors AND warnings); all test suites
   verbose `OK` with zero skipped/incomplete; merged coverage at the
   profile's bar; `sync_skills.py --check` clean whenever skills
   changed. A red phase is documented, committed, then fixed —
   never skipped.
4. **Commit by phase** (rollback-friendly), per `workflow-contract`
   rule 4. Push the branch (publish + keep updated); the operator merges.
5. **Endings.** Per `workflow-contract`
   (`ai-tools/skills/workflow-contract/SKILL.md`) rule 6 and
   `issue-management` (`ai-tools/skills/issue-management/SKILL.md`)
   rule 5: comprehensive PR per `pr-management`
   (`ai-tools/skills/pr-management/SKILL.md`) — raised last-minute when
   all testing and checks are done (operator merges), abandon report if
   dropped, full close-out protocol before anything else. Route changelog
   entries per the `changelog` skill in the final `main` merge.

## Rules

- Public standalone boundary: all engine issues, PRs, commits, code,
  tests, docs, and blueprints must be consumer-agnostic and free of
  consumer names, identifiers, history, or backlinks; cross-references
  are one-way from consumer artifacts to public engine artifacts only.
- Profile gates are non-negotiable (lint-zero, suites-OK-zero-skips,
  coverage bar, no per-test skips, plan-first, E2E decision recorded).
- The profile has no human-only paths and no live deploy targets: E2E
  artefacts are synthetic and self-cleaning; live actions (if any) are
  recorded on the issue as exact commands plus verify and rollback —
  never tribal knowledge in a comment, never command-by-reference.
- Temp/scratch files are removed after use, never committed.
