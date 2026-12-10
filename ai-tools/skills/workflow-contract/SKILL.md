---
name: workflow-contract
description: Execution checklist every Workflow honours — visible mode, pausable navigation, tooling, phased commits, endings. Issue rules live in issue-management.
scope: generic
requires: issue-management, session-protocol, pr-management
---

# Workflow contract (execution checklist)

What every Workflow enforces beyond its own steps. Job-agnostic wording
only — job specifics belong in the workflow skill. Includes by reference:

- `session-protocol` — banner, asides, pause/resume/abort, options reminder.
- `issue-management` — issue-first, phased updates, out-of-scope,
  issue-into-issue, close-issue protocol.

Checklist:

1. **Visible workflow mode.** Every message driven by the workflow opens
   with the `**[<skill-id> · Step N: <name>]**` banner (see
   `session-protocol`); anything else opens with `**[agent aside]**`.
2. **Pausable and navigable.** `pause`/`resume`/`abort` at any time (plain
   language counts). Every step surfaces the relevant next/previous moves
   and asks questions in a structured way; the operator may move through
   the workflow freely by typing.
3. **Tooling lives under `/scripts`.** Workflow-specific helpers go under
   `scripts/` in a named subdirectory, never ad hoc elsewhere.
4. **Gates run through entrypoints; CI is the source of truth.** Invoke
   every gate via the profile's documented entrypoint (`make lint`,
   `make test`, ...) — never by calling the underlying tool directly —
   because CI runs the entrypoint, so only entrypoint output counts as
   gate evidence. A local green never overrules a CI red: when they
   disagree, re-run the exact entrypoint locally and investigate; do not
   dismiss the CI result.
5. **Phased commits.** Commit by phase (rollback-friendly); never one big
   commit unless the change is trivial.
6. **Skills changed? checkpoint.** At every step boundary: if the canonical
   library (`ai-tools/skills/`) changed, commit it as its own phased
   commit and continue — never re-sync mid-step with uncommitted edits,
   and never re-sync mid-issue while skills are still under development.
   Regenerate at close-out (`issue-management`
   (`ai-tools/skills/issue-management/SKILL.md`) rule 5 re-runs sync +
   `--check` after every merge). Container rebuild is only for
   startup-wiring or harness-version changes; content changes need re-sync
   only. Verify the skill loads, then continue.
7. **Endings.** Per `pr-management`
   (`ai-tools/skills/pr-management/SKILL.md`): comprehensive PR last-minute
   (when all testing and checks are done) for the operator to merge, with
   the manual board-assignment reminder (Status `To Do` for PRs — PAT has
   no Projects scope). On abandon, offer an "Issue Abandoned" report (what was done,
   why it stopped) posted to the issue. Then follow the close-issue
   protocol (`issue-management` rule 5) — it owns the branch cleanup,
   issue close-out, and handover.
8. **Repo auth (see the profile's operation section).**
   Know which repo each command touches. This repo is
   `connectedblue/eco_pipeline`, authorized via `ECO_PIPELINE_TOKEN`
   (fine-grained PAT as `connectedblue`). Interactive terminals may
   auto-switch `GH_TOKEN` by directory, but the agent's own shells
   are non-interactive and never run hooks, so every `git`/`gh`
   command in this repo carries an explicit per-command prefix
   (`GH_TOKEN="$ECO_PIPELINE_TOKEN" ...`). Never `export` a token
   globally in an agent session, never print one: confirm identity with
   `gh api user --jq .login` under the same env instead. A 403/404 on
   a cross-repo call means the wrong token — re-check the prefix, not
   the remote. This repo is standalone by design: opened alone
   (`code .` in this root), it knows nothing about glorious-grasslands.
