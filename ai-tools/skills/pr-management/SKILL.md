---
name: pr-management
description: Generic PR lifecycle for any repo work — timing, title/body, milestones, board sync, review handoff, sub-PRs. Workflows reference it instead of cooking their own.
scope: generic
requires: issue-management, changelog, workflow-contract
---

# PR management (reference skill)

The PR rules every Workflow follows (see `workflow-contract`), usable
on their own for any repo-touching task. Single home for PR mechanics —
workflows add only job-specific body content, never their own PR rules.
First mention elsewhere uses the path form:
`pr-management` (`ai-tools/skills/pr-management/SKILL.md`).
Standard tooling only: `git`, `gh`, repo-shipped `scripts/`.

## 1. Timing — last-minute only

Raise the `main`-target PR when all testing and checks on the branch are
done — never mid-work as a placeholder. The final `main` PR owns all
changelog edits in that merge (see `changelog`
(`ai-tools/skills/changelog/SKILL.md`) merge-back rule; interim sub-PRs
touch no changelog — entries defer to the final PR). Releasing tooling
*is* merging to `main`, so the author dates the root log in the PR
itself: rename `## [Unreleased]` to `## [YYYY-MM-DD]` with the intended
merge date before requesting review (same-day merges append under an
existing date heading; adjust if the merge slips a day).

## 2. Title and body

- Title: `<type>: <description>` — lowercase conventional type
  (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `ci`), NO issue
  number in the title. Release PRs titled `Release X.Y.Z - <release title>`.
  (The `(#NNN)` suffix on squash-merged commits is appended by GitHub,
  never typed by hand.)
- Body: `Resolves #NNN` (or `Resolves sub-issue + parent link` for
  sub-PRs), then Overview, what changed, and gate evidence (lint exit 0
  with zero errors AND warnings on the full output; both suites verbose
  `OK` with zero skipped/incomplete/risky; coverage at the profile's bar
  where production code changed; link to the
  `release-notes/unreleased/<issue>-<slug>.md` fragment when the change
  needs anything on live). Job-specific sections (e.g. a release's
  whole-release synthesis) are added by the calling workflow, following
  this skeleton — never pasted raw from helpers.
- Synthesize bodies with plain `git`/`gh` — never bespoke helpers, never
  raw diff/log pastes.

## 3. Milestone on the PR

No milestones are configured in this repo yet: leave Milestone unset
on every PR. (The routing table lives once, in `issue-management`
(`ai-tools/skills/issue-management/SKILL.md`) rule 1 — set at creation;
this rule only restates the PR-side consequence. When milestones are
introduced, the table goes there first.)

## 4. Board sync (manual)

Boards are manual: fine-grained PATs have no Projects scope
(`gh project ...` fails with `Resource not accessible by personal access
token`); automation would need a classic PAT or GitHub App (operator
decision, not yet pursued). So after creating any issue or PR, remind
the operator explicitly to assign it manually in the board UI —
Status `To Do` for PRs (boards, if any, are operator-managed). If `gh` auth ever supports it, the command path is: find the
issue's project (issue page → Projects section), `gh pr edit <PR> --add-project`,
then set Status via the project field IDs — expected to fail on
fine-grained PATs; use the board UI instead and say so explicitly.

## 5. Review handoff and merge

- Operator merges — never the agent. `main`-target branches merge via
  squash merge; sub-branches merge back into their parent `issue-NNN`
  (squash, merge commit, or fast-forward — never rebase or force-push
  shared branches).
- Validate every merge-back per `issue-management`
  (`ai-tools/skills/issue-management/SKILL.md`) rule 4: correct base, no
  rebased history, milestone + evidence, post-merge gates green, coverage
  re-measured when production code changed, snippet snapshot when
  runtime-affecting, fix matches its issue, versions untouched (release
  shape owned by the release branch alone), parent issue commented on
  create (what + why it blocks) and on merge-back (what landed + merge
  commit).
- AI pushes branches (publish/update/delete-after-merge); merges are
  operator-only (`workflow-contract`
  rule 4). PRs are created only on request.

## 6. After merge

Close-out owns the rest — see `issue-management`
(`ai-tools/skills/issue-management/SKILL.md`) rule 5 (verify `MERGED`
remotely, pull, delete branch local + remote, close issue explicitly,
report end state). As part of close-out, re-run
`python3 scripts/ai-tools/sync_skills.py` and `--check` so the generated
tree (gitignored) never goes stale on containers that are not rebuilt —
never re-sync mid-issue while skills are still under development.
