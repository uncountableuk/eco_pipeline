---
name: project-release
description: Full release protocol for the active project — version decision, scope audit, gates, release PR, tag/build, production verification.
scope: project
project: eco-pipeline
requires: workflow-contract, issue-management, changelog, pr-management, skills-audit
---

# Project Release (release workflow)

Cuts a project release from version decision to production verification.
Resolves the active project first, loads its profile
(`ai-tools/projects/eco-pipeline.md`), and binds every repo-specific
value to it. Entry is always a discussion: the operator names a release
(or asks what the number should be) and this workflow audits, gates,
stages, ships, and verifies. There is no live host to deploy to — the
"production" surface is the tagged artifact (and, for consumers, the
library version they pin).

Contract: `workflow-contract` (session protocol, issue management,
phased commits, PR/abandon/close-issue endings). Job specifics below.
Process reference: the profile, plus `changelog`
(`ai-tools/skills/changelog/SKILL.md`) (entry discipline); PR mechanics
per `pr-management` (`ai-tools/skills/pr-management/SKILL.md`).

## Session protocol

See `session-protocol` — banner, asides, pause/resume/abort,
options reminder.

## Options (surface the relevant ones at every step)

- Version discussion → propose SemVer, approve, open the release issue.
- Scope question → re-audit `prev-tag..HEAD`, remap PRs to issues.
- Gate red → document, commit state, fix, re-run.
- Staging finding → sub-issue under the hold, never bundle silently.
- Done and green → release PR on request.
- Talk about the process → `pause`. Leave entirely → `abort`.

## Workflow

0. **Issue, project, base, and number first.** Per `issue-management`
   rule 1. Release issue (e.g. `Prepare Release X.Y.Z`), branched
   `issue-NNN` off `main`. This repo is single-project
   (`eco-pipeline`); load its profile. Open with the SemVer
   discussion: scope audit (`<prev-tag>..HEAD`, every PR mapped to an
   issue), propose the number, approve before any release work.
   Plan-first is mandatory — plan lives in the issue body.
1. **Release preparation (on the branch, phased commits).** Expand the
   root `CHANGELOG.md` `[Unreleased]` to the audited scope, cut the
   dated version block, recreate the empty stub. Bump every version
   location the profile names (`pyproject.toml`). Sub-issues never
   touch version strings or the release-block shape — versions are owned
   by the release branch alone.
2. **Standing quality gates (every release, no drift).** All evidenced
   in the release issue: `make lint` (zero errors AND warnings, full
   output); `make test` (verbose OK, zero skipped); merged coverage at
   the profile's bar (`make coverage-gate`); `sync_skills.py --check`
   clean; docs audit (profile's doc set vs current code). Below-bar
   results get a time-boxed top-up or a written waiver with reasons —
   never silent. Nothing merges from a red gate.
3. **Consumer check.** Engine releases land in a consumer (today:
   glorious-grasslands pins or checkouts of this repo). Verify the
   consumer still imports and its gates still pass against the release
   branch (editable-install hot-load counts for a pre-release check;
   the pinned-consumer update itself is a consumer-side companion
   issue). Anything found becomes a separate sub-issue under the hold
   (`issue-management` rule 4) — the release branch is not interrupted.
4. **Release PR (only on request, last-minute).** Per `pr-management`
   (mechanics: title, `Resolves`, operator merges) with this job's
   whole-release description. Title `Release X.Y.Z - <release title>`.
5. **Tag, build, verify.** Tag the release per the profile's convention,
   build the artifact, verify: package imports from a clean install,
   gates green on the tag, consumer check green. Post release notes and
   close out.

## Rules

- Versions are owned by the release branch alone — sub-issues never
  touch version strings or the release-block shape.
- Nothing merges direct to `main` during the hold; everything rides the
  release PR.
- No release is cut from a red gate or an unverified consumer check.
