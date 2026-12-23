---
name: issue-management
description: Issue-first discipline for any work touching the repo — issue quiz, phased updates, out-of-scope findings, issue-into-issue merges, close-issue protocol. Usable standalone or inside a Workflow.
scope: generic
requires: workflow-contract, changelog, pr-management
---

# Issue management (reference skill)

The issue rules every Workflow follows (see `workflow-contract`), usable
on their own for any repo-touching task. Standard tooling only: `git`,
`gh`, repo-shipped `scripts/` — never bespoke helpers.

1. **Issue first — no exceptions.** Once repo changes are on the table,
   raise an issue if none exists: quiz the operator on goal, trigger,
   steps, definition of done, and the explicit E2E-coverage decision;
   rewrite and review the body until approved (`gh issue create` /
   `gh issue edit`), set the milestone per the project profile's routing
   (`ai-tools/projects/<name>.md`), then work on an `issue-NNN` branch
   created locally and remotely from the agreed base (per the profile).

    **Milestone routing (single home is the project profile — PRs inherit
    this, see `pr-management` §3).**
2. **Phased updates as you go — the issue is the approval surface.**
   Write the implementation plan into the issue first (via `gh issue
   comment`; workflows that keep a canonical plan in the body also edit
   the body) BEFORE asking for approval anywhere: never present a
   chat-only plan for approval. Chat may carry a pointer/summary, but
   approval always applies to the issue content. Re-write the plan in
   the issue (not in chat) until it is approved, then post progress
   notes at every step — never go quiet for a whole phase. Workflows
   state their own per-step checklist; the duty to post it lives here.
3. **Out-of-scope findings.** A new bug or task outside the plan: discuss
   with the operator whether to raise a separate issue for later or widen
   the current issue's scope. Never bundle silently.
4. **Issue granularity: one issue = one independently-mergeable
   package.** An issue carries a clear deliverable that can be merged
   (or rejected) on its own. Multi-stage work toward a single
   deliverable — a migration, a feature built in steps — is phases in
   ONE issue (Phase 0, 1, 2… with per-phase gates), never an issue per
   stage: per-stage issues that cannot merge without each other are PR
   bloat, not tracking. Split off a separate issue only when a piece is
   independently mergeable (own deliverable, own review, lands without
   the rest) or genuinely unrelated work that blocks the parent. A
   time-boxed spike that de-risks a phase starts as Phase 0 of the same
   issue; it graduates to its own issue only if it outgrows the parent
   (own commits, own discussion, open-ended outcome). When unsure,
   propose the split to the operator — never spawn issues unprompted.
   Where a split was agreed, branch off the parent `issue-NNN`, merge
   back via sub-PR, and track on the parent (what + why at creation,
   what landed at merge; keep the parent plan linked to live
   sub-issues). Sub-PRs touch no changelog — entries defer to the final
   PR (see the `changelog` skill's merge-back rule). Operator merges
   sub-PRs.
5. **Close-issue protocol (before any next step).** When an issue is done
   — PR merged, or abandoned with the report posted: (a) verify remotely,
   never trust local state alone (`gh pr view <N> --json
   state,mergedAt` shows `MERGED`, or the abandon decision is recorded on
   the issue); (b) switch to the relevant branch — the parent
   `issue-NNN` branch for sub-issues, else the agreed base (per the
   profile); (c) pull (fetch + fast-forward — if it will not
   fast-forward, stop and resolve with the operator; never rebase or
   force-push shared branches); (d) confirm the merge commit is present
   and the tree is clean; (e) delete the old issue branch locally
   (`git branch -d issue-MMM`, safe-delete refuses if unmerged —
   expected after squash merges, verify containment first) and confirm
   it is gone remotely (`git push origin --delete issue-MMM` if still
   listed); (f) close the associated issue explicitly — merges into
   non-default branches do NOT auto-close it: post a closing comment
   (merge commit, gate evidence) then `gh issue close MMM`; (g) re-run
   `make sync` and `make sync-check` so the
   generated tree (gitignored) never goes stale on containers that are
   not rebuilt — never re-sync mid-issue while skills are still under
   development; (h) report the end state and wait for explicit operator
   confirmation before starting any next step — never chain into new
   work unprompted, or the paperwork drifts.
6. **Which repo gets the issue.** Generic engine work (usable by any
   pipeline) belongs to the engine repo; consumer-specific consumption
   and wiring belongs to the consumer repo — the project profile names
   both. Complementary work gets companion issues, one per repo.
   Cross-references are strictly one-way when either side is a public
   upstream/engine repository: consumer issues/PRs may link to the
   public engine issue/PR (e.g. `Relates to <owner>/<repo>#NNN` from
   consumer to engine), while public engine issues, PRs, commits, code,
   and docs remain standalone and must never reference or back-link to
   private consumer repositories, names, identifiers, or history.
   Never file engine work as a consumer issue (or vice versa) for
   convenience — propose the split to the operator first (rule 4),
   then link the pair.
7. **Tandem development.** When work spans the engine/consumer seam,
   raise the companion issue on the other repo, link per rule 6
   (one-way from consumer to a public upstream engine; never back-link
   from the public repo), and develop in tandem — engine change on the
   engine branch, integration plus verification on the consumer branch.
   Land in lockstep: open PRs in both repos with one-way
   cross-references where applicable, merge the engine PR first, then
   the consumer PR, verifying integration after each. Never merge a
   consumer PR that depends on unmerged engine work.
