---
name: workflows
description: Index and router for all Workflow skills. Helps the operator choose the right workflow or drop to a task skill directly.
scope: generic
---

# Workflows (router)

Start here when the task needs a workflow but you are not sure which.
Short-lived triage, not a workflow itself — once chosen, the workflow
drives (see `session-protocol`).

**[workflows · Step 1: choose]** Ask what the operator wants to get done,
then route:

| Want | Invoke |
|---|---|
| New feature or bug fix (project resolved at entry) | `project-issue` |
| Full release protocol (project resolved at entry) | `project-release` |
| A new workflow built for a recurring job | `workflow-create` (formerly `create-workflow`) |
| One focused task inside a workflow's flow (audit the skill library, …) | the task skill directly (`skills-audit`, …) |

If the job fits no workflow and is not a one-off task-skill call, say so
and offer `workflow-create` to build one. Project-specific workflows
(e.g. a repo's pipeline runner) are listed in the project profile
(`ai-tools/projects/<name>.md`), never in this shared router.

## Router maintenance (for workflow authors)

Adding a workflow means adding a row above: id, one-line trigger,
target skill. Renames keep a `(formerly <old-id>)` note. Removing one
means removing its row. Never leave a row pointing at a skill that does
not exist — the sync validation does not check this table, so check it
by hand before committing.
