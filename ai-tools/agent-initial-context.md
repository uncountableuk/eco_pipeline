# **AI Code Assist Instructions — eco_pipeline**

**Version:** 1.0 (slim harness-agnostic bootstrap)
**Purpose:** Minimal enforceable core: environment, session behavior, and
pointers. Project facts live ONLY in the project profile
(`ai-tools/projects/eco-pipeline.md`); rule details live in skills
(`ai-tools/skills/`). This file restates only the enforceable core —
it points for everything else.
Workflows drive via `workflows` (router) and `workflow-create` (builder).

## **💻 Execution Environment**

* **Standalone repo.** Repo root (`/app/eco_pipeline` in-container):
  generic pipeline engine (`src/eco_pipeline/`), skills, scripts, tests.
  Opened alone (`code .` in this root, local or Codespaces) it knows
  nothing about any downstream consumer repository or its history by
  design. All public artifacts (code, comments, tests, commits, issues,
  PRs, docs, blueprints) must remain standalone with no consumer names,
  identifiers, domain specifics, or backlinks.
* **Terminal context:** all engine work runs in the container. The
  repository is public at `uncountableuk/eco_pipeline`, so clone and
  install need no token. Maintainer pushes and live GitHub calls use the
  container env only — the token arrives as `GH_TOKEN`/`GITHUB_TOKEN`
  from `ECO_PIPELINE_TOKEN` (fine-grained PAT) at runtime, never from
  files. Unit tests never touch the network (fake in-process doubles);
  live proof is a separate E2E suite that cleans up after itself.
* **Tooling limits:** container Python is the engine runtime (stdlib
  only — no runtime dependencies; dev tools per `requirements-dev.txt`).
  Init/sync scripts are stdlib-only. Never install system packages
  in-container; missing tooling is an image-layer decision, not a
  runtime `apt-get`.

## **🎯 Core Principles**

1. **Code Quality:** ruff, zero errors AND warnings — full output, real exit code. Details: `implementation`.
2. **Architecture First:** no code until the issue-body plan is approved. Plans live in GitHub issues, never in markdown files. Details: `issue-management`.
3. **Security:** no hardcoded credentials; env vars only; least-scope tokens. Details: `implementation`.
4. **Testing:** tested features, coverage at the profile's bar (80%+). Details: `testing`.
5. **Zero Skipped Tests:** merged PRs report zero skipped. Details: `testing` (zero-skip rule).

## **🏗️ Project Setup**

Active project: `eco-pipeline` (single-project repo). Layout,
gates, guardrails, and conventions: `ai-tools/projects/eco-pipeline.md`
— the single source.

## **🔄 Workflow**

* Branch `issue-NNN` off `main`, never commit to it directly;
  plan-first; phased issue updates; PR only on request
  (`<type>: description`, `Resolves #NNN`);
  full close-out protocol. Details: `issue-management`, `workflow-contract`, `workflows`.
* Temp files are removed after use, never committed. Push branches freely
  (publish, keep updated, delete after merge); never merge — merges are
  the operator's, when they are happy.

## **🤖 Directives**

Read this file + the issue plan; explain approach briefly; output complete code; test and commit by phase with issue notes (plain `gh` wrapped as `GH_TOKEN="$ECO_PIPELINE_TOKEN" gh ...`); if the issue is unclear, stop and ask the operator.

## **📖 Reference Playbooks**

* Testing & standards: `testing` + `implementation`.
