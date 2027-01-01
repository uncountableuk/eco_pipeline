---
name: implementation
description: Guide AI agents through Python implementation for the eco_pipeline generic engine. Standards and secrets handling.
scope: project
project: eco-pipeline
---

# Implementation (eco-pipeline)

Task skill: how to write engine code. Orchestrated by `project-issue`;
gated by `testing`; released by `project-release`.

## Standards

- **Python 3.12+** (container runtime 3.14), stdlib-only runtime. No third-party imports in
  `src/` — `urllib` over httpx/requests, `sqlite3` over ORMs, stdlib
  subprocess over shell-outs. New runtime dependencies need an explicit
  operator decision recorded on the issue first (10-year maintenance
  horizon: every dependency is a liability).
- **Lint gate:** `make lint` (ruff, incl. `S` security rules) — zero errors
  AND warnings. Suppressions name the exact code plus an inline reason;
  never bare, never broad.
- **Type gate:** `make mypy` (strict) — zero errors. Annotate everything
  in `src/`; never commit an untyped def to silence the checker
  (restructure instead). Third-party gaps live in `mypy.ini` per-module
  overrides only — never a global `ignore_missing_imports`.
- **No hardcoded credentials.** Ever. Secrets come from the environment
  only (`ECO_PIPELINE_TOKEN` as `GH_TOKEN`/`GITHUB_TOKEN` at runtime —
  see the project profile). Never paste values, never log them, never
  commit them.
- **No hardcoded paths.** Repo-relative resolution from the calling
  context with documented defaults; no machine-specific absolutes.
- Small pure units over monoliths: each collaborator is independently
  importable and testable behind a thin facade.

## Workflow notes

- Follow the issue-body plan (`project-issue` step 0); concurrent TDD —
  code lands with its tests in the same phase.
- Network-touching code sits behind a seam tests can double
  (injectable base URL / session); subprocess use is wrapped so tests
  can stub it.
- Report per phase: files changed, `make lint` + `make mypy` output, tests added.
- Temp/scratch files removed after use, never committed.
