---
name: testing
description: Testing rules for the eco_pipeline generic engine. pytest suites, zero-skip rule, coverage bar.
scope: project
project: eco-pipeline
---

# Testing (eco-pipeline)

Task skill: how to prove engine code works. Invoked by `project-issue`
(step: gate every phase) and `project-release` (standing gates).

## Rules

- **Runner:** `pytest` via `make test`. New suites live beside the code
  they cover (`tests/`); fixtures use small committed samples or
  in-process fakes — never live GitHub/API calls.
- **Network seam:** anything touching the network is isolated behind an
  injectable boundary (base URL, opener, or client object) that unit
  tests double with a fake in-process HTTP server. `make test` makes
  zero network calls, full stop.
- **Zero-skip rule:** merged suites report zero skipped/incomplete. No
  `pytest.mark.skip`, no conditional skips to dodge a red phase — a red
  phase is documented, committed, then fixed.
- **Coverage bar: 80%+** (`make coverage-gate`). Below-bar results get a
  time-boxed top-up or a written waiver in the issue — never silent.
- **Static typing:** `mypy` strict via `make mypy` — zero errors. Every
  `src/` function is annotated; suppressions are never bare (exact error
  code plus an inline `# reason`).
- **Security lint:** ruff `S` rules (Bandit set) via `make lint` — zero
  errors AND warnings. Every `noqa` names its exact code plus an inline
  reason; per-file ignores exist only for `S101` in tests. Standalone
  `bandit` is deliberately not used — ruff `S` covers the identical rule
  family.
- **Gate evidence:** paste the full gate output (lint + mypy + test +
  coverage lines) into the issue phase note and the PR body.

## E2E (separate, opt-in)

Live GitHub proof lives OUTSIDE `make test`: `make e2e`
(`tests/e2e/`, marked so default runs exclude it), requiring
`ECO_PIPELINE_TOKEN`. It uses tiny synthetic artefacts (throwaway ids,
few-KB DBs — never real data) and **deletes every artefact it creates**
(releases, tags, assets), asserting the cleanup. E2E never runs in CI
by default (manual / `workflow_dispatch` only).

## E2E decision (per change)

Every `project-issue` plan records an explicit end-to-end decision: add
unit coverage plus extend the E2E suite, or state why not (e.g. pure
refactor fully covered by doubles — then the manual E2E check, if any,
goes to the operator as copy-paste commands).
