# Project profile: eco-pipeline

Single-project repo. Generic, stdlib-only Python engine for ecologist
workflow pipelines (consumed by downstream project repositories, which
wire their own forms, Drive/Sheets, and analysis on top).

## Operating modes (philosophy)

Two consumers, one direction of travel:

- **Framework developer (now — the only mode in play).** The operator
  is the developer: they make every judgment call (scope, issues,
  merges). The AI pushes branches and cleans up after merges; merging
  itself is the operator's call. Skills exist to make the AI's execution
  rigorous and recorded, not to replace the operator's decisions.
- **Downstream consumer (later).** Project repositories consume this
  engine as a library. Engine changes that need consumer-side wiring get
  companion issues over there (`issue-management` rules 6–7); the engine
  never inlines consumer-specific logic.

Write every skill so the downstream mode stays clean: explicit steps, no
assumed knowledge, every decision recorded on the issue.

## Layout

- `src/eco_pipeline/` — generic engine (`sqlite_release/` release
  adapter, future services beside it). Stdlib only at runtime.
- `ai-tools/` — canonical skills library, this profile, opencode config.
- `scripts/ai-tools/` — skill sync tooling + its tests (stdlib-only).
- `doc/` — operator docs; engine contracts live in `doc/elt/`
  (spec, not target — never implement by editing the blueprint).
- `doc/blueprints/` — standalone, numbered, append-only architecture
  blueprints (`NNN-YYYY-MM-slug.md`); start with `001` state of the
  union. Binding guidance for engine issues and the public-standalone
  rule.
- `tests/` — unit suites (fake in-process doubles for network);
  `tests/e2e/` — live GitHub proof, excluded from `make test`.

## Operation

- **Standalone repo.** Opened alone (`code .` in this root, local or
  Codespaces), this repo knows nothing about any downstream consumer
  repository or its history. Downstream checkouts may also see this repo
  as a sibling, but that direction is theirs — nothing here depends on
  it. Every artifact in this repo (code, comments, tests, fixtures,
  commits, issues, PRs, docs, blueprints) must read and make complete
  sense to a public reader who knows nothing about any consumer
  repository: never write consumer names, IDs, domain schemas, history,
  or backlinks here.
- **Auth:** `uncountableuk/eco_pipeline` is public — anonymous clone and
  install require no token. Maintainer pushes use `ECO_PIPELINE_TOKEN`
  mapped to `GH_TOKEN`/`GITHUB_TOKEN` (fine-grained PAT with `Contents`
  + `Issues` + `Pull requests` read/write, plus `Workflows` scope
  whenever a branch touches `.github/workflows/`). Non-interactive
  shells (agents, scripts) use explicit per-command prefixes
  (`GH_TOKEN="$ECO_PIPELINE_TOKEN" gh ...`); never export or print
  tokens. A 403/404 means the wrong token, never a broken remote —
  confirm identity with `gh api user --jq .login` under the same env.

## Gates

- `make lint` — ruff (incl. `S` security rules), zero errors AND warnings.
- `make mypy` — strict types, zero errors.
- `make test` — pytest, verbose OK, zero skipped. Never touches the
  network (E2E lives in `make e2e`, opt-in with a token).
- `make coverage-gate` — 80%+ (day-1 bar; raise when the suite matures).
- `python3 scripts/ai-tools/sync_skills.py --check` — generated
  `AGENTS.md` + `.opencode/skills/` match canonical (regen, never
  hand-edit generated files).
- Branches: `issue-NNN` off `main`; squash-merge back with
  `Resolves #NNN`. **Milestone routing (single home):** use target-version
  engine SemVer milestones per `doc/blueprints/001` — `v0.3.0` (Wave 2),
  `v0.4.0` (Wave 3), `v0.5.0` (Wave 4).

## Guardrails

- Stdlib-only runtime: no third-party imports in `src/` (urllib over
  httpx/requests, sqlite3 over ORMs). Dev/test tooling per
  `requirements-dev.txt` only.
- Secrets from env only (`ECO_PIPELINE_TOKEN` as `GH_TOKEN`/
  `GITHUB_TOKEN` at runtime). Never commit, never log, never paste
  into issues.
- No live-service calls in unit tests — stub GitHub at the boundary
  (fake in-process HTTP doubles); fixtures are small committed samples.
  Live proof is E2E-only, with tiny synthetic DBs, and deletes every
  artefact it creates.
- Push freely (publish/update/delete merged branches); never merge,
  never push to `main` directly — merges are the operator's.

## Conventions

- Small importable pure units, one concern per module, with their tests
  (concurrent TDD).
- Changelog: single root `CHANGELOG.md`, entries under `[Unreleased]`,
  stamped to date on merge (see `changelog` skill).
- Plans live in GitHub issues (Goal/Architecture/Config/Testing/Phased
  plan + explicit E2E decision), never in markdown files.
