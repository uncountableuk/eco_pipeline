# Contributing to eco_pipeline

Thank you for improving a tool used by conservation and wildlife survey
projects. Contributions are welcome from developers and ecologists alike.

## Development environment

- Python 3.12+ (the engine is tested on 3.12, 3.13 and 3.14).
- `rclone` on `PATH` for the real-binary sync test (`tests/test_sync_runner.py`);
  the standalone devcontainer installs it and CI installs it via apt.
- The standalone `.devcontainer/` configures Python 3.14 (its container runtime),
  `rclone`, the GitHub CLI, dev dependencies, an editable install, and pre-commit
  hooks. The library itself supports Python 3.12 and newer. Open the
  repository in VS Code or a Codespace to use it; no project secrets are
  needed.

For a local environment:

```bash
make install
```

## Workflow

1. Fork the repository (or create a branch if you have write access).
2. Branch from `main` with a descriptive name (for example
   `issue-NNN` for a tracked issue, or `fix/...`).
3. Make focused changes with tests and a changelog entry under
   `## [Unreleased]` in `CHANGELOG.md`.
4. Run the gates below until they are green.
5. Open a pull request against `main` with a clear description and gate
   evidence. Keep pull requests squash-friendly and scoped to one change.

## Gates

CI runs the same entrypoints as the local workflow:

```bash
make lint
make mypy
make test
make coverage-gate
make sync && make sync-check
```

- `make lint` — ruff check plus format check, zero errors and warnings.
- `make mypy` — strict typing over `src/`, zero errors.
- `make test` — offline pytest suite, zero skipped tests; never touches the
  network.
- `make coverage-gate` — suite with coverage, minimum 80%.
- `make sync` / `make sync-check` — regenerate and verify the generated harness
  view from the canonical `ai-tools/skills/` library. The underlying check is
  `python3 scripts/ai-tools/sync_skills.py --check`. Edit canonical skills
  only, never the generated files.

## Tests and live E2E

Unit tests use in-process fakes and small fixtures — no live GitHub, Google, or
Epicollect calls. The opt-in live suite exercises GitHub Releases round-trips,
conditional requests, idempotent deletes, and cleanup against synthetic
databases:

```bash
GH_TOKEN="<token>" make e2e
```

`make e2e` defaults to `uncountableuk/eco_pipeline`; override the target with
`ECO_PIPELINE_E2E_REPO=owner/repo` when testing a fork. The suite deletes every
release, tag, and asset it creates and asserts cleanup. Never use real survey
data or production releases for E2E.

## Standards

- **Stdlib-only runtime.** No third-party imports under `src/` — enforced by
  `tests/test_stdlib_guard.py`. Dev and test tooling lives in
  `requirements-dev.txt`.
- **Typing and lint.** Every function under `src/` is annotated (`make mypy`);
  security lint rules (`S`) are enabled (`make lint`). Never add bare
  suppressions or per-test skips.
- **Secrets.** Never commit secrets — keep tokens, OAuth credentials, private
  folder or sheet IDs, and personal data out of commits, tests, fixtures, logs,
  and issues. Use environment variables at runtime only.
- **Small units.** Prefer small, importable, independently testable modules;
  isolate network and subprocess boundaries behind injectable seams.
- **Changelog.** Record user-visible changes under `## [Unreleased]` in
  `CHANGELOG.md` using past tense.

## Reporting security issues

Do not open a public issue for a vulnerability. Follow
[`SECURITY.md`](SECURITY.md) and use GitHub Private Vulnerability Reporting.
