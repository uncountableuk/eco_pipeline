---
name: changelog
description: Ensure consistent version tracking, meaningful commit messages, and a clean project history.
scope: project
project: eco-pipeline
requires: issue-management, pr-management
---

# Changelog & Commit Discipline Skill

**Purpose:** Ensure consistent version tracking, meaningful commit messages, and a clean project history
**When to Use:** Every commit, every merge, every release

---

## Changelog Management

### File: `CHANGELOG.md` (root)

Single Keep-a-Changelog log at the repo root (one engine library — no
per-component split). Format:

```markdown
# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

### Added

- ...

## [2026-12-10]

...
```

Rules:

1. **Every branch stages under `## [Unreleased]`** — never pre-date
   with a guessed merge day. The final PR to `main` stamps the date:
   renames `## [Unreleased]` to `## [YYYY-MM-DD]` (intended merge day;
   same-day merges append under an existing date heading).
2. **Interim sub-PRs touch no changelog** — entries defer to the final
   PR to avoid conflicts.
3. Use past tense: "Added", "Fixed", "Changed".
4. Keep entries concise but specific (name the modules, env vars, skills
   touched).
5. The first major feature (e.g. the release adapter) is recorded as an
   `### Added` entry under `[Unreleased]` — "major" is a scope note in
   the entry text, not a separate file or version bump on the branch
   (version bumps, if ever needed, are release-issue business).

Milestone and PR mechanics live in their single homes — this skill
owns only entry discipline.

## Commit Messages

### Format

PR titles follow the same `<type>: <description>` shape — see
`pr-management` §2 (no issue number in the title; the link goes in the
body as `Resolves #NNN`). Squash-merge commit subjects follow that shape
too:

```
<type>: short description

Optional longer description explaining the why behind the change.

Resolves #NNN
```

### Types

| Type       | Usage                                  |
|------------|----------------------------------------|
| `feat`     | New feature or functionality           |
| `fix`      | Bug fix                                |
| `refactor` | Code restructuring without behaviour change |
| `style`    | Formatting, whitespace, ruff fixes     |
| `docs`     | Documentation only                     |
| `test`     | Adding or updating tests               |
| `chore`    | Build scripts, CI, tooling             |
| `ci`       | CI workflow changes                    |

## Pre-Commit Checklist

Before every commit, verify:

1. **Tests pass:** `make test` (zero skipped; per-test skips banned —
   see the `testing` skill's zero-skip rule)
2. **Ruff clean:** `make lint` (zero errors AND zero warnings)
3. **No debug code:** no stray prints, tokens, or credentials
4. **Changelog updated:** entry added under `## [Unreleased]`
   (interim sub-PRs: none — deferred to the final PR)
5. **Issue plan updated:** implementation notes reflect current progress
   (plans live in GitHub issues, never in markdown files)
