# Architectural Blueprint: First-Class Pipeline Configuration (`SiteConfig`, `StepConfig`, `ConfigStore`) & Per-Machine `StepCache`

**Status:** IMPLEMENTED
**Implemented in:** `v0.3.0`

**Target Repository:** `uncountableuk/eco_pipeline` (generic, stdlib-only Python ELT engine — target `v0.3.0`)

**Companion Documents:**
- `001-2026-12-eco_pipeline_state_of_the_union.md`
- `002-2026-12-composable_steps_workflows_live_frozen_engine.md` (`Step`/`Workflow` runner, handle injection, `.describe()`)
- `005-2026-12-ephemeral_runner_primitives_directional_sync.md` (`--ephemeral-outputs`, keep-set pruning)

**Audience:** Cold-reader engineers and AI coding agents implementing the configuration and cache services.

---

## 1. Context & Problem Statement

Earlier drafts attached runtime parameters to `Workflow`, while consumer
projects mixed secrets, infrastructure folder IDs, organizational constants,
and operator-tunable runtime filters in environment variables and container
configuration.

In a composable engine where `Step`s are reused across multiple `Workflow`s:

- **Runtime configuration belongs on the `Step` that consumes it**, persisted
  locally per machine so operator choices survive rebuilds, and overridable per
  run through CLI/API/dashboard forms;
- **Sitewide identity and hard domain rules** must be identical across every
  machine and must **not** be overridable by individual users;
- **Secrets must never leak** into Git-tracked code, local SQLite config,
  `.describe()` Markdown, or UI forms; and
- **Step output caching** must invalidate automatically when inputs,
  configuration, or site identity change, without manual cache-key plumbing
  and without syncing cache state across machines.

## 2. Options Considered

| Option | Assessment |
| --- | --- |
| Keep all configuration in `os.environ` / container env | Mixes secrets with rules, loses values across ephemeral runners unless duplicated in CI config, and cannot auto-describe/validate in CLI or dashboard. **Rejected.** |
| Store site rules in a second GitHub-Releases SQLite database | Creates a bootstrap paradox (the release adapter needs the canonical repo before it can connect) and weakens Git provenance between rules and code. **Rejected.** |
| Put runtime params on `Workflow` | Steps are reused across workflows; parameters belong with the consuming step. **Rejected.** |
| **Chosen:** four-tier configuration posture + per-machine SQLite `ConfigStore` + auto-salted `StepCache` | Preserves Git provenance for rules, per-machine operator freedom for options, strict secret validation, deterministic CLI/dashboard rendering, and cache isolation. |

## 3. Four-Tier Configuration Architecture

Every setting in an `eco_pipeline` project belongs to exactly one tier.
Environment variables and container config are never used for workflow
filters or domain business rules.

| Tier | Scope & Mutability | Backing Mechanism | Examples | Authority |
| --- | --- | --- | --- | --- |
| **1. Environment & Secrets** | Per-container / CI runner; never stored in Git or SQLite | `os.environ` (`Pipeline.__init__`, `register_google_auth`, `register_cloud_folder`) | `GITHUB_TOKEN`, `GOOGLE_DRIVE_*`, `EPICOLLECT_CLIENT_SECRET`, cloud folder IDs, `dev_mode` | Framework & OS |
| **2. Sitewide Identity & Rules (`SiteConfig`)** | Immutable at runtime; synchronized across all users/machines via Git | Code registration (`pipe.register_site_config(...)`) | `org_name`, `logo_path`, `client_repo`, `eco_pipeline_repo`, `rules={"min_individuals_per_sample": 3}` | Framework (Camp 1) / client steps only (Camp 2) |
| **3. Workflow Execution Flags** | Ephemeral per `run_workflow(...)` invocation | CLI flags / keyword args | `--no-cache`, `--ephemeral-outputs`, `--strict-quarantine` | Framework (`WorkflowRunner`) |
| **4. Step Runtime Config (`ConfigSpec`/`StepConfig`)** | Operator-mutable; persisted per machine | Local SQLite `ConfigStore` (`<data_root>/config/pipeline_config[.dev].sqlite`) + `--set` overrides | `period_start="2027-01-01"`, `period_end="today"`, `site_id=None`, `refresh=False`, `draft_banner=True` | Client steps (validated, persisted, described, and surfaced by framework) |

## 4. Tier 2 Specification: `SiteConfig`

### 4.1 Why Code Registration

`SiteConfig` is a frozen Python registration object in versioned code, for
four reasons:

1. **No Bootstrap Paradox:** `SQLiteReleaseAdapter` can derive `github_repo`
   from `SiteConfig.client_repo` before connecting.
2. **Scientific Provenance Integrity:** every published database is stamped
   with `git_commit`; Git-tracked rules guarantee a commit uniquely
   determines the rules that shaped the data.
3. **Zero Branding Duplication:** `logo_path` points directly at a repository
   file shared by the dashboard and programmatic report steps.
4. **True Runtime Immutability:** no `ConfigStore` table and no `--set` hook,
   so individual users cannot override sitewide rules.

### 4.2 Contract (`src/eco_pipeline/config.py`)

```python
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class SiteConfig:
    """Immutable sitewide identity & hard domain rules shared via Git."""

    # Camp 1: Framework-known identity, branding & canonical repos
    org_name: str
    client_repo: str                                       # "example-org/example-pipeline"
    eco_pipeline_repo: str = "uncountableuk/eco_pipeline"  # Fork-aware canonical engine slug
    pipeline_title: str = ""                               # Defaults to f"{org_name} Data Pipeline"
    logo_path: Path | None = None
    primary_color: str | None = None
    accent_color: str | None = None

    # Camp 2: Domain business rules (opaque to engine, read-only, identical for all users)
    rules: Mapping[str, Any] = field(default_factory=dict)

    def digest(self) -> str:
        """SHA-256 over identity fields, canonical rules JSON, and logo_path bytes."""
        ...
```

### 4.3 Validation & Framework Integration

- `SiteConfig.__post_init__` validates:
  - `org_name` is non-empty;
  - `client_repo` and `eco_pipeline_repo` match
    `^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`;
  - `rules` keys match `^[a-z][a-z0-9_]*$`, do not match secret-redaction
    patterns (Section 5.1), and contain only JSON-serializable immutable values
    (`str`, `int`, `float`, `bool`, `None`, or recursively frozen
    `tuple`/`Mapping` via `types.MappingProxyType`).
- `pipe.register_site_config(site_config: SiteConfig) -> SiteConfig`
- `pipe.site_config -> SiteConfig` (minimal default if unregistered)
- `pipe.get_client_repo_name() -> str` (raises `RuntimeError` if unset)
- `pipe.get_eco_pipeline_repo_name() -> str` (defaults to
  `"uncountableuk/eco_pipeline"`)
- **Auto-defaulting `github_repo`:** when `SiteConfig` is registered,
  `pipe.register_database(..., publish_to_github=True)` and
  `pipe.register_media_archive(..., publish_to_github=True)` default
  `github_repo` to `pipe.get_client_repo_name()` when `github_repo=None`.
- Any `step.fn` declaring `site: SiteConfig` receives `pipe.site_config`.

## 5. Tier 4 Specification: `ConfigField`, `StepConfig` & `ConfigStore`

### 5.1 Secret-Prevention Guardrail

To ensure credentials never leak into Git (`SiteConfig`),
`pipeline_config*.sqlite`, `.describe()` Markdown, or dashboard forms, both
`SiteConfig` (`rules` keys) and `ConfigField.__post_init__` (`field.name`)
match every key against `codes.DEFAULT_REDACT_KEY_PATTERNS` (`secret`,
`token`, `passwd`, `password`, `api[_-]?key`, `auth`, `bearer`, `session`).
Any match raises `ValueError` at registration time.

### 5.2 `ConfigField`, `ConfigSpec`, and `StepConfig`

```python
from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Literal

ConfigType = Literal["str", "int", "float", "bool", "date", "str_list"]


@dataclass(frozen=True)
class ConfigField:
    """Schema & default for one operator-configurable runtime option owned by a Step."""

    name: str
    type: ConfigType
    default: Any = None
    required: bool = False                 # True => resolved value MUST NOT be None/empty (`*` in UI/docs)
    choices: tuple[Any, ...] | None = None # Optional closed enum validation
    description: str = ""


ConfigSpec = Mapping[str, ConfigField]


class StepConfig(Mapping[str, Any]):
    """Immutable, type-validated config mapping injected into `step.fn(..., config=...)`."""

    def __getitem__(self, key: str) -> Any: ...
    def __iter__(self) -> Iterator[str]: ...
    def __len__(self) -> int: ...

    def require(self, key: str) -> Any:
        """Return non-None value for `key`, or raise ValueError naming step and key."""
        ...

    def digest(self) -> str:
        """Canonical SHA-256 hex digest of resolved key-value pairs (used by StepCache)."""
        ...
```

### 5.3 Type Coercion Rules

Uniform across code defaults, SQLite `ConfigStore`, CLI `--set`, and dashboard
forms:

| Type | Coercion / Validation |
| --- | --- |
| `str` | `str`, stripped; empty `""` coerces to `None` when `default is None` and `required=False`. |
| `int` | Strict `int` (rejects `bool`; parses integer strings such as `"2026"`). |
| `float` | Finite `float` (rejects `bool`, `NaN`, `Inf`). |
| `bool` | Parses `"true"/"1"/"yes"/"on"` → `True`, `"false"/"0"/"no"/"off"` → `False` case-insensitively. |
| `date` | Normalized ISO `"YYYY-MM-DD"` (accepts `datetime.date`, `"YYYY-MM-DD"`, `"DD/MM/YYYY"`, or symbolic `"today"`, resolved at workflow execution time via `pipe.clock.utcnow().date().isoformat()`). |
| `str_list` | `tuple[str, ...]` (accepts `Sequence[str]` or comma-separated `"A,B"`). |

### 5.4 Mandatory Fields (`required=True`, marked `*`)

- A `ConfigField(..., required=True)` may have `default=None` (forcing operator
  configuration before running) or a concrete non-`None` default (cannot be
  cleared to `None`).
- `.describe()` and dashboard forms render a trailing `*` (`period_start *`)
  and HTML `required`.
- **Pre-flight gate:** in `WorkflowRunner` Phase 3 (before Step 1), every
  step's resolved `StepConfig` is checked; any `required=True` field resolving
  to `None`, `""`, or `()` raises `MissingRequiredConfigError` naming every
  missing `[step.]key`.
- Step functions also call `config.require("key")` (defence in depth) so direct
  unit calls fail loudly.

### 5.5 Global Naming & Type Discipline

When steps are registered on a `Pipeline` (directly or via workflows), the
pipeline enforces global config-key consistency: if two steps declare a
`ConfigField` with the same `name` (e.g. `period_start` on two report steps),
both must declare the exact same `type` and compatible `choices`. Any type
conflict raises `ConfigRegistrationError` at construction/import time,
ensuring broadcast `--set period_start=2027-01-01` is unambiguous.

### 5.6 Addressing Syntax: Broadcast vs. Step-Qualified

Both `pipe.set_config(...)` (persistent) and
`pipe.run_workflow(..., overrides={...})` / CLI `--set` accept:
- **Broadcast (`"period_start": "2027-01-01"`):** applies to every step in the
  target scope declaring `period_start`. If zero steps declare it (or it is a
  read-only `SiteConfig.rules` key), raise `UnknownConfigKeyError` immediately.
- **Step-Qualified (`"produce_summary_report.period": "2026"`):** applies only
  to that step. Unknown step names or unknown keys raise
  `UnknownConfigKeyError`.

### 5.7 Per-Machine Persistent SQLite `ConfigStore`

- **Locations (dev-isolated, never synced or published):**
  - Production (`dev_mode=False`):
    `<data_root>/config/pipeline_config.sqlite`
  - Dev sandbox (`dev_mode=True`):
    `<data_root>/config/pipeline_config.dev.sqlite`
  - Lives on the persistent data volume, outside `CloudFolder` and GitHub
    Releases.
- **DDL:**
  ```sql
  CREATE TABLE IF NOT EXISTS step_config_values (
      step_name   TEXT NOT NULL,
      config_key  TEXT NOT NULL,
      value_json  TEXT NOT NULL,
      updated_at  TEXT NOT NULL,
      PRIMARY KEY (step_name, config_key)
  );
  ```
- **Symbolic `"today"`** on `"date"` fields is persisted literally as
  `"\"today\""` in `value_json` so it continues advancing each day rather than
  freezing to the day `config set` ran.
- **Resolution precedence (lowest → highest):**
  `Step ConfigSpec code default` → `Local SQLite ConfigStore` →
  `invocation --set / overrides`.
- Stale rows from removed/retyped fields are ignored or flagged cleanly on
  `config show`; `config reset` removes them.
- **Pipeline API:**
  - `pipe.get_config(workflow: str | None = None) -> dict[str, dict[str, Any]]`
  - `pipe.set_config(updates: Mapping[str, Any]) -> None`
  - `pipe.reset_config(*keys: str, all: bool = False) -> None`
- **CLI:** as specified in blueprint `002` §6.5.

## 6. Per-Machine Framework Cache (`StepCache`)

### 6.1 Storage & Isolation

- Managed by the engine at `<data_root>/cache/step_cache.sqlite`
  (`<data_root>/cache/step_cache.dev.sqlite` when `dev_mode=True`).
- Lives strictly outside `CloudFolder` and GitHub Releases — 100% per-machine,
  zero sync conflicts.
- Schema:
  ```sql
  CREATE TABLE IF NOT EXISTS step_cache (
      step_name   TEXT NOT NULL,
      cache_key   TEXT NOT NULL,
      digest      TEXT NOT NULL,
      updated_at  TEXT NOT NULL,
      meta_json   TEXT NOT NULL DEFAULT '{}',
      PRIMARY KEY (step_name, cache_key)
  );
  ```

### 6.2 Automatic Config Salting & Scoped Handle Injection

- Any step callable declaring `cache: StepCache` receives a handle pre-bound to
  `step.name` and pre-salted with
  `SHA256(site_config.digest() + ":" + step_config.digest())`.
- Step A physically cannot read or overwrite Step B's keys. Changing any
  `StepConfig` option (e.g. `--set draft_banner=false`) or any `SiteConfig`
  rule/logo file automatically misses cache and regenerates outputs.
- `no_cache=True` (`--no-cache`) forces `cache.is_fresh(...)` to return `False`
  while updating stored digests on `cache.record(...)`.

### 6.3 `StepCache` API

```python
class StepCache:
    @staticmethod
    def digest(*items: Any) -> str:
        """Order-sensitive SHA-256 over canonical JSON, bytes, Path file contents, and primitives."""
        ...

    def is_fresh(
        self,
        key: str,
        digest: str,
        *,
        required_path: Path | None = None,
    ) -> bool:
        """True iff not in no_cache mode, salted stored digest matches, and (when
        verify_output_paths=True and required_path is given) required_path exists on disk."""
        ...

    def record(
        self,
        key: str,
        digest: str,
        *,
        meta: Mapping[str, Any] | None = None,
    ) -> None:
        """Atomically upsert (step_name, key) -> salted digest."""
        ...

    def prune_missing_keys(self, active_keys: Iterable[str]) -> int:
        """Optional cleanup of stale keys for this step."""
        ...
```

`verify_output_paths` defaults to `True` for interactive machines. Blueprint
`005` defines the `--ephemeral-outputs` mode (`verify_output_paths=False`) for
ephemeral CI runners where restored cache entries are trusted even when local
output files are absent.

## 7. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `src/eco_pipeline/config.py` | **New** | `SiteConfig`, `ConfigField`, `StepConfig`, secret-key guard, coercion/validation, global key/type consistency, `ConfigStore` (`pipeline_config[.dev].sqlite`). |
| `src/eco_pipeline/cache.py` | **New** | `StepCache` (`step_cache[.dev].sqlite`), auto-salting, `verify_output_paths`, `no_cache`, digest utility. |
| `src/eco_pipeline/steps.py`, `workflow.py`, `cli.py`, `describe.py` | **Modify / New** | Inject `config`/`site`/`cache` handles; derive `workflow.config_schema()`; CLI `config show|set|reset`; render config tables in `.describe()`; emit `CONFIG_UPDATED (INFO)`. |
| `src/eco_pipeline/codes.py`, `doc/elt/*.md`, `tests/test_log_registry.py` | **Modify** | Register `CONFIG_UPDATED (INFO)`; reconcile public docs and generic skills; no consumer-specific content. |

### Testing & gates

- Unit tests cover dev/prod file isolation, secret-key rejection on both
  `SiteConfig` and `ConfigField`, coercion for all six types, `required=True`
  pre-flight failures, `"today"` clock resolution and literal persistence,
  global key/type conflict detection, broadcast vs. step-qualified overrides,
  cache salting on config/site changes, `no_cache`, and stale-row handling.
- Gates: `make lint`, `make mypy`, `make test` (zero skips),
  `make coverage-gate` (≥ 80%), `make sync-check`.

## 8. Consequences & Roadmap Implications

- **Easier:** consumers declare operator options once on steps; CLI and
  dashboard share one validation/resolution path; config and site changes
  automatically invalidate cached outputs; secrets are blocked structurally.
- **Harder / migration notes:** existing consumer scripts reading
  task-filter environment variables must migrate those values to `StepConfig`
  or `SiteConfig`; stale environment documentation and runbooks must be
  cleaned up in consumer repositories.
- **Unblocks:** `WorkflowRunner` Phase 0/1 resolution (blueprint `002`),
  dashboard config forms (blueprint `004`), ephemeral output mode (blueprint
  `005`), and engine release `v0.3.0`.
