# Architectural Blueprint: Multi-Pipeline Web Dashboard, Registry & Switcher

**Status:** IMPLEMENTED
**Implemented in:** `v0.4.0`

**Target Repository:** `uncountableuk/eco_pipeline` (generic, stdlib-first Python ELT engine — target `v0.4.0`)

**Companion Documents:**
- `001-2026-12-eco_pipeline_state_of_the_union.md`
- `002-2026-12-composable_steps_workflows_live_frozen_engine.md`
- `003-2026-12-first_class_configuration_and_step_cache.md`
- `005-2026-12-ephemeral_runner_primitives_directional_sync.md`
- `007-2027-01-engine_portability_extensibility_and_lineage_hardening.md`

**Audience:** Cold-reader engineers and AI coding agents implementing the engine dashboard (`v0.4.0`) without prior conversation context.

---

## 1. Context

A single consumer repository may define more than one `Pipeline`. `Pipeline` is already an
independent object graph rather than a process singleton, so separate pipeline factories can
already coexist in one codebase and be invoked independently via the CLI. What does **not**
exist is a safe way to serve several of them from one browser control plane:

- The planned dashboard CLI accepts one `--app pkg.mod:factory` returning one `Pipeline`.
- There is no pipeline identity (`pipeline_id`) or display title, no registry, and no switcher.
- Engine control-state paths are rooted directly at `<data_root>` (`config/pipeline_config[.dev].sqlite`,
  `cache/step_cache[.dev].sqlite`, `logs[-dev]/`). Two pipelines sharing a data root would overwrite
  each other's operator configuration, cache and run logs. Physical databases and their
  `.dev_sandbox` (`<data_root>/db/<db_id>.sqlite`, `<data_root>/db/.dev_sandbox/<db_id>.dev.sqlite`)
  and `.pipeline.lock` are intentionally shared per data root (see §3.3).
- All dashboard routes are unqualified, so custom tabs, charts, workflow actions, config forms,
  run panels and downloads have no pipeline scope.

This blueprint is the **separate multi-pipeline dashboard capability** that blueprint
`004-2026-12-built_in_web_dashboard_client_tabs.md` (still `DRAFT`) depends on. Blueprint `004`
owns the dashboard server, route-security, branding, `DashboardTab`/`UIBlock` and
Markdown/dependency-governance contracts; this blueprint owns pipeline identity, registry,
switching, pipeline-scoped routing and state isolation. It does not supersede `004`.

## 2. Options Considered

| Option | Assessment |
| --- | --- |
| One dashboard process/port per pipeline | Requires multiple bound ports/processes, fragments operator navigation and contradicts the single-control-plane goal. **Rejected.** |
| Auto-discovery by importing every module or scanning the filesystem | Implicit import side effects, unpredictable load order, hard to test, unsafe in a consumer codebase. **Rejected.** |
| One global UI context shared by all pipelines with unqualified routes | Cross-pipeline leakage of tabs, runs, config and downloads; impossible to deep-link safely. **Rejected.** |
| External plugin/entry-point discovery as the primary mechanism | Useful later, but adds packaging complexity before an explicit registry contract exists. **Deferred.** |
| **Chosen:** explicit `DashboardApp`/pipeline registry + pipeline-scoped routes + per-pipeline state namespaces, served by one HTTP process on one port | Predictable, declarative, testable, supports multiple pipelines in one repo or data root, and preserves legacy single-pipeline `--app` usage. |

## 3. Decision

### 3.1 One Process, One Port, Many Pipelines

- A single `python3 -m eco_pipeline.dashboard` process binds one host/port (default/example
  `8050`) for a given `<data_root>` and serves every pipeline registered in its `DashboardApp`.
- No per-pipeline server process and no second dashboard port are introduced.
- Each pipeline remains independently runnable via the CLI; the dashboard is an additional
  control plane over the same `Pipeline` definitions.

### 3.2 Explicit Pipeline Registration (`DashboardApp` / Registry)

The engine exposes a small public application/registry contract, for example:

```python
@dataclass(frozen=True)
class PipelineRegistration:
    pipeline_id: str                   # stable URL slug: ^[a-z0-9][a-z0-9_-]*$
    title: str                         # display name in the switcher/top bar
    factory: Callable[..., Pipeline]   # same signature convention as CLI --app factories
    default: bool = False              # at most one default pipeline
    order: int = 0                     # stable switcher ordering tie-breaker

class DashboardApp:
    def register(self, registration: PipelineRegistration) -> None: ...
    @property
    def pipelines(self) -> tuple[PipelineRegistration, ...]: ...
    def get(self, pipeline_id: str) -> PipelineRegistration: ...

def build_app(data_root: str | Path, *, dev_mode: bool = False) -> DashboardApp: ...
```

- **Registration is explicit and declarative.** A project exports one app factory (e.g.
  `--app my_project.dashboard:build_app`) whose function calls `registry.register(...)` for each
  pipeline definition (or delegates to each pipeline module's own `register_dashboard(registry)`
  function). Import-time side effects are not required or relied upon.
- **Each pipeline definition owns its registration** (ID, title, factory, default/order) in its
  module, so adding a pipeline does not require editing the HTTP server.
- `pipeline_id` must be unique, non-empty and match `^[a-z0-9][a-z0-9_-]*$`. Duplicate IDs,
  multiple defaults or invalid slugs fail fast at app construction.
- **Pipeline identity belongs in the pipeline definition, not only in the dashboard.** A
  pipeline factory whose pipeline is registered under an ID (for example
  `build_example_pipeline`) must pass that same `pipeline_id` to `Pipeline(..., pipeline_id=...)`
  itself. Construction/registration validates `built_pipeline.pipeline_id == registration.pipeline_id`
  (or propagates the registered ID when the factory has no explicit identity), so CLI, notebook
  and dashboard invocations of the same pipeline resolve the same config/cache/log directories.
  A dashboard-only injected ID would split CLI and UI state and is forbidden.
- **Legacy compatibility:** if the `--app` factory returns a `Pipeline` instead of a
  `DashboardApp`, the dashboard wraps it as a one-pipeline registry with
  `pipeline_id="default"` and title taken from `SiteConfig.pipeline_title` (or fallback
  `org_name`). Single-pipeline projects need no code changes.
- The app factory follows the CLI's existing signature probing (`data_root`, `dev_mode` accepted
  as keyword args or positional defaults). Built pipeline instances are cached per
  `(pipeline_id, dev_mode)` so the DEV/PROD switcher and pipeline switcher have consistent
  registries; construction failures surface clearly rather than crashing an unrelated pipeline.

### 3.3 State Isolation & Explicit Shared Assets

- `Pipeline` gains an optional `pipeline_id: str | None = None` (kept out of the required
  positional signature; default `None` preserves existing single-pipeline layouts).
- When `pipeline_id` is supplied, engine-owned mutable control state is namespaced beneath the
  data root, e.g.:
  - `pipelines/<pipeline_id>/config/pipeline_config[.dev].sqlite`
  - `pipelines/<pipeline_id>/cache/step_cache[.dev].sqlite`
  - `pipelines/<pipeline_id>/logs[-dev]/`
- When `pipeline_id` is `None`, existing paths (`config/...`, `cache/...`, `logs[-dev]/`) remain
  unchanged; no migration is forced for existing single-pipeline consumers.
- **Data assets are not hidden or auto-duplicated.** Each pipeline declares the `Database`,
  `TableSet`, `CloudFolder`, `LocalFile`/`LocalDir` and media handles it reads/writes. Two
  pipelines may intentionally share a database or cloud folder (for example a downstream pipeline
  consuming an upstream pipeline's output), and that sharing is visible in code and topology.
- **Dev sandbox stays shared with the database it belongs to.** Physical SQLite databases and
  their dev sandboxes remain at `<data_root>/db/<db_id>.sqlite` and
  `<data_root>/db/.dev_sandbox/<db_id>.dev.sqlite` and are **not** namespaced per `pipeline_id`.
  A downstream pipeline in `DEV SANDBOX` mode that intentionally consumes an upstream pipeline's
  database must resolve the same `.dev_sandbox` file (otherwise dev-mode cross-pipeline inputs
  would be impossible).
- **Single-writer safety:** `PipelineLock` remains rooted at the shared data root
  (`<data_root>/.pipeline.lock`) so pipelines sharing mutable data assets cannot write
  concurrently; independent data roots have independent locks. Lock metadata records the owning
  `pipeline_id` and workflow for observability.
- **DEV/PROD mode is per pipeline** in the dashboard cookies:
  `Set-Cookie: eco_mode_<pipeline_id>=dev|prod; Path=/p/<pipeline_id>; HttpOnly; SameSite=Strict`
  (or equivalent path-scoped cookie). `eco_mode_<A>`/`eco_mode_<B>` are independent; toggling mode
  for one pipeline never flips another pipeline's mode.

### 3.4 Routing, Switcher & Browser Context

All pipeline-facing route families defined in blueprint `004` are scoped under
`/p/<pipeline_id>/...` as follows:

1. `GET /` — redirect to the default pipeline's default tab (or `/p/<id>/workflows`).
2. `GET /p/<id>` — redirect to that pipeline's default tab/`workflows`.
3. `GET /p/<id>/brand/logo` — active pipeline's configured logo.
4. `GET /p/<id>/tabs/<tab_id>` — render that pipeline's registered custom `DashboardTab`.
5. `POST /p/<id>/tabs/<tab_id>/action/<action_id>` — pipeline-scoped action form/outcome.
6. `GET /p/<id>/images/<tab_id>/<image_id>` — pipeline-scoped chart/image bytes.
7. `GET /p/<id>/workflows` — standard **Workflows & Runs** tab for that pipeline.
8. `POST /p/<id>/workflows/<workflow_name>/run` — validate overrides and spawn subprocess for
   that pipeline's workflow.
9. `POST /p/<id>/config` and `POST /p/<id>/config/reset` — persist/reset that pipeline's
   `ConfigStore` rows.
10. `GET /p/<id>/runs/live-panel` — stream that pipeline's lock/run/log state.
11. `GET /p/<id>/health` — standard **Data Health** tab.
12. `GET /p/<id>/data` — standard **Tables & Files** tab.
13. `GET /p/<id>/files/download` — traversal-guarded download for that pipeline's assets.
14. `GET /p/<id>/topology` — topology rendered from that pipeline's `describe()`.
15. `POST /p/<id>/mode` — toggle active mode for that pipeline only.
16. `GET /static/<filename>`, `GET /healthz` (process liveness) — global non-pipeline routes.

Additional requirements:

- Unknown `pipeline_id` or a tab/image/action not registered on that pipeline returns `404`.
- **Top-right pipeline switcher** lists all registered pipelines (title; slug/title disambiguated
  if needed), marks the active one and preserves the current view where that pipeline supports it
  (e.g. `/p/A/workflows` → `/p/B/workflows`, `/p/A/topology` → `/p/B/topology`); otherwise it falls
  back to that pipeline's default tab. Switching updates the active-pipeline cookie/session and
  triggers a full refresh; no relying on HTMX state from another pipeline.
- **Custom tabs are per-pipeline.** `Pipeline.register_dashboard_tab(...)` registrations belong
  to that `Pipeline`; only the active pipeline's standard tabs + custom tabs appear in nav/landing
  selection. A consumer that wants a screen on several pipelines registers it on each pipeline
  (optionally through a shared helper); the engine does not broadcast tabs implicitly.
- **Branding and labels** (title, logo, CSS variables, external links/rules) come from the active
  pipeline's `SiteConfig`; the top bar shows the active pipeline identity alongside the
  switcher.
- All forms, redirects, HTMX fragments and downloads include the pipeline prefix so a request can
  never act on a different pipeline's workflow/config/asset accidentally.

### 3.5 Subprocess Runs and Locking

- Run buttons still spawn an isolated child process (`sys.executable -m eco_pipeline.cli ...`)
  with one-shot overrides, `--no-cache`, `--strict-quarantine` and the selected mode.
- To resolve the correct pipeline from a multi-pipeline app, the CLI gains an optional
  `--pipeline <pipeline_id>` selector. When `--app` returns a `DashboardApp`, `--pipeline` is
  required unless the app has exactly one registered pipeline; legacy single-`Pipeline` apps need
  no selector.
- The child process uses the same `PipelineRegistration` factory and pipeline-scoped state paths
  as the server, and contends on the shared `<data_root>/.pipeline.lock` when applicable.
- The lock pill/live panel is shared-lock-aware: any pipeline view inspects the shared
  `<data_root>/.pipeline.lock`, renders busy with the owning `pipeline_id`/workflow (e.g.
  "Running `botanical-survey` / `daily-survey-sync`") and disables Run buttons up front for
  pipelines on that data root; lock contention still falls back to `409 Conflict` without
  disturbing other pipelines' configuration or logs.

### 3.6 Relationship to Blueprint `004`

Blueprint `004` depends on this blueprint and remains binding for the dashboard UI/server
contracts listed below; where `004`'s single-pipeline wording conflicts with multi-pipeline scope,
this blueprint governs:

- governed `markdown-it-py>=3.0,<4.0` (allowlisted only in the Markdown renderer) and
  SHA-256-verified vendored HTMX/PicoCSS/Mermaid assets with `scripts/vendor_dashboard_assets.sh`;
- stdlib `ThreadingHTTPServer` + fixed route table + CSRF/Origin, path-traversal and CSP guards;
- `DEV SANDBOX` ↔ `PRODUCTION` mode semantics and confirmation prompts;
- four standard engine tabs, `DashboardTab`/`DashboardContext` and the `UIBlock` catalogue;
- Markdown/Mermaid server rendering with offline browser compilation;
- secret redaction/no secret rendering in UI;
- localhost/port-forwarded security posture (not a public multi-tenant service).

## 4. Consequences

### Easier

- One repo can host multiple pipeline definitions (e.g. ingest/report pipelines plus downstream
  analytical pipelines) behind one dashboard process and one port.
- Adding a pipeline is declarative registration with its own ID/title/tabs; no server edits.
- Per-pipeline state isolation prevents configuration/cache/log collisions while still allowing
  intentional shared assets to be declared explicitly.

### Harder / migration notes

- Every dashboard route, form action, HTMX partial and subprocess invocation carries pipeline
  identity; templates and tests must verify no unscoped route remains.
- Legacy single-pipeline app usage stays compatible, but explicit multi-pipeline apps must choose
  stable `pipeline_id` slugs (URLs/bookmarks depend on them).
- `Pipeline` state-path changes are opt-in via `pipeline_id`; apps that supply it start with fresh
  pipeline-scoped config/cache/log directories (documented migration note, no silent data copy).

## 5. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `src/eco_pipeline/dashboard/*` | **New** | Dashboard package: `DashboardApp`/`PipelineRegistration`/registry, multi-pipeline router/state, server/security/routes, tabs/UIBlocks, renderer/assets integration. |
| `src/eco_pipeline/pipeline.py` | **Modify** | Optional `pipeline_id` and state-path namespacing; `register_dashboard_tab` remains per pipeline; app/CLI-friendly construction. |
| `src/eco_pipeline/cli.py` | **Modify** | Accept `DashboardApp`-returning `--app`, optional `--pipeline` selector; preserve legacy single `Pipeline` factory. |
| `src/eco_pipeline/interfaces.py`, `__init__.py` | **Modify** | Export public dashboard/registry contract (and `LiveFetchable`/resolver seams from blueprint `007`). |
| `tests/*` | **New / Modify** | Two-pipeline fixture: switcher, scoped routes, tab/config/mode/run/log isolation, legacy compatibility, 404/security tests. |
| `doc/elt/*.md`, `CHANGELOG.md` | **Modify** | Document registry/app factory, `--pipeline`, state paths and migration notes. |

## 6. Verification Requirements

- Offline unit tests and in-process HTTP tests:
  - app construction validation (slug regex, duplicate ids, single default, legacy `Pipeline`
    auto-wrap);
  - two-pipeline fixture switching across tabs/workflows/topology/config/images/downloads and
    verifying isolation and unknown-pipeline/tab 404s;
  - custom tab registered only on pipeline A is absent from pipeline B's nav/routes; registering
    the same tab on both is allowed;
  - per-pipeline config save/reset/mode and run/log/lock isolation;
  - CSRF/Origin, CSP, path traversal, HTML escaping, vendored checksums, dependency guard;
  - CLI subprocess `--pipeline` selection and lock contention `409`.
- Manual browser check on a desktop/forwarded-port environment (not a live-service E2E).
- Gates: `make lint`, `make mypy`, `make test` (zero skips), `make coverage-gate` (≥ 80%),
  `make sync-check`.

## 7. Roadmap Implications

- **Unblocks Wave 3 (`v0.4.0`)**: this blueprint and dashboard blueprint `004` are implemented
  together as one coherent release (`004` depends on this one): dependency governance +
  renderer/assets, server + extension API, and multi-pipeline registry/switcher.
- **Consumer integration**: a consumer dashboard app factory can register any number of pipeline
  definitions; custom tabs remain owned by the pipeline they are registered on; future pipelines
  can consume another pipeline's outputs by declaring the shared handles explicitly.
- **Ordering:** engine hardening from blueprint `007` is independent and can land before or
  alongside this work; dashboard implementation must consume only approved public engine
  contracts.
