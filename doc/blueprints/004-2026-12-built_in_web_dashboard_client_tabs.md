# Architectural Blueprint: Built-In Web Dashboard & Client Custom Tabs

**Status:** IMPLEMENTED
**Implemented in:** `v0.4.0`
**Depends on:** `006-2027-01-multi_pipeline_dashboard_registry_and_switcher.md` (engine multi-pipeline dashboard contract, implemented in this repository)

**Target Repository:** `uncountableuk/eco_pipeline` (generic, stdlib-only Python ELT engine — target `v0.4.0`)

**Companion Documents:**
- `001-2026-12-eco_pipeline_state_of_the_union.md`
- `002-2026-12-composable_steps_workflows_live_frozen_engine.md` (`Step`/`Workflow`, handle injection, `.describe()`)
- `003-2026-12-first_class_configuration_and_step_cache.md` (`SiteConfig`, `ConfigField`/`ConfigStore`)

**Audience:** Cold-reader engineers and AI coding agents implementing `v0.4.0` without prior conversation context.

---

## 1. Context & Settled Decisions

`eco_pipeline.Pipeline` owns a complete, self-describing registry of
`SiteConfig` (org branding and hard rules), `Workflow`s, `Step`s (with typed
`ConfigField`s and per-machine `ConfigStore`), `Database`/`TableSet`/`Table`
assets, `MediaArchive`s, `CloudFolder`s, quarantine queues, `StepCache`, and
`RunLog` JSONL streams.

The web control plane therefore belongs inside the engine rather than being
hand-built by every consumer project.

**Multi-pipeline scope:** blueprint `006` is a separate DRAFT blueprint that this one
depends on. It defines `DashboardApp`/pipeline registration, the top-right pipeline
switcher, pipeline-scoped routes (`/p/<pipeline_id>/...`), per-pipeline custom tabs
and state/mode isolation. The route list below is the logical route-family set; every
pipeline-facing route is scoped under `/p/<pipeline_id>/...` per `006`. Where this
document says "a Pipeline" or shows unqualified paths, read that in the multi-pipeline
context of `006` (a legacy single-`Pipeline` `--app` factory is auto-wrapped as one
registered pipeline).

Seven decisions govern this subsystem:

1. **Branded Web UI Out of the Box:** launching
   `python3 -m eco_pipeline.dashboard` against a registered `DashboardApp`
   (or legacy single `Pipeline` factory, per blueprint `006`) serves a visual
   control plane branded automatically from the active pipeline's
   `site_config` (`org_name`, `pipeline_title`, `logo_path`, optional
   `primary_color`/`accent_color`, and GitHub repo links).
2. **Pragmatic Dependency Posture:** HTTP serving uses Python's standard
   `http.server.ThreadingHTTPServer` and `urllib.parse` with a fixed route
   table (about 16 endpoints — never a homegrown web framework).
   Fundamental, pure-Python, zero-C-extension libraries — specifically
   **`markdown-it-py`** for server-side GFM rendering — are permitted as
   pinned core dependencies under the governance protocol in Section 3.
3. **Out-of-the-Box Markdown + Mermaid Rendering:** `Pipeline.describe()`,
   `Workflow.describe()`, and `AssetSpec.describe_markdown()` emit GFM
   Markdown with fenced `mermaid` blocks. `markdown-it-py` renders Markdown
   and pipe tables safely to HTML (`html=False`), emitting Mermaid fences as
   `<pre class="mermaid">` elements compiled in-browser by vendored
   `mermaid.min.js` into inline SVG offline.
4. **First-Class `DEV SANDBOX` ↔ `PRODUCTION` Switcher:** a persistent
   top-bar toggle switches between `DEV SANDBOX` (`dev_mode=True`:
   `.dev_sandbox` databases, dev cloud folder tree, dev config/cache DBs) and
   `PRODUCTION` (`dev_mode=False`: production databases, GitHub Releases,
   production cloud folders, production config/cache DBs), guarded by
   confirmation prompts.
5. **Interactive Step Configuration Management:** step `ConfigField`s
   auto-render as typed HTML inputs (date pickers, checkboxes, number inputs,
   `<select>` when `choices` is set), marking `required=True` fields with `*`
   and HTML validation. Users can Save Configuration (persist to the active
   mode's SQLite `ConfigStore`), Run with One-Shot Overrides (`--set
   step.key=value`), or Reset to Defaults. Saving only writes keys whose
   submitted values differ from the step's code default; unchanged
   pre-populated dynamic defaults (e.g. a clock-derived `records_start`) are
   not persisted, so they continue to follow the calendar and "modified from
   default" badges stay accurate. Read-only `SiteConfig.rules` are displayed
   for transparency and never editable in the UI.
6. **Four Standard Engine Tabs + Client Custom Tabs:**
   - Standard: **`Workflows & Runs`**, **`Data Health`**, **`Tables & Files`**,
     **`Topology`**.
   - Extension: consumers register custom tabs per `Pipeline` via
     `pipe.register_dashboard_tab(...)` using declarative `UIBlock`s
     (`MarkdownBlock`, `ImageGallery`, `MetricGrid`, `CopyableText`,
     `DataTable`, `WorkflowActionBar`, `ActionForm`, etc.). Only the active
     pipeline's registered custom tabs appear in its navigation (blueprint `006`).
7. **Subprocess Workflow Execution Under `PipelineLock`:** clicking **Run
   Workflow** spawns an isolated child Python process
   (`sys.executable -m eco_pipeline.cli run ...`) synchronized via
   `<data_root>/.pipeline.lock`.

## 2. Options Considered

| Option | Assessment |
| --- | --- |
| Ship dashboard in a separate consumer repo | Duplicates HTTP server, auth/mode handling, Markdown/Mermaid renderer, and config forms; each consumer drifts. **Rejected.** |
| Use a full web framework (Flask/FastAPI/Django) | Adds dependency weight and conflicts with the stdlib-first engine posture; dashboard use is localhost-only and small. **Rejected.** |
| External CDN for HTMX/PicoCSS/Mermaid | Breaks offline/container operation and weakens CSP. **Rejected.** |
| **Chosen:** stdlib `ThreadingHTTPServer` + fixed route table + governed `markdown-it-py` + SHA-256-verified vendored browser assets + declarative `UIBlock` API | Small dependency surface, fully offline, branded from `SiteConfig`, and extensible by consumers without forking the server. |

## 3. Server Architecture, Branding, Mode Switcher & Runner

### 3.1 Package Structure (`src/eco_pipeline/dashboard/`)

```text
src/eco_pipeline/dashboard/
 ├── __init__.py          # Public exports: DashboardTab, DashboardContext, UIBlock classes
 ├── __main__.py          # CLI entrypoint: `python3 -m eco_pipeline.dashboard --app pkg.mod:factory`
 ├── server.py            # ThreadingHTTPServer + fixed regex route table + security headers
 ├── state.py             # Active mode (dev/prod), subprocess job handle, lock & RunLog reader
 ├── blocks.py            # Frozen UIBlock dataclasses
 ├── markdown_render.py   # `markdown-it-py` GFM table + `<pre class="mermaid">` fence renderer
 ├── html_render.py      # HTML5 + HTMX page/block/ConfigField form assembler (`html.escape` enforced)
 ├── views_engine.py      # Built-in handlers: Workflows & Runs, Data Health, Tables & Files, Topology
 └── static/              # Committed, pinned, SHA-256-verified frontend assets (zero CDNs)
      ├── VENDORED_ASSETS.json
      ├── pico.min.css
      ├── htmx.min.js
      ├── mermaid.min.js
      ├── dashboard.js    # Mermaid HTMX/<details> init hook + Copy-to-Clipboard button
      └── dashboard.css   # Theme variables (SiteConfig brand colours; Amber DEV/Forest PROD banner)
```

### 3.2 Fixed Route Table & Local Security Guards

- **CSRF / Origin Check on `POST`:** every `POST` verifies `Origin`/`Referer`
  matches the dashboard's `Host` header (`403 Forbidden` on mismatch).
- **Path Traversal Guard:** every file-serving route resolves via
  `Path.resolve()` and asserts `resolved.is_relative_to(allowed_root)` before
  opening.
- **CSP:** `default-src 'self'; style-src 'self' 'unsafe-inline'; img-src
  'self' data:` (no external requests).

Complete endpoint-family list (pipeline-facing routes are scoped under
`/p/<pipeline_id>/...` per blueprint `006`; process-health/static routes remain global):

1. `GET /` → redirects to the default client tab (if registered) or
   `/workflows`.
2. `GET /brand/logo` → streams `pipe.site_config.logo_path` bytes when
   configured and present (`404` otherwise).
3. `GET /tabs/<tab_id>` → renders a registered client `DashboardTab`.
4. `POST /tabs/<tab_id>/action/<action_id>` → validates against
   `ActionForm.fields` (`ConfigField`) and dispatches submission.
5. `GET /images/<tab_id>/<image_id>` → streams PNG/JPEG/SVG bytes registered
   on a client tab (`Cache-Control: no-cache`).
6. `GET /workflows` → standard **Workflows & Runs** tab.
7. `POST /workflows/<workflow_name>/run` → validates submitted `ConfigField`
   overrides (enforcing `required=True` fields), spawns child runner subprocess
   (`--set step.key=value`, `--no-cache`, `--strict-quarantine`), returns
   `409 Conflict` toast if `.pipeline.lock` is held.
8. `POST /config` → validates submitted `[step.]key=value` fields and persists
   only values differing from their `ConfigField.default` to the active mode's
   `ConfigStore` (`pipe.set_config(...)`; unchanged pre-filled values are not
   written), returning an HTMX confirmation toast.
9. `POST /config/reset` → resets specified keys (or all keys) to code defaults
   (`pipe.reset_config(...)`).
10. `GET /runs/live-panel` → HTMX partial (`hx-trigger="every 2s"` while
    active) streaming lock status, step progress, and `RunLog` JSONL lines.
11. `GET /health` → standard **Data Health** tab.
12. `GET /data` → standard **Tables & Files** tab.
13. `GET /files/download` → traversal-guarded file download
    (`?root=<asset_id>&path=<rel_path>`).
14. `GET /topology` → standard **Topology** tab.
15. `POST /mode` → toggles the active pipeline's mode (`dev` ↔ `prod`) via
    `Set-Cookie: eco_mode_<pipeline_id>=dev|prod; Path=/p/<pipeline_id>; HttpOnly; SameSite=Strict`
    (per blueprint `006`; never a global unscoped `eco_mode` cookie) and triggers
    `HX-Refresh: true`.
16. `GET /static/<filename>` → serves allowlisted files from
    `dashboard/static/`.

### 3.3 Top Bar: Branding, Environment Switcher & Lock Pill

1. **`SiteConfig` Branding:** `/brand/logo` (height `32px`),
   `site_config.pipeline_title` (or `f"{site_config.org_name} Data Pipeline"`),
   optional CSS custom properties from `primary_color`/`accent_color`.
2. **Environment Switcher:**
   - `DEV SANDBOX` (`dev_mode=True`): warm Amber banner — "DEV SANDBOX —
     reads/writes `.dev_sandbox` DBs, `pipeline_config.dev.sqlite` & dev cloud
     folders. Production untouched."
   - `PRODUCTION` (`dev_mode=False`): deep Forest Green/Navy banner —
     "PRODUCTION — publishes to GitHub Releases & production cloud folders."
     Every workflow run button and mutating action carries `hx-confirm`.
3. **Global Activity & Lock Pill:** inspects `<data_root>/.pipeline.lock` via
   non-blocking `flock` probe and disables run buttons while any CLI, AI
   terminal, or browser workflow holds the lock.

## 4. Markdown & Mermaid Rendering + Dependency Governance

### 4.1 Server Markdown + Browser Mermaid

- `dashboard/markdown_render.py` uses
  `MarkdownIt("commonmark", {"html": False, "typographer": False}).enable("table")`
  with a custom fence rule rendering `mermaid` blocks as
  `<div class="mermaid-diagram"><pre class="mermaid">...</pre></div>`.
- `dashboard/static/dashboard.js` initializes
  `mermaid.initialize({ startOnLoad: false, securityLevel: "strict", theme: "neutral" })`
  and runs `mermaid.run({ nodes })` on `DOMContentLoaded`, `htmx:afterSettle`,
  and `<details>` `toggle` events (fixing zero-width rendering inside hidden
  drawers).

### 4.2 Fundamental Library & Vendored Asset Governance Protocol

1. **Admission criteria:** runtime Python dependencies in `pyproject.toml`
   must be OSI-permissive, 100% pure Python (`py3-none-any` wheel, zero C/Rust
   extensions), ship `py.typed`, and have ≤ 2 pure-Python transitive
   dependencies. Vendored browser assets must make zero external CDN requests.
2. **Two-tier AST import guard (`tests/test_dependency_guard.py`):** replaces
   `test_stdlib_guard.py` in Wave 3: core ELT modules remain 100% stdlib-only;
   `ALLOWED_EXTERNAL_IMPORTS = {
   "eco_pipeline/dashboard/markdown_render.py": {"markdown_it"} }` scopes
   `markdown-it-py>=3.0,<4.0`.
3. **Checksum manifest & dependency automation:** `VENDORED_ASSETS.json` pins
   exact versions + SHA-256 hashes for `pico.min.css`, `htmx.min.js`, and
   `mermaid.min.js` (verified by `test_vendored_assets_integrity` and refreshed
   via `scripts/vendor_dashboard_assets.sh`), alongside regular dependency
   update PRs.

## 5. Built-In Standard Engine Tabs

1. **`Workflows & Runs`:**
   - lists every registered `Workflow` with prerequisite status (`Ready` vs.
     `Missing Prerequisite`);
   - auto-generated inputs from `workflow.config_schema()` pre-populated with
     effective `ConfigStore` values (`*` badge + HTML `required` on
     `ConfigField.required=True`, plus a badge when a saved value differs from
     code default);
   - buttons for **Run Now** (one-shot `--set`), **Save Defaults**
     (`POST /config`), **Reset Defaults** (`POST /config/reset`);
   - checkboxes for **Regenerate all (`--no-cache`)** and **Strict quarantine
     (`--strict-quarantine`)**;
   - collapsible `workflow.describe()` Markdown + Mermaid drawer;
   - streamed active/historical `RunLog` JSONL timelines.
2. **`Data Health`:** per-`Database` consumability and `batches` receipts (plus
   **Reset Sandbox from Production (`resync`)** in `DEV SANDBOX`),
   `raw_quarantine` dead-letter inspection table, and `media_index` shard
   status counts.
3. **`Tables & Files`:** read-only `?mode=ro` SQLite table/view browser (with
   `table.describe_markdown()` schema drawer and substring search) plus
   traversal-guarded downloads for output `LocalFile`/`LocalDir` deliverables.
4. **`Topology`:** live architecture documentation rendered from
   `pipe.describe(dev_mode=active_mode)` — read-only `SiteConfig` Identity &
   Business Rules card (`org_name`, `pipe.get_client_repo_name()`,
   `pipe.get_eco_pipeline_repo_name()`, `site.rules`), asset inventory tables,
   and interactive master/workflow Mermaid SVGs.

## 6. Client Custom Tab API & Declarative `UIBlock` Kit

### 6.1 Registration & Context Contract

```python
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

RenderFn = Callable[["DashboardContext"], Sequence[UIBlock]]
ImageProvider = Callable[["DashboardContext"], bytes]
ActionHandler = Callable[["DashboardContext", Mapping[str, Any]], "ActionOutcome"]


@dataclass(frozen=True)
class ActionOutcome:
    """Optional response payload for a custom ActionForm submission."""

    blocks: tuple[UIBlock, ...] = ()
    message: str = ""
    refresh: bool = False


@dataclass(frozen=True)
class DashboardTab:
    """Declarative client tab registered via `pipe.register_dashboard_tab(...)`."""

    tab_id: str                                  # stable URL slug, e.g. "example-overview"
    title: str
    render_fn: RenderFn
    image_providers: Mapping[str, ImageProvider] = field(default_factory=dict)
    action_handlers: Mapping[str, ActionHandler] = field(default_factory=dict)
    default: bool = False                        # at most one default tab


class DashboardContext:
    """Read-only active-mode view passed to tab renderers/providers/handlers."""

    @property
    def pipeline(self) -> Pipeline: ...

    @property
    def dev_mode(self) -> bool: ...

    @property
    def site_config(self) -> SiteConfig: ...

    def database_path(self, db_name: str) -> Path:
        """Active-mode path for a registered Database (prod or .dev_sandbox)."""
        ...

    def open_database_ro(self, db_name: str) -> sqlite3.Connection:
        """Read-only (`?mode=ro`) connection to a registered Database."""
        ...

    def list_downloads(self, asset_id: str) -> list[DownloadItem]:
        """Traversal-safe download entries for a registered LocalFile/LocalDir asset."""
        ...
```

Wiring:
- `GET /tabs/<tab_id>` calls `tab.render_fn(ctx)` and renders the returned
  `UIBlock`s (`ImageCard.image_id` values must exist in
  `tab.image_providers`).
- `GET /images/<tab_id>/<image_id>` calls
  `tab.image_providers[image_id](ctx)` and streams the PNG/JPEG/SVG bytes
  (`404` when unknown).
- `POST /tabs/<tab_id>/action/<action_id>` validates submitted fields against
  the matching `ActionForm.fields` (`ConfigField`), calls
  `tab.action_handlers[action_id](ctx, values)`, and renders the returned
  `ActionOutcome` (blocks/message/refresh).
- `default=True` selects the landing tab (only one tab may be default).

```python
def register_example_tab(pipe: Pipeline) -> None:
    pipe.register_dashboard_tab(
        DashboardTab(
            tab_id="example-overview",
            title="Example Overview",
            render_fn=lambda ctx: (
                WorkflowActionBar(shortcuts=[
                    WorkflowShortcut(workflow="refresh-reference-data",
                                     label="Refresh Reference Data"),
                ]),
                MetricGrid(metrics=[
                    Metric(label="Mode", value="DEV" if ctx.dev_mode else "PRODUCTION"),
                ]),
                ImageGallery(cards=[
                    ImageCard(image_id="season-chart", title="Season Chart",
                              caption="Generated from the local mart"),
                ]),
            ),
            image_providers={"season-chart": render_season_chart_png},
            action_handlers={"acknowledge": acknowledge_followup},
        )
    )
```

### 6.2 Complete `UIBlock` Catalogue (`eco_pipeline.dashboard.blocks`)

| `UIBlock` Class | Purpose | Key Fields |
| --- | --- | --- |
| **`WorkflowActionBar`** | Row of one-click preset buttons triggering registered workflows (optional `overrides`). | `shortcuts: Sequence[WorkflowShortcut(workflow, label, overrides={}, style="primary"\|"secondary")]` |
| **`MetricGrid`** | Responsive grid of headline KPI stat cards. | `metrics: Sequence[Metric(label, value, subtitle="", tone="neutral"\|"ok"\|"warn"\|"error")]` |
| **`ImageGallery` & `ImageCard`** | Embeds PNG/JPEG/SVG charts and graphics with click-to-zoom and download link. | `cards: Sequence[ImageCard(image_id, title, caption="", alt="", full_width=False)]` |
| **`MarkdownBlock`** | Renders GFM Markdown, pipe tables, and fenced Mermaid diagrams inside any custom tab. | `markdown: str` |
| **`DataTable`** | Styled scrollable table built from dicts or SQLite rows. | `columns: Sequence[str]`, `rows: Sequence[Sequence[Any]]`, `empty_message: str = "No records."` |
| **`CopyableText`** | Monospace preformatted box with 1-click "Copy to Clipboard". | `label: str`, `text: str` |
| **`FileDownloadList`** | Featured download cards for specific `.xlsx`/`.csv` output assets. | `files: Sequence[DownloadItem(asset_id, rel_path, label="", description="")]` |
| **`ExternalLinkBar`** | Pill links opening external resources in a new tab. | `links: Sequence[tuple[str, str]]` |
| **`Callout`** | Status/alert banner (`info`, `ok`, `warn`, `error`). | `kind: str`, `title: str`, `body: str = ""` |
| **`ActionForm`** | Declarative custom form built from `ConfigField`s (`*` on `required=True`). | `action_id: str`, `title: str`, `fields: Sequence[ConfigField]`, `submit_label: str`, `require_lock: bool = True` |
| **`Section`** | Collapsible or titled grouping container holding child blocks. | `title: str`, `blocks: Sequence[UIBlock]`, `collapsible: bool = False`, `open_by_default: bool = True` |
| **`RawHTML`** | Explicit escape hatch for trusted custom SVG/HTML widgets. | `html: str` |

## 7. Container & Developer Integration

- **CLI launch (multi-pipeline app per blueprint `006`):**
  ```bash
  python3 -m eco_pipeline.dashboard \
    --app my_project.dashboard:build_app \
    --data-root /path/to/data \
    --host 0.0.0.0 \
    --port 8050 \
    --default-mode dev
  ```
  A legacy factory returning a single `Pipeline` remains accepted and is auto-wrapped
  as a one-pipeline registry (blueprint `006`).
- **Process control:** consumers may wrap the CLI with a small idempotent
  start/stop/restart/status/log script and expose port `8050` in their
  development container; the engine itself requires no container boot hooks.
- **Security posture:** the server is intended for localhost or authenticated
  port-forwarding (e.g. dev container/IDE proxy); it is not a public
  multi-tenant web service.

## 8. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `pyproject.toml`, `requirements.txt`, dependency update config | **Modify / New** | Add `markdown-it-py>=3.0,<4.0` to `dependencies`; include `dashboard/static/*` in `[tool.setuptools.package-data]`; configure regular dependency updates. |
| `tests/test_stdlib_guard.py` → `tests/test_dependency_guard.py` | **Modify** | Two-tier AST guard (`markdown_it` allowlisted solely in `dashboard/markdown_render.py`) + `test_vendored_assets_integrity`. |
| `scripts/vendor_dashboard_assets.sh` | **New** | Maintainer CLI (`--check` / `--upgrade`) verifying SHA-256 hashes of `pico.min.css`, `htmx.min.js`, `mermaid.min.js`. |
| `src/eco_pipeline/dashboard/*`, `pipeline.py`, `codes.py` | **New / Modify** | Stdlib HTTP server, `SiteConfig` branding, `ConfigStore` form handlers, Markdown/Mermaid renderer, `eco_mode` switcher, subprocess runner, `UIBlock`s, 4 engine tabs, `register_dashboard_tab`, `DASHBOARD_ACTION_EXECUTED (INFO)`. |
| `src/eco_pipeline/codes.py`, `doc/elt/*.md`, `tests/test_log_registry.py` | **Modify** | Register dashboard log codes; document dashboard contracts; keep recursive AST scan complete. |

### Testing & gates

- Unit tests for: route handling & 404s, CSRF/Origin rejection, path traversal
  rejection, CSP headers, Markdown/Mermaid fence output, mode cookie switching,
  config save/reset POST handlers, subprocess locking/`409`, UIBlock HTML
  escaping, vendored asset checksums, dependency guard allowlist.
- Gates: `make lint`, `make mypy`, `make test` (zero skips),
  `make coverage-gate` (≥ 80%), `make sync-check`.
- No live E2E required (dashboard serves local data; in-process HTTP tests and
  CLI subprocess tests cover behaviour).

## 9. Consequences & Roadmap Implications

- **Easier:** every engine consumer gets a branded, offline-capable control
  plane with typed config forms and live logs; client-specific views are
  declarative `DashboardTab`s with no server boilerplate.
- **Harder / migration notes:** the two-tier dependency guard becomes the
  standard test; `doc/elt` and generic skills must explain pinned dashboard
  assets and `markdown-it-py` governance.
- **Unblocks:** token governance and asset vendoring (W3-1), dashboard server
  and client API (W3-2, tag `v0.4.0`) together with its dependency blueprint
  `006` (multi-pipeline registry/switcher), and consumer-side custom tab
  registrations in a parallel consumer release (blueprint `005` remains
  independent).
