# Built-in web dashboard & multi-pipeline registry (engine)

Part of the [ELT set](README.md). One stdlib `ThreadingHTTPServer` process on
one port serves one or more registered `Pipeline`s through an explicit
`DashboardApp` registry, with pipeline-scoped routes, state isolation, a
top-right pipeline switcher and a per-pipeline DEV/PROD mode cookie.

## Launching

```bash
python3 -m eco_pipeline.dashboard \
  --app example_project.dashboard:build_app \
  --data-root /path/to/data \
  --host 127.0.0.1 \
  --port 8050 \
  --default-mode dev
```

`build_app` returns a `DashboardApp`; each pipeline definition owns its
registration (`pipeline_id`, `title`, `factory`, `default`, `order`):

```python
from eco_pipeline import DashboardApp, Pipeline, PipelineRegistration


def build_app(data_root, *, dev_mode=False):
    app = DashboardApp(data_root, dev_mode=dev_mode)
    app.register(
        PipelineRegistration(
            pipeline_id="survey",
            title="Field Survey",
            factory=build_survey_pipeline,   # takes data_root / dev_mode
            default=True,
        )
    )
    app.register(
        PipelineRegistration(
            pipeline_id="reports",
            title="Reports",
            factory=build_reports_pipeline,
            order=10,
        )
    )
    return app
```

The pipeline factory should pass the same identity to the pipeline itself:
`Pipeline(data_root, dev_mode=dev_mode, pipeline_id="survey")`. Construction
validates `built.pipeline_id == registration.pipeline_id` (an explicit
registration with `pipeline_id=None` has the registered id propagated). A
legacy `--app` factory returning a single `Pipeline` is still accepted and
auto-wrapped as id `default` with title from `SiteConfig.pipeline_title`;
its state paths stay in the legacy layout.

`pipeline_id` is a stable URL slug matching `^[a-z0-9][a-z0-9_-]*$`.
Duplicate ids, invalid slugs, multiple defaults and identity mismatches fail
fast; pipeline factories are cached per `(pipeline_id, dev_mode)` and one
failing factory surfaces as an error for that pipeline only.

## Pipeline-scoped routes

| Method | Route | Purpose |
| --- | --- | --- |
| GET | `/` | redirect to default pipeline's default tab or `/p/<id>/workflows` |
| GET | `/p/<id>` | redirect to that pipeline's default tab/`workflows` |
| GET | `/p/<id>/brand/logo` | active pipeline's configured logo bytes |
| GET | `/p/<id>/tabs/<tab_id>` | custom `DashboardTab` |
| POST | `/p/<id>/tabs/<tab_id>/action/<action_id>` | custom `ActionForm` outcome |
| GET | `/p/<id>/images/<tab_id>/<image_id>` | custom chart/image bytes |
| GET | `/p/<id>/workflows` | standard **Workflows & Runs** tab |
| POST | `/p/<id>/workflows/<workflow>/run` | validate overrides, spawn child runner |
| POST | `/p/<id>/config` | persist config rows differing from code defaults |
| POST | `/p/<id>/config/reset` | reset specified keys or all keys |
| GET | `/p/<id>/runs/live-panel` | HTMX lock/progress/RunLog partial |
| GET | `/p/<id>/health` | standard **Data Health** tab |
| GET | `/p/<id>/data` | standard **Tables & Files** tab |
| GET | `/p/<id>/files/download` | traversal-guarded asset download |
| GET | `/p/<id>/topology` | `describe()` Markdown + Mermaid topology |
| POST | `/p/<id>/mode` | toggle that pipeline's DEV/PROD cookie |
| GET | `/static/<filename>` | allowlisted vendored/static files |
| GET | `/healthz` | process liveness JSON |

Unknown pipeline ids, tabs, images, actions and workflows return `404`.
Every `POST` verifies `Origin` (or `Referer`) matches the `Host` header
(`403` otherwise). Responses carry CSP (`default-src 'self'; style-src 'self'
'unsafe-inline'; img-src 'self' data:`), `X-Content-Type-Options: nosniff`,
`Referrer-Policy: same-origin` and `Cache-Control: no-store`. Download and
static paths resolve through `Path.resolve()` and `is_relative_to` guards.
HTML is escaped centrally; Markdown uses `html=False`.

## Multi-pipeline state isolation

When `Pipeline(..., pipeline_id="<id>")` is supplied, engine-owned mutable
control state is namespaced under the data root:

- `pipelines/<id>/config/pipeline_config[.dev].sqlite`
- `pipelines/<id>/cache/step_cache[.dev].sqlite`
- `pipelines/<id>/logs[-dev]/`

When `pipeline_id` is `None`, the existing legacy paths (`config/`, `cache/`,
`logs[-dev]/`) are unchanged. Physical SQLite databases and their dev
sandboxes stay at `<data_root>/db/<db_id>.sqlite` and
`<data_root>/db/.dev_sandbox/<db_id>.dev.sqlite` — intentionally shared so a
downstream pipeline in DEV SANDBOX mode can consume an upstream pipeline's
output. `PipelineLock` stays shared at `<data_root>/.pipeline.lock`; its
metadata records the owning `pipeline_id` and workflow.

The mode cookie is per pipeline:
`Set-Cookie: eco_mode_<pipeline_id>=dev|prod; Path=/p/<pipeline_id>; HttpOnly; SameSite=Strict`.
Toggling one pipeline never flips another. The shared lock pill disables run
buttons for every pipeline on that data root and returns `409 Conflict` on
run/action contention.

## Workflow subprocess runs

Run buttons spawn an isolated child process
(`sys.executable -m eco_pipeline.cli ... --pipeline <id> run <workflow>
--set KEY=VALUE --no-cache --strict-quarantine`) in list form without a
shell. The child uses the same registration factory and pipeline-scoped state
paths, contends on the shared lock, and writes its own RunLog. CLI
`--pipeline` is required when `--app` returns a multi-pipeline `DashboardApp`
and optional for a single-pipeline app or a legacy `Pipeline` factory.

## Client custom tabs & UIBlock kit

Register custom tabs per pipeline; only the active pipeline's standard tabs
plus its own custom tabs appear in navigation. Registering the same tab on
two pipelines is allowed; the engine never broadcasts tabs implicitly.

```python
from eco_pipeline import (
    ActionForm, ActionOutcome, Callout, DashboardContext, DashboardTab,
    DataTable, ImageCard, ImageGallery, MarkdownBlock, Metric, MetricGrid,
)


def render_overview(ctx: DashboardContext):
    return (
        MetricGrid([Metric("Mode", "DEV" if ctx.dev_mode else "PROD")]),
        ImageGallery([ImageCard("chart", "Season chart")]),
        MarkdownBlock("## Notes\n\n```mermaid\nflowchart LR\nA-->B\n```"),
        ActionForm("acknowledge", "Acknowledge", [/* ConfigFields */]),
    )


pipe.register_dashboard_tab(
    DashboardTab(
        tab_id="overview",
        title="Overview",
        render_fn=render_overview,
        image_providers={"chart": lambda ctx: png_bytes},
        action_handlers={"acknowledge": lambda ctx, values: ActionOutcome(message="OK")},
        default=True,   # at most one default tab per pipeline
    )
)
```

`DashboardContext` exposes `pipeline`, `dev_mode`, `site_config`,
`database_path(name)`, `open_database_ro(name)`, `list_downloads(asset_id)`,
and read-only URL query helpers `query_param(name, default=None)`, `query`
(`{name: (values...)}`) and `query_string` (raw request query string).
`ActionForm.require_lock` is enforced server-side and returns `409` when the
shared lock is held. Executed actions emit `DASHBOARD_ACTION_EXECUTED (INFO)`.

UIBlock catalogue: `WorkflowActionBar`/`WorkflowShortcut`, `MetricGrid`/
`Metric`, `ImageGallery`/`ImageCard`, `MarkdownBlock`, `DataTable`,
`CopyableText`, `FileDownloadList`/`DownloadItem`, `ExternalLinkBar`,
`Callout`, `ActionForm`, `FilterBar`, `Section`, `RawHTML`. `DataTable` accepts
sequence or mapping rows (mappings are projected onto the declared columns);
`ImageCard` exposes a download link beside click-to-zoom and forwards the tab's
active query string to its image URL. `FilterBar` renders a `ConfigField`-driven
`GET` filter form directly to the custom tab route — read-only filtering needs
no POST/`PipelineLock`. `MarkdownBlock` renders GFM tables and turns fenced
`mermaid` blocks into browser-rendered diagrams (`html=False`, mermaid security
level `strict`).

## UI & accessibility notes

The dashboard ships a compact light theme driven by
`SiteConfig.primary_color`/`accent_color` (defaults: forest green), a sticky
branded topbar with pipeline switcher, mode badge/confirmation and lock pill,
an environment banner, a keyboard skip link, responsive card layouts and
reduced-motion support. All styling and client behaviour stay in the pinned
offline static assets (`dashboard.css`, `dashboard.js`); no CDN or new
dependency is required.

Each workflow exposes one form carrying its typed config fields (unique DOM
ids prefixed per workflow), with **Run Now** and **Save Defaults**
(`formaction` to `/config`) plus a separate **Reset Defaults** form. Blank
optional `int`/`float`/`date` form values coerce to `None` (so cleared optional
fields mean "unset"/"all" instead of `HTTP 400`); required fields still fail
validation. `/config` ignores run-only flags (`no_cache`, `strict_quarantine`),
persists only values differing from code defaults, and the production
confirmations are applied to run/save/reset/action mutations.

Tables & Files auto-lists downloads from step **outputs** only (explicit
`list_downloads(asset_id)` still supports inputs), deduplicates nested
`LocalDir`s and hides `.keep_manifest.json`/`.*.tmp` files (capped per asset).
The SQLite browser shows total row counts, `?offset=` pagination, and schema
drawers with registered view SQL/`PRAGMA table_info` columns for views and
system tables. `GoogleSheetTab` outputs are surfaced automatically: dev preview
CSVs are downloadable through the traversal-guarded download route and
production shows the external Google Sheet link. Every generated heading, value
and error message remains HTML-escaped.

Live activity formats structured RunLog `data` (`step`, `metrics`,
`duration_s`, `exc`), child runner stderr appends to
`<logs_dir>/runner-stderr.log` (pre-RunLog failures stay visible), child
processes are reaped asynchronously, and idle panels poll every 15s while busy
runs poll every 2s. Read-only PRODUCTION views resolve on dirty development
trees; clean-tree checks run only on write/publish paths, and dashboard probes
(`is_consumable`, prerequisites) read local files with `sync=False` without
creating files or calling GitHub.

Workflow detail sections (cloud roots, prerequisites, configuration, topology,
steps, asset details) render as individual disclosures, collapsed by default.
The Topology tab keeps Site rules once inside the architecture document, links
spreadsheet IDs via registered `ExternalLinkResolver`s and cloud folders via
`CloudProvider.external_url` (honouring dev/prod remote ids), and lists
database tables in an inventory table linked to the Tables & Files browser.
Configuration tables show field name (`*` required, type underneath),
description, code default and owning steps; step tables place the description
next to the step name.

## Dependency & vendored-asset governance

`markdown-it-py>=3.0,<4.0` is the only governed third-party runtime
dependency and is allowlisted solely in `dashboard/markdown_render.py` by the
two-tier AST guard in `tests/test_dependency_guard.py`; all other engine
modules remain stdlib-only. Browser assets (`pico.min.css`, `htmx.min.js`,
`mermaid.min.js`) are committed, offline, and pinned by SHA-256 in
`dashboard/static/VENDORED_ASSETS.json`; refresh/verify them with
`scripts/vendor_dashboard_assets.sh --upgrade` / `--check` (checked by tests).

The dashboard is intended for localhost or authenticated port-forwarded
development containers — not a public multi-tenant web service.

See also: `pipeline.md` · `composition.md` · `logging.md` · `interfaces.md`.
