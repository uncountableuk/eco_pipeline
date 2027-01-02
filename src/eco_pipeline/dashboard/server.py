"""Stdlib ThreadingHTTPServer dashboard with fixed routes and security guards."""

from __future__ import annotations

import json
import mimetypes
import re
from collections.abc import Callable, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

from eco_pipeline.config import ConfigError, resolve_config_value
from eco_pipeline.dashboard.blocks import ActionForm, ActionOutcome, Section, UIBlock
from eco_pipeline.dashboard.context import (
    DashboardContext,
    iter_pipeline_assets,
    sheet_preview_path,
)
from eco_pipeline.dashboard.html_render import (
    collect_image_ids,
    esc,
    render_blocks,
    render_error_page,
    render_page,
)
from eco_pipeline.dashboard.registry import DashboardApp, PipelineRegistration
from eco_pipeline.dashboard.state import (
    build_run_command,
    lock_summary,
    mode_cookie_header,
    probe_pipeline_lock,
    request_dev_mode,
    spawn_run_process,
)
from eco_pipeline.dashboard.views_engine import (
    render_data,
    render_health,
    render_live_panel,
    render_topology,
    render_workflows,
)
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.gsheets import GoogleSheetTab
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.rawstore import SystemClock

STATIC_DIR = Path(__file__).resolve().parent / "static"
STATIC_FILES = frozenset(
    {
        "pico.min.css",
        "htmx.min.js",
        "mermaid.min.js",
        "dashboard.js",
        "dashboard.css",
    }
)
MAX_BODY_BYTES = 1_000_000
_TRUTHY = frozenset({"1", "true", "yes", "on"})
_RUN_ONLY_KEYS = frozenset({"no_cache", "strict_quarantine"})
_PID = r"([a-z0-9][a-z0-9_-]*)"
_SLUG = r"([a-z0-9][a-z0-9_-]*)"
_PATH_PART = r"([A-Za-z0-9_.-]+)"

_GET_ROUTES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^/$"), "_get_root"),
    (re.compile(r"^/healthz$"), "_get_healthz"),
    (re.compile(r"^/static/" + _PATH_PART + r"$"), "_get_static"),
    (re.compile(rf"^/p/{_PID}/?$"), "_get_pipeline_root"),
    (re.compile(rf"^/p/{_PID}/brand/logo$"), "_get_brand_logo"),
    (re.compile(rf"^/p/{_PID}/tabs/{_SLUG}$"), "_get_tab"),
    (re.compile(rf"^/p/{_PID}/images/{_SLUG}/{_PATH_PART}$"), "_get_image"),
    (re.compile(rf"^/p/{_PID}/workflows$"), "_get_workflows"),
    (re.compile(rf"^/p/{_PID}/runs/live-panel$"), "_get_live_panel"),
    (re.compile(rf"^/p/{_PID}/health$"), "_get_health"),
    (re.compile(rf"^/p/{_PID}/data$"), "_get_data"),
    (re.compile(rf"^/p/{_PID}/files/download$"), "_get_download"),
    (re.compile(rf"^/p/{_PID}/topology$"), "_get_topology"),
)
_POST_ROUTES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(rf"^/p/{_PID}/tabs/{_SLUG}/action/{_SLUG}$"), "_post_action"),
    (re.compile(rf"^/p/{_PID}/workflows/{_SLUG}/run$"), "_post_workflow_run"),
    (re.compile(rf"^/p/{_PID}/config$"), "_post_config"),
    (re.compile(rf"^/p/{_PID}/config/reset$"), "_post_config_reset"),
    (re.compile(rf"^/p/{_PID}/mode$"), "_post_mode"),
    (re.compile(rf"^/p/{_PID}/health/resync$"), "_post_health_resync"),
)


class DashboardHTTPServer(ThreadingHTTPServer):
    """One-process, one-port dashboard server for a registered DashboardApp."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        app: DashboardApp,
        *,
        app_spec: str | None = None,
        spawner: Callable[[list[str]], Any] | None = None,
        lock_probe: Callable[[str | Path], dict[str, Any] | None] | None = None,
    ) -> None:
        self.dashboard_app = app
        self.app_spec = app_spec
        self.data_root = Path(app.data_root) if app.data_root is not None else Path(".")
        self.spawner = spawner or spawn_run_process
        self.lock_probe = lock_probe or probe_pipeline_lock
        super().__init__(server_address, DashboardRequestHandler)


class DashboardRequestHandler(BaseHTTPRequestHandler):
    """Fixed-route HTTP handler with Origin/CSRF, CSP and traversal guards."""

    server: DashboardHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        del format, args
        return

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    # -- request dispatch -------------------------------------------------

    def _handle(self, method: str) -> None:
        parsed = urlsplit(self.path)
        path = parsed.path
        query = parse_qs(parsed.query, keep_blank_values=True)
        if method == "POST" and not self._post_origin_ok():
            self._send_error(403, "Origin/Referer check failed")
            return
        routes = _GET_ROUTES if method == "GET" else _POST_ROUTES
        for pattern, handler_name in routes:
            match = pattern.match(path)
            if match is None:
                continue
            handler = cast(Callable[..., None], getattr(self, handler_name))
            try:
                handler(match.groups(), query, path)
            except Exception:
                self._send_error(500, "Internal server error")
            return
        self._send_error(404, "Not found")

    def _post_origin_ok(self) -> bool:
        host = self.headers.get("Host")
        source = self.headers.get("Origin") or self.headers.get("Referer")
        if not host or not source:
            return False
        try:
            netloc = urlsplit(source).netloc
        except ValueError:
            return False
        return bool(netloc) and netloc.lower() == host.lower()

    def _read_form(self) -> dict[str, list[str]] | None:
        raw_length = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_length)
        except ValueError:
            self._send_error(400, "Invalid Content-Length")
            return None
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_error(400, "Request body too large")
            return None
        data = self.rfile.read(length) if length else b""
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            self._send_error(400, "Request body must be UTF-8")
            return None
        return parse_qs(text, keep_blank_values=True)

    # -- response helpers -------------------------------------------------

    def _send(
        self,
        status: int,
        body: str | bytes,
        *,
        content_type: str = "text/html; charset=utf-8",
        extra_headers: Sequence[tuple[str, str]] = (),
    ) -> None:
        payload = body.encode("utf-8") if isinstance(body, str) else bytes(body)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:",
        )
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "same-origin")
        names = {name.lower() for name, _value in extra_headers}
        if "cache-control" not in names:
            self.send_header("Cache-Control", "no-store")
        for name, value in extra_headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(payload)

    def _send_error(self, status: int, message: str) -> None:
        self._send(status, render_error_page(status, message))

    def _redirect(
        self,
        location: str,
        *,
        status: int = 302,
        extra_headers: Sequence[tuple[str, str]] = (),
    ) -> None:
        headers = [("Location", location), *extra_headers]
        self._send(status, "", extra_headers=headers)

    def _hx_request(self) -> bool:
        return self.headers.get("HX-Request", "").lower() == "true"

    def _lock_meta(self) -> dict[str, Any] | None:
        return cast(dict[str, Any] | None, self.server.lock_probe(self.server.data_root))

    # -- pipeline resolution / page chrome --------------------------------

    def _resolve_context(
        self,
        pipeline_id: str,
    ) -> tuple[PipelineRegistration, Pipeline, bool, DashboardContext] | None:
        app = self.server.dashboard_app
        try:
            registration = app.get(pipeline_id)
        except KeyError:
            self._send_error(404, f"Unknown pipeline {pipeline_id!r}")
            return None
        dev_mode = request_dev_mode(
            self.headers.get("Cookie"),
            pipeline_id,
            app.default_dev_mode,
        )
        try:
            pipeline = app.resolve_pipeline(
                pipeline_id, dev_mode=dev_mode, data_root=self.server.data_root
            )
        except Exception as exc:
            self._send_error(500, str(exc))
            return None
        parsed = urlsplit(self.path)
        query = parse_qs(parsed.query, keep_blank_values=True)
        ctx = DashboardContext(
            pipeline,
            dev_mode=dev_mode,
            query=query,
            query_string=parsed.query,
        )
        return registration, pipeline, dev_mode, ctx

    def _default_tab_href(self, pipeline_id: str, pipeline: Pipeline) -> str:
        for tab_id, tab in pipeline.dashboard_tabs.items():
            if getattr(tab, "default", False):
                return f"/p/{pipeline_id}/tabs/{tab_id}"
        return f"/p/{pipeline_id}/workflows"

    def _nav_items(
        self,
        pipeline_id: str,
        pipeline: Pipeline,
        active_nav: str,
    ) -> list[tuple[str, str, bool]]:
        items: list[tuple[str, str, bool]] = [
            ("Workflows & Runs", f"/p/{pipeline_id}/workflows", active_nav == "workflows"),
            ("Data Health", f"/p/{pipeline_id}/health", active_nav == "health"),
            ("Tables & Files", f"/p/{pipeline_id}/data", active_nav == "data"),
            ("Topology", f"/p/{pipeline_id}/topology", active_nav == "topology"),
        ]
        for tab_id, tab in pipeline.dashboard_tabs.items():
            items.append(
                (
                    tab.title,
                    f"/p/{pipeline_id}/tabs/{tab_id}",
                    active_nav == f"tab:{tab_id}",
                )
            )
        return items

    def _switcher_href(self, target_id: str, suffix: str, query_string: str) -> str:
        if suffix in ("/workflows", "/health", "/data", "/topology"):
            tail = f"?{query_string}" if query_string else ""
            return f"/p/{target_id}{suffix}{tail}"
        tab_match = re.match(r"^/tabs/([a-z0-9][a-z0-9_-]*)$", suffix)
        if tab_match is not None:
            tab_id = tab_match.group(1)
            try:
                target = self.server.dashboard_app.resolve_pipeline(
                    target_id,
                    dev_mode=self.server.dashboard_app.default_dev_mode,
                    data_root=self.server.data_root,
                )
            except Exception:
                return f"/p/{target_id}"
            if tab_id in target.dashboard_tabs:
                tail = f"?{query_string}" if query_string else ""
                return f"/p/{target_id}/tabs/{tab_id}{tail}"
        return f"/p/{target_id}"

    def _switcher_items(
        self,
        active_id: str,
        suffix: str,
        query_string: str,
    ) -> list[tuple[str, str, bool]]:
        registrations = self.server.dashboard_app.pipelines
        title_counts: dict[str, int] = {}
        for registration in registrations:
            title_counts[registration.title] = title_counts.get(registration.title, 0) + 1
        items: list[tuple[str, str, bool]] = []
        for registration in registrations:
            label = registration.title
            if title_counts[registration.title] > 1:
                label = f"{registration.title} ({registration.pipeline_id})"
            items.append(
                (
                    label,
                    self._switcher_href(registration.pipeline_id, suffix, query_string),
                    registration.pipeline_id == active_id,
                )
            )
        return items

    def _render_page_for(
        self,
        *,
        registration: PipelineRegistration,
        pipeline: Pipeline,
        dev_mode: bool,
        ctx: DashboardContext,
        title: str,
        active_nav: str,
        content: str,
        path: str,
        query_string: str,
        lock_meta: Mapping[str, Any] | None,
    ) -> str:
        pipeline_id = registration.pipeline_id
        suffix = path[len(f"/p/{pipeline_id}") :]
        return render_page(
            title=title,
            pipeline_id=pipeline_id,
            pipeline=pipeline,
            dev_mode=dev_mode,
            site_config=ctx.site_config,
            nav_items=self._nav_items(pipeline_id, pipeline, active_nav),
            switcher_items=self._switcher_items(pipeline_id, suffix, query_string),
            content=content,
            lock_meta=lock_meta,
        )

    def _workflows_page(
        self,
        *,
        registration: PipelineRegistration,
        pipeline: Pipeline,
        dev_mode: bool,
        ctx: DashboardContext,
        path: str,
        query_string: str,
        message: str = "",
        tone: str = "ok",
        lock_meta: Mapping[str, Any] | None = None,
    ) -> str:
        pipeline_id = registration.pipeline_id
        content = render_workflows(ctx, pipeline_id=pipeline_id, lock_meta=lock_meta)
        if message:
            content = f'<div class="eco-callout {esc(tone)}">{esc(message)}</div>' + content
        return self._render_page_for(
            registration=registration,
            pipeline=pipeline,
            dev_mode=dev_mode,
            ctx=ctx,
            title="Workflows & Runs",
            active_nav="workflows",
            content=content,
            path=path,
            query_string=query_string,
            lock_meta=lock_meta,
        )

    # -- GET routes -------------------------------------------------------

    def _get_root(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del groups, query, path
        app = self.server.dashboard_app
        try:
            registration = app.default_pipeline
        except ValueError as exc:
            self._send_error(500, str(exc))
            return
        try:
            pipeline = app.resolve_pipeline(
                registration.pipeline_id,
                dev_mode=app.default_dev_mode,
                data_root=self.server.data_root,
            )
        except Exception as exc:
            self._send_error(500, str(exc))
            return
        self._redirect(self._default_tab_href(registration.pipeline_id, pipeline))

    def _get_healthz(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del groups, query, path
        self._send(200, json.dumps({"status": "ok"}), content_type="application/json")

    def _get_static(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        filename = groups[0]
        if filename not in STATIC_FILES:
            self._send_error(404, "Unknown static asset")
            return
        root = STATIC_DIR.resolve()
        candidate = (root / filename).resolve()
        if not candidate.is_relative_to(root) or not candidate.is_file():
            self._send_error(404, "Unknown static asset")
            return
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        if filename.endswith(".js"):
            content_type = "text/javascript; charset=utf-8"
        elif filename.endswith(".css"):
            content_type = "text/css; charset=utf-8"
        self._send(200, candidate.read_bytes(), content_type=content_type)

    def _get_pipeline_root(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, pipeline, _dev, _ctx = resolved
        self._redirect(self._default_tab_href(pipeline_id, pipeline))

    def _get_brand_logo(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, _pipeline, _dev, ctx = resolved
        logo = ctx.site_config.logo_path
        if logo is None or not Path(logo).is_file():
            self._send_error(404, "No brand logo configured")
            return
        content_type = mimetypes.guess_type(str(logo))[0] or "application/octet-stream"
        self._send(
            200,
            Path(logo).read_bytes(),
            content_type=content_type,
            extra_headers=[("Cache-Control", "no-cache")],
        )

    def _get_tab(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        pipeline_id, tab_id = groups
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        tab = pipeline.dashboard_tabs.get(tab_id)
        if tab is None:
            self._send_error(404, "Unknown tab")
            return
        blocks = tuple(cast(Sequence[UIBlock], tab.render_fn(ctx)))
        unknown_images = sorted(
            image_id
            for image_id in collect_image_ids(blocks)
            if image_id not in tab.image_providers
        )
        if unknown_images:
            self._send_error(
                500,
                f"tab {tab_id!r} references unknown image provider(s): {unknown_images}",
            )
            return
        lock_meta = self._lock_meta()
        content = render_blocks(
            blocks,
            ctx,
            pipeline_id=pipeline_id,
            tab_id=tab_id,
            lock_meta=lock_meta,
            dev_mode=dev_mode,
        )
        query_string = urlsplit(self.path).query
        self._send(
            200,
            self._render_page_for(
                registration=registration,
                pipeline=pipeline,
                dev_mode=dev_mode,
                ctx=ctx,
                title=tab.title,
                active_nav=f"tab:{tab_id}",
                content=content,
                path=path,
                query_string=query_string,
                lock_meta=lock_meta,
            ),
        )

    def _get_image(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id, tab_id, image_id = groups
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, pipeline, _dev, ctx = resolved
        tab = pipeline.dashboard_tabs.get(tab_id)
        if tab is None:
            self._send_error(404, "Unknown tab")
            return
        provider = tab.image_providers.get(image_id)
        if provider is None:
            self._send_error(404, "Unknown image")
            return
        data = provider(ctx)
        if not isinstance(data, (bytes, bytearray)):
            self._send_error(500, "Image provider did not return bytes")
            return
        payload = bytes(data)
        if payload.startswith(b"\x89PNG\r\n\x1a\n"):
            content_type = "image/png"
        elif payload.startswith(b"\xff\xd8\xff"):
            content_type = "image/jpeg"
        elif b"<svg" in payload[:1024].lower():
            content_type = "image/svg+xml"
        else:
            content_type = "application/octet-stream"
        self._send(
            200,
            payload,
            content_type=content_type,
            extra_headers=[("Cache-Control", "no-cache")],
        )

    def _get_workflows(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        lock_meta = self._lock_meta()
        page = self._workflows_page(
            registration=registration,
            pipeline=pipeline,
            dev_mode=dev_mode,
            ctx=ctx,
            path=path,
            query_string=urlsplit(self.path).query,
            lock_meta=lock_meta,
        )
        self._send(200, page)

    def _get_live_panel(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, _pipeline, _dev, ctx = resolved
        content = render_live_panel(ctx, pipeline_id=pipeline_id, lock_meta=self._lock_meta())
        self._send(200, content)

    def _get_health(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        lock_meta = self._lock_meta()
        content = render_health(ctx, pipeline_id=pipeline_id, lock_meta=lock_meta)
        self._send(
            200,
            self._render_page_for(
                registration=registration,
                pipeline=pipeline,
                dev_mode=dev_mode,
                ctx=ctx,
                title="Data Health",
                active_nav="health",
                content=content,
                path=path,
                query_string=urlsplit(self.path).query,
                lock_meta=lock_meta,
            ),
        )

    def _get_data(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        lock_meta = self._lock_meta()
        content = render_data(ctx, pipeline_id=pipeline_id, lock_meta=lock_meta, query=query)
        self._send(
            200,
            self._render_page_for(
                registration=registration,
                pipeline=pipeline,
                dev_mode=dev_mode,
                ctx=ctx,
                title="Tables & Files",
                active_nav="data",
                content=content,
                path=path,
                query_string=urlsplit(self.path).query,
                lock_meta=lock_meta,
            ),
        )

    def _get_download(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del path
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, pipeline, dev_mode, _ctx = resolved
        root_id = (query.get("root") or [""])[0]
        rel_path = (query.get("path") or [""])[0]
        asset = iter_pipeline_assets(pipeline).get(root_id)
        if isinstance(asset, GoogleSheetTab):
            if not dev_mode:
                self._send_error(404, "File not found")
                return
            base = sheet_preview_path(pipeline, asset, dev_mode=True)
            if not base.is_file():
                self._send_error(404, "File not found")
                return
            if rel_path not in ("", base.name):
                self._send_error(404, "File not found")
                return
            candidate = base
        elif isinstance(asset, (LocalFile, LocalDir)):
            base = asset.resolve(dev_mode=dev_mode)
            if isinstance(asset, LocalFile):
                if not base.is_file():
                    self._send_error(404, "File not found")
                    return
                if rel_path not in ("", base.name):
                    self._send_error(404, "File not found")
                    return
                candidate = base
            else:
                if not base.is_dir() or not rel_path:
                    self._send_error(404, "File not found")
                    return
                raw = Path(rel_path)
                if raw.is_absolute() or ".." in raw.parts:
                    self._send_error(404, "File not found")
                    return
                root_resolved = base.resolve()
                candidate = (root_resolved / raw).resolve()
                if not candidate.is_relative_to(root_resolved) or not candidate.is_file():
                    self._send_error(404, "File not found")
                    return
        else:
            self._send_error(404, "Unknown download asset")
            return
        payload = candidate.read_bytes()
        filename = candidate.name.replace('"', "_").replace("\r", "_").replace("\n", "_")
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        self._send(
            200,
            payload,
            content_type=content_type,
            extra_headers=[
                ("Content-Disposition", f'attachment; filename="{filename}"'),
                ("Cache-Control", "no-store"),
            ],
        )

    def _get_topology(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        lock_meta = self._lock_meta()
        content = render_topology(ctx, pipeline_id=pipeline_id, lock_meta=lock_meta)
        self._send(
            200,
            self._render_page_for(
                registration=registration,
                pipeline=pipeline,
                dev_mode=dev_mode,
                ctx=ctx,
                title="Topology",
                active_nav="topology",
                content=content,
                path=path,
                query_string=urlsplit(self.path).query,
                lock_meta=lock_meta,
            ),
        )

    # -- POST routes ------------------------------------------------------

    @staticmethod
    def _form_last(form: Mapping[str, list[str]], key: str) -> str | None:
        values = form.get(key)
        return values[-1] if values else None

    @classmethod
    def _form_bool(cls, form: Mapping[str, list[str]], key: str) -> bool:
        value = cls._form_last(form, key)
        return value is not None and value.strip().lower() in _TRUTHY

    @staticmethod
    def _find_action_form(blocks: Sequence[UIBlock], action_id: str) -> ActionForm | None:
        for block in blocks:
            if isinstance(block, ActionForm) and block.action_id == action_id:
                return block
            if isinstance(block, Section):
                found = DashboardRequestHandler._find_action_form(block.blocks, action_id)
                if found is not None:
                    return found
        return None

    def _post_action(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id, tab_id, action_id = groups
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        tab = pipeline.dashboard_tabs.get(tab_id)
        if tab is None:
            self._send_error(404, "Unknown tab")
            return
        handler = tab.action_handlers.get(action_id)
        if handler is None:
            self._send_error(404, "Unknown action")
            return
        form = self._read_form()
        if form is None:
            return
        blocks = tuple(cast(Sequence[UIBlock], tab.render_fn(ctx)))
        action_form = self._find_action_form(blocks, action_id)
        if action_form is None:
            self._send_error(404, "Unknown action form")
            return
        clock = pipeline._clock or SystemClock()
        values: dict[str, Any] = {}
        for field in action_form.fields:
            raw_values = form.get(field.name)
            if raw_values is None:
                raw: Any = field.default
                if raw is None and field.type == "bool":
                    raw = False
            else:
                raw = raw_values[-1]
            try:
                coerced = resolve_config_value(field, raw, clock=clock)
            except ConfigError as exc:
                self._send_error(400, str(exc))
                return
            if field.required and (coerced is None or coerced == "" or coerced == ()):
                self._send_error(400, f"missing required field {field.name!r}")
                return
            values[field.name] = coerced
        lock_meta = self._lock_meta()
        if action_form.require_lock and lock_meta:
            self._send_error(409, f"Pipeline is busy: {lock_summary(lock_meta)}")
            return
        result = handler(ctx, values)
        if not isinstance(result, ActionOutcome):
            self._send_error(500, "Action handler must return ActionOutcome")
            return
        pipeline.log.info(
            "DASHBOARD_ACTION_EXECUTED",
            f"dashboard action {action_id!r} executed",
            {
                "pipeline_id": pipeline_id,
                "tab": tab_id,
                "action": action_id,
            },
        )
        blocks_html = render_blocks(
            result.blocks,
            ctx,
            pipeline_id=pipeline_id,
            tab_id=tab_id,
            lock_meta=lock_meta,
            dev_mode=dev_mode,
        )
        message_html = (
            f'<div class="eco-callout ok">{esc(result.message)}</div>' if result.message else ""
        )
        outcome_html = message_html + blocks_html
        extra_headers: list[tuple[str, str]] = []
        if result.refresh:
            extra_headers.append(("HX-Refresh", "true"))
        if self._hx_request():
            self._send(200, outcome_html, extra_headers=extra_headers)
            return
        self._send(
            200,
            self._render_page_for(
                registration=registration,
                pipeline=pipeline,
                dev_mode=dev_mode,
                ctx=ctx,
                title=tab.title,
                active_nav=f"tab:{tab_id}",
                content=outcome_html,
                path=f"/p/{pipeline_id}/tabs/{tab_id}",
                query_string="",
                lock_meta=lock_meta,
            ),
            extra_headers=extra_headers,
        )

    def _post_workflow_run(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        pipeline_id, workflow_name = groups
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        workflow = pipeline.workflows.get(workflow_name)
        if workflow is None:
            self._send_error(404, "Unknown workflow")
            return
        form = self._read_form()
        if form is None:
            return
        schema = workflow.config_schema()
        allowed = set(schema) | {"no_cache", "strict_quarantine"}
        unknown = sorted(key for key in form if key not in allowed)
        if unknown:
            self._send_error(400, f"Unknown config key(s): {unknown}")
            return
        overrides = {key: values[-1] for key, values in form.items() if key in schema and values}
        try:
            configs = pipeline._resolve_workflow_configs(workflow, overrides)
            missing = pipeline._missing_required(workflow, configs)
        except (ConfigError, ValueError) as exc:
            self._send_error(400, str(exc))
            return
        if missing:
            self._send_error(400, "missing required config: " + ", ".join(missing))
            return
        lock_meta = self._lock_meta()
        if lock_meta:
            self._send_error(409, f"Pipeline is busy: {lock_summary(lock_meta)}")
            return
        app_spec = self.server.app_spec
        if not app_spec:
            self._send_error(500, "No --app factory configured for subprocess runs")
            return
        app = self.server.dashboard_app
        args = build_run_command(
            app_spec=app_spec,
            data_root=self.server.data_root,
            pipeline_id=pipeline_id,
            legacy=app._is_legacy(pipeline_id),
            workflow=workflow_name,
            overrides=overrides,
            dev_mode=dev_mode,
            no_cache=self._form_bool(form, "no_cache"),
            strict_quarantine=self._form_bool(form, "strict_quarantine"),
        )
        try:
            if self.server.spawner is spawn_run_process:
                self.server.spawner(args, logs_dir=pipeline.log.logs_dir)
            else:
                self.server.spawner(args)
        except Exception as exc:
            self._send_error(500, f"Failed to spawn workflow: {exc}")
            return
        message = f"Started workflow {workflow_name!r} in {'DEV' if dev_mode else 'PROD'} mode"
        if self._hx_request():
            self._send(
                200,
                f'<div class="eco-callout ok">{esc(message)}</div>',
                extra_headers=[("HX-Refresh", "true")],
            )
            return
        page = self._workflows_page(
            registration=registration,
            pipeline=pipeline,
            dev_mode=dev_mode,
            ctx=ctx,
            path=path.removesuffix(f"/workflows/{workflow_name}/run"),
            query_string="",
            message=message,
            lock_meta=self._lock_meta(),
        )
        self._send(200, page)

    def _post_config(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        form = self._read_form()
        if form is None:
            return
        clock = pipeline._clock or SystemClock()
        filtered: dict[str, str] = {}
        reset_keys: list[str] = []
        stored = pipeline._store().raw_values()
        try:
            for key, values in form.items():
                if not key or not values or key in _RUN_ONLY_KEYS:
                    continue
                raw = values[-1]
                targets = pipeline._parse_config_keys({key: raw}, list(pipeline.steps.values()))
                for step, field_name, _raw in targets:
                    field_spec = step.config[field_name]
                    date_token = (
                        raw.strip().lower()
                        if field_spec.type == "date" and isinstance(raw, str)
                        else None
                    )
                    if date_token in ("today", "start_of_year"):
                        submitted: Any = date_token
                    else:
                        submitted = resolve_config_value(field_spec, raw, clock=clock)
                    if field_spec.required and (
                        submitted is None or submitted == "" or submitted == ()
                    ):
                        raise ConfigError(
                            f"required config {step.name}.{field_name} cannot be empty"
                        )
                    default_value = resolve_config_value(
                        field_spec, field_spec.default, clock=clock
                    )
                    qualified = f"{step.name}.{field_name}"
                    if submitted != default_value:
                        filtered[qualified] = raw
                    elif (step.name, field_name) in stored:
                        reset_keys.append(qualified)
            if filtered:
                pipeline.set_config(filtered)
            if reset_keys:
                pipeline.reset_config(*reset_keys)
        except (ConfigError, ValueError) as exc:
            self._send_error(400, str(exc))
            return
        changed = len(filtered) + len(reset_keys)
        message = (
            f"Saved {changed} config value(s)."
            if changed
            else "No changes persisted (all values match code defaults)."
        )
        page = self._workflows_page(
            registration=registration,
            pipeline=pipeline,
            dev_mode=dev_mode,
            ctx=ctx,
            path=path.removesuffix("/config"),
            query_string="",
            message=message,
            lock_meta=self._lock_meta(),
        )
        self._send(200, page)

    def _post_config_reset(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        registration, pipeline, dev_mode, ctx = resolved
        form = self._read_form()
        if form is None:
            return
        reset_all = self._form_bool(form, "all")
        keys: list[str] = []
        for field_name in ("key", "keys"):
            for value in form.get(field_name, []):
                if value:
                    keys.append(value)
        try:
            if reset_all:
                pipeline.reset_config(all=True)
            elif keys:
                pipeline.reset_config(*keys)
            else:
                self._send_error(400, "Reset needs keys or all=true")
                return
        except (ConfigError, ValueError) as exc:
            self._send_error(400, str(exc))
            return
        page = self._workflows_page(
            registration=registration,
            pipeline=pipeline,
            dev_mode=dev_mode,
            ctx=ctx,
            path=path.removesuffix("/config/reset"),
            query_string="",
            message="Configuration reset.",
            lock_meta=self._lock_meta(),
        )
        self._send(200, page)

    def _post_mode(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query, path
        pipeline_id = groups[0]
        app = self.server.dashboard_app
        try:
            app.get(pipeline_id)
        except KeyError:
            self._send_error(404, f"Unknown pipeline {pipeline_id!r}")
            return
        form = self._read_form()
        if form is None:
            return
        current_dev = request_dev_mode(
            self.headers.get("Cookie"), pipeline_id, app.default_dev_mode
        )
        requested = self._form_last(form, "next_mode")
        if requested == "dev":
            next_dev = True
        elif requested == "prod":
            next_dev = False
        else:
            next_dev = not current_dev
        cookie = mode_cookie_header(pipeline_id, next_dev)
        if self._hx_request():
            self._send(
                200,
                f'<div class="eco-callout ok">Mode set to {"DEV" if next_dev else "PROD"}</div>',
                extra_headers=[("Set-Cookie", cookie), ("HX-Refresh", "true")],
            )
            return
        location = f"/p/{pipeline_id}/workflows"
        referer = self.headers.get("Referer")
        host = self.headers.get("Host")
        if referer and host:
            parsed = urlsplit(referer)
            if parsed.netloc.lower() == host.lower() and parsed.path.startswith(
                f"/p/{pipeline_id}"
            ):
                tail = f"?{parsed.query}" if parsed.query else ""
                location = parsed.path + tail
        self._redirect(location, extra_headers=[("Set-Cookie", cookie)])

    def _post_health_resync(
        self,
        groups: Sequence[str],
        query: Mapping[str, list[str]],
        path: str,
    ) -> None:
        del query
        pipeline_id = groups[0]
        resolved = self._resolve_context(pipeline_id)
        if resolved is None:
            return
        _reg, pipeline, dev_mode, _ctx = resolved
        if not dev_mode:
            self._send_error(400, "resync is dev-mode only")
            return
        form = self._read_form()
        if form is None:
            return
        lock_meta = self._lock_meta()
        if lock_meta:
            self._send_error(409, f"Pipeline is busy: {lock_summary(lock_meta)}")
            return
        db_name = self._form_last(form, "db") or ""
        try:
            database = pipeline.database(db_name)
        except ValueError:
            self._send_error(404, "Unknown database")
            return
        resync = getattr(database.handle, "resync", None)
        if not callable(resync):
            self._send_error(400, "Database handle does not support resync")
            return
        try:
            resync()
        except Exception as exc:
            self._send_error(400, str(exc))
            return
        self._redirect(path.removesuffix("/health/resync") + "/health")


def make_server(
    app: DashboardApp,
    host: str = "127.0.0.1",
    port: int = 8050,
    *,
    app_spec: str | None = None,
    spawner: Callable[[list[str]], Any] | None = None,
    lock_probe: Callable[[str | Path], dict[str, Any] | None] | None = None,
) -> DashboardHTTPServer:
    """Create (but do not start) the dashboard HTTP server."""
    return DashboardHTTPServer(
        (host, port),
        app,
        app_spec=app_spec,
        spawner=spawner,
        lock_probe=lock_probe,
    )


__all__ = [
    "DashboardHTTPServer",
    "DashboardRequestHandler",
    "make_server",
]
