"""Dashboard HTTP server, multi-pipeline routing, security and CLI subprocess tests."""

from __future__ import annotations

import http.client
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pytest

from eco_pipeline import (
    ActionForm,
    ActionOutcome,
    Callout,
    ConfigField,
    DashboardApp,
    DashboardContext,
    DashboardTab,
    DataTable,
    DownloadItem,
    FileDownloadList,
    ImageCard,
    ImageGallery,
    MarkdownBlock,
    Metric,
    MetricGrid,
    Pipeline,
    PipelineRegistration,
    SiteConfig,
    Step,
    Workflow,
)
from eco_pipeline.dashboard.server import make_server
from eco_pipeline.dashboard.state import build_run_command, read_log_records
from eco_pipeline.lock import PipelineLock


@dataclass
class Response:
    status: int
    headers: dict[str, str]
    body: bytes

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def header(self, name: str) -> str | None:
        wanted = name.lower()
        for key, value in self.headers.items():
            if key.lower() == wanted:
                return value
        return None


class Client:
    def __init__(self, server: Any) -> None:
        self.host = str(server.server_address[0])
        self.port = int(server.server_address[1])

    @property
    def origin(self) -> str:
        return f"http://{self.host}:{self.port}"

    def request(
        self,
        method: str,
        path: str,
        data: dict[str, Any] | list[tuple[str, Any]] | None = None,
        *,
        headers: dict[str, str] | None = None,
    ) -> Response:
        body: bytes | None = None
        req_headers = dict(headers or {})
        if data is not None:
            body = urlencode(data, doseq=True).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/x-www-form-urlencoded")
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=req_headers)
            raw = conn.getresponse()
            payload = raw.read()
            return Response(raw.status, dict(raw.getheaders()), payload)
        finally:
            conn.close()

    def post(
        self,
        path: str,
        data: dict[str, Any] | list[tuple[str, Any]] | None = None,
        *,
        headers: dict[str, str] | None = None,
        origin: str | None = "auto",
    ) -> Response:
        req_headers = dict(headers or {})
        if origin == "auto":
            req_headers.setdefault("Origin", self.origin)
        elif origin is not None:
            req_headers.setdefault("Origin", origin)
        return self.request("POST", path, data, headers=req_headers)


def _write_db(path: Path, rows: list[tuple[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.executescript(
            """
            CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT);
            CREATE TABLE batches (
                batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                ok INTEGER NOT NULL,
                code_commit TEXT,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                detail_json TEXT NOT NULL DEFAULT '{}'
            );
            CREATE TABLE batch_tables (
                batch_id INTEGER NOT NULL,
                table_id TEXT NOT NULL,
                PRIMARY KEY (batch_id, table_id)
            );
            CREATE TABLE raw_quarantine (
                quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER NOT NULL,
                table_id TEXT NOT NULL,
                version_id TEXT NOT NULL,
                branch_id TEXT NOT NULL DEFAULT '',
                source_pk TEXT,
                payload TEXT NOT NULL,
                error_code TEXT NOT NULL,
                error_detail TEXT NOT NULL,
                quarantined_at TEXT NOT NULL
            );
            CREATE TABLE media_index (
                media_id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL,
                archive_name TEXT,
                blob_hash TEXT,
                last_attempt_at TEXT,
                captured_at TEXT
            );
            """
        )
        conn.executemany("INSERT INTO items VALUES (?, ?)", rows)
        conn.execute(
            "INSERT INTO batches (kind, ok, started_at, finished_at)"
            " VALUES ('transform', 1, 't0', 't1')"
        )
        batch_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.execute("INSERT INTO batch_tables VALUES (?, 'items')", (batch_id,))
        conn.execute(
            "INSERT INTO raw_quarantine"
            " (batch_id, table_id, version_id, source_pk, payload, error_code,"
            " error_detail, quarantined_at)"
            " VALUES (?, 'items', 'v1', 'bad-pk', '{}', 'BAD_ROW', 'bad row', 't2')",
            (batch_id,),
        )
        conn.execute("INSERT INTO media_index (name, status) VALUES ('photo.jpg', 'present')")
        conn.commit()
    finally:
        conn.close()


def _build_pipeline(
    name: str,
    title: str,
    data_root: str | Path,
    dev_mode: bool,
    logo_path: Path,
) -> Pipeline:
    pipe = Pipeline(data_root, dev_mode=dev_mode, pipeline_id=name, run_label=name)
    site_kwargs: dict[str, Any] = {
        "org_name": "Meadow Trust",
        "client_repo": "meadow/trust-data",
        "rules": {
            "min_individuals": 3,
            "note": "<b>raw</b>",
            "master_spreadsheet_id": "sheet-123",
        },
    }
    if name == "alpha":
        site_kwargs.update(
            pipeline_title=title,
            logo_path=logo_path,
            primary_color="#123456",
            accent_color="rgb(1, 2, 3)",
        )
    else:
        site_kwargs["pipeline_title"] = title
    pipe.register_site_config(SiteConfig(**site_kwargs))
    report_asset = pipe.local_file(f"output/{name}.txt")
    reports_dir = pipe.local_dir("reports")

    def write_report(report: Path, config: Any) -> dict[str, int]:
        report.write_text(str(config["label"]), encoding="utf-8")
        return {"written": 1}

    write_step = Step(
        "write",
        {},
        {"report": report_asset},
        write_report,
        config={
            "label": ConfigField("label", "str", default="hello"),
            "count": ConfigField("count", "int", default=1),
            "flag": ConfigField("flag", "bool", default=False),
            "period": ConfigField("period", "str", default="2026", required=True),
        },
    )
    catalog_step = Step(
        "catalog",
        {},
        {"reports": reports_dir},
        lambda reports: None,
    )
    pipe.register_workflow(
        Workflow("report", [write_step, catalog_step], description="Write report")
    )
    database = pipe.register_database("primary", db_id="primary")
    tableset = database.register_tableset("field")
    from eco_pipeline.interfaces import FieldSpec

    tableset.register_table(
        "items",
        schema=[FieldSpec("id", "str", pk=True), FieldSpec("val", "str")],
    )
    if name == "alpha":

        def render_overview(ctx: DashboardContext) -> tuple[Any, ...]:
            return (
                MarkdownBlock("# Overview\n\n```mermaid\nflowchart LR\nA-->B\n```"),
                MetricGrid([Metric("Mode", "DEV" if ctx.dev_mode else "PROD", tone="ok")]),
                ImageGallery([ImageCard("chart", "Chart", caption="trend")]),
                DataTable(["value"], [["<script>alert(1)</script>"]]),
                ActionForm(
                    "acknowledge",
                    "Acknowledge",
                    [ConfigField("note", "str", required=True)],
                ),
                FileDownloadList(
                    [DownloadItem("local_file:output/alpha.txt", "alpha.txt", "Report")]
                ),
            )

        def acknowledge(ctx: DashboardContext, values: Any) -> ActionOutcome:
            del ctx
            return ActionOutcome(
                message=f"Ack {values['note']}",
                blocks=(Callout("ok", "Done", "thanks"),),
                refresh=True,
            )

        pipe.register_dashboard_tab(
            DashboardTab(
                tab_id="overview",
                title="Example Overview",
                render_fn=render_overview,
                image_providers={"chart": lambda ctx: b"\x89PNG\r\n\x1a\nCHART"},
                action_handlers={"acknowledge": acknowledge},
                default=True,
            )
        )
    return pipe


@pytest.fixture
def dashboard(
    tmp_path: Path,
) -> Iterator[tuple[Client, list[list[str]], DashboardApp, Path, list[Any]]]:
    data_root = tmp_path / "data"
    logo_path = tmp_path / "logo.png"
    logo_path.write_bytes(b"\x89PNG\r\n\x1a\nLOGO")
    for mode_dir in ("", "-dev"):
        (data_root / f"output{mode_dir}").mkdir(parents=True, exist_ok=True)
        for name in ("alpha", "beta"):
            (data_root / f"output{mode_dir}" / f"{name}.txt").write_text(
                f"{name}{mode_dir or '-prod'}", encoding="utf-8"
            )
        reports_base = data_root / ("reports" + mode_dir)
        (reports_base / "nested").mkdir(parents=True, exist_ok=True)
        (reports_base / "nested" / "a.txt").write_text("nested file", encoding="utf-8")
    secret = tmp_path / "secret.txt"
    secret.write_text("top secret", encoding="utf-8")
    rows = [("1", "alpha-value"), ("2", "beta-value")]
    _write_db(data_root / "db" / "primary.sqlite", rows)
    _write_db(data_root / "db" / ".dev_sandbox" / "primary.dev.sqlite", rows)

    def alpha_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return _build_pipeline("alpha", "Survey <Alpha>", data_root, dev_mode, logo_path)

    def beta_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return _build_pipeline("beta", "Reporting Pipeline", data_root, dev_mode, logo_path)

    app = DashboardApp(data_root, dev_mode=False)
    app.register(
        PipelineRegistration("alpha", "Survey <Alpha>", alpha_factory, default=True, order=0)
    )
    app.register(PipelineRegistration("beta", "Reporting Pipeline", beta_factory, order=1))
    spawned: list[list[str]] = []
    server = make_server(
        app,
        "127.0.0.1",
        0,
        app_spec="fixture_app:build_app",
        spawner=lambda args: spawned.append(args),
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield Client(server), spawned, app, data_root, [server]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_dashboard_root_switcher_scoped_routes_and_404s(dashboard):
    client, _spawned, _app, _data_root, _ = dashboard
    root = client.request("GET", "/")
    assert root.status == 302
    assert root.header("Location") == "/p/alpha/tabs/overview"

    assert client.request("GET", "/p/alpha").status == 302
    assert client.request("GET", "/p/alpha").header("Location") == "/p/alpha/tabs/overview"
    beta_root = client.request("GET", "/p/beta")
    assert beta_root.status == 302
    assert beta_root.header("Location") == "/p/beta/workflows"

    assert client.request("GET", "/p/unknown/workflows").status == 404
    assert client.request("GET", "/p/beta/tabs/overview").status == 404
    assert client.request("GET", "/p/alpha/tabs/missing").status == 404
    assert client.request("GET", "/p/alpha/images/overview/missing").status == 404
    missing_route = client.request("GET", "/p/alpha/not-a-route")
    assert missing_route.status == 404
    assert "eco-error-card" in missing_route.text
    assert 'href="/"' in missing_route.text
    assert client.request("GET", "/static/missing.js").status == 404

    healthz = client.request("GET", "/healthz")
    assert healthz.status == 200
    assert json.loads(healthz.text) == {"status": "ok"}

    alpha_workflows = client.request("GET", "/p/alpha/workflows")
    assert alpha_workflows.status == 200
    assert "/p/beta/workflows" in alpha_workflows.text
    assert "Survey &lt;Alpha&gt;" in alpha_workflows.text
    assert "Survey <Alpha>" not in alpha_workflows.text
    assert "/p/alpha/workflows" in alpha_workflows.text
    for label in ("Workflows &amp; Runs", "Data Health", "Tables &amp; Files", "Topology"):
        assert label in alpha_workflows.text
    assert "Example Overview" in alpha_workflows.text
    assert "Run Now" in alpha_workflows.text
    assert "Save Defaults" in alpha_workflows.text
    assert "Reset Defaults" in alpha_workflows.text
    assert 'data-confirm="Run workflow report in PRODUCTION?"' in alpha_workflows.text
    assert 'data-theme="light"' in alpha_workflows.text
    assert "eco-skip-link" in alpha_workflows.text
    assert 'aria-current="page"' in alpha_workflows.text
    assert "https://github.com/meadow/trust-data" in alpha_workflows.text
    assert 'formaction="/p/alpha/config"' in alpha_workflows.text
    workflow_ids = re.findall(r'id="([^"]+)"', alpha_workflows.text)
    assert len(workflow_ids) == len(set(workflow_ids))
    assert alpha_workflows.text.count('name="label"') == 1

    beta_workflows = client.request("GET", "/p/beta/workflows")
    assert beta_workflows.status == 200
    assert "Example Overview" not in beta_workflows.text
    assert "/p/alpha/workflows" in beta_workflows.text
    # Same-title disambiguation: distinct titles, no slug suffix needed here.
    assert "Reporting Pipeline" in beta_workflows.text

    alpha_tab = client.request("GET", "/p/alpha/tabs/overview")
    assert alpha_tab.status == 200
    assert '<pre class="mermaid">' in alpha_tab.text
    assert "flowchart LR" in alpha_tab.text
    assert "/p/alpha/images/overview/chart" in alpha_tab.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in alpha_tab.text
    assert "<script>alert(1)</script>" not in alpha_tab.text
    assert "Acknowledge" in alpha_tab.text
    assert "/p/beta" in alpha_tab.text  # tab view falls back for beta (no overview tab)

    image = client.request("GET", "/p/alpha/images/overview/chart")
    assert image.status == 200
    assert image.headers.get("Content-Type", "").startswith("image/png")
    assert image.header("Cache-Control") == "no-cache"
    assert image.body.startswith(b"\x89PNG")

    logo = client.request("GET", "/p/alpha/brand/logo")
    assert logo.status == 200
    assert logo.body.endswith(b"LOGO")
    assert client.request("GET", "/p/beta/brand/logo").status == 404

    topology_beta = client.request("GET", "/p/beta/topology")
    assert topology_beta.status == 200
    assert "/p/alpha/topology" in topology_beta.text
    assert topology_beta.text.count("Site rules") == 1
    assert "<b>raw</b>" not in topology_beta.text
    assert "&lt;b&gt;raw&lt;/b&gt;" in topology_beta.text
    sheets_prefix = "https://docs.google.com/" + "spreadsheets/d/"
    assert f"{sheets_prefix}sheet-123/edit" in topology_beta.text
    assert "/p/beta/data?db=primary" in topology_beta.text
    assert "table=items" in topology_beta.text

    static = client.request("GET", "/static/pico.min.css")
    assert static.status == 200
    assert static.headers.get("Content-Type", "").startswith("text/css")
    assert client.request("GET", "/static/../pyproject.toml").status == 404

    # CSP and security headers on pages.
    assert "default-src 'self'" in (alpha_workflows.header("Content-Security-Policy") or "")
    assert alpha_workflows.header("X-Content-Type-Options") == "nosniff"
    assert alpha_workflows.header("Referrer-Policy") == "same-origin"


def test_dashboard_health_data_and_downloads_guards(dashboard):
    client, _spawned, _app, _data_root, _ = dashboard
    health = client.request("GET", "/p/alpha/health")
    assert health.status == 200
    assert "Database:" in health.text
    assert "Batches receipts" in health.text
    assert "raw_quarantine" in health.text
    assert "media_index status counts" in health.text
    assert "BAD_ROW" in health.text
    assert "Consumable: yes" in health.text
    assert "Reset Sandbox from Production" not in health.text
    dev_health = client.request("GET", "/p/alpha/health", headers={"Cookie": "eco_mode_alpha=dev"})
    assert dev_health.status == 200
    assert "Reset Sandbox from Production" in dev_health.text

    data = client.request("GET", "/p/alpha/data")
    assert data.status == 200
    assert "Database: primary" in data.text
    assert "items" in data.text
    assert "nested/a.txt" in data.text  # LocalDir download listing
    assert "alpha.txt" in data.text  # LocalFile download listing

    table = client.request("GET", "/p/alpha/data?db=primary&table=items&q=beta")
    assert table.status == 200
    assert "beta-value" in table.text
    assert "alpha-value" not in table.text
    assert "Schema: items" in table.text
    assert client.request("GET", "/p/alpha/data?db=missing").status == 200
    assert "Unknown database" in client.request("GET", "/p/alpha/data?db=missing").text
    assert "Unknown table" in client.request("GET", "/p/alpha/data?db=primary&table=nope").text

    file_q = urlencode({"root": "local_file:output/alpha.txt", "path": "alpha.txt"})
    download = client.request("GET", f"/p/alpha/files/download?{file_q}")
    assert download.status == 200
    assert download.body == b"alpha-prod"
    assert "attachment" in (download.header("Content-Disposition") or "")
    # Empty path is accepted for LocalFile.
    assert (
        client.request(
            "GET",
            "/p/alpha/files/download?root=local_file:output/alpha.txt",
        ).status
        == 200
    )
    dir_q = urlencode({"root": "local_dir:reports", "path": "nested/a.txt"})
    dir_download = client.request("GET", f"/p/alpha/files/download?{dir_q}")
    assert dir_download.status == 200
    assert dir_download.body == b"nested file"
    for bad_path in ("../secret.txt", "../../etc/passwd", "/etc/passwd"):
        bad_q = urlencode({"root": "local_dir:reports", "path": bad_path})
        assert client.request("GET", f"/p/alpha/files/download?{bad_q}").status == 404
    wrong_file_q = urlencode({"root": "local_file:output/alpha.txt", "path": "other.txt"})
    assert client.request("GET", f"/p/alpha/files/download?{wrong_file_q}").status == 404
    assert client.request("GET", "/p/alpha/files/download?root=missing&path=x").status == 404


def test_dashboard_config_isolation_default_filtering_and_reset(dashboard):
    client, _spawned, app, data_root, _ = dashboard
    saved = client.post("/p/alpha/config", {"label": "changed"})
    assert saved.status == 200
    assert "Saved 1 config value(s)." in saved.text
    assert "changed" in client.request("GET", "/p/alpha/workflows").text
    assert "hello" in client.request("GET", "/p/beta/workflows").text

    # Save Defaults shares the workflow form with Run Now; run-only flags are ignored.
    with_flags = client.post(
        "/p/alpha/config",
        [("label", "flagged"), ("no_cache", "true"), ("strict_quarantine", "true")],
    )
    assert with_flags.status == 200
    assert "Saved 1 config value(s)." in with_flags.text
    client.post("/p/alpha/config/reset", {"all": "true"})
    client.post("/p/alpha/config", {"label": "changed"})

    alpha_conn = sqlite3.connect(
        str(data_root / "pipelines" / "alpha" / "config" / "pipeline_config.sqlite")
    )
    beta_conn = sqlite3.connect(
        str(data_root / "pipelines" / "beta" / "config" / "pipeline_config.sqlite")
    )
    try:
        alpha_rows = alpha_conn.execute(
            "SELECT step_name, config_key, value_json FROM step_config_values"
        ).fetchall()
        beta_rows = beta_conn.execute(
            "SELECT step_name, config_key, value_json FROM step_config_values"
        ).fetchall()
    finally:
        alpha_conn.close()
        beta_conn.close()
    assert alpha_rows == [("write", "label", '"changed"')]
    assert beta_rows == []

    # Reset a single key.
    reset = client.post("/p/alpha/config/reset", {"key": "label"})
    assert reset.status == 200
    assert "Configuration reset." in reset.text

    # Saving a value equal to the code default does not persist that key.
    default_only = client.post(
        "/p/alpha/config",
        [("label", "hello"), ("count", "1"), ("period", "2026")],
    )
    assert default_only.status == 200
    assert "No changes persisted" in default_only.text
    changed = client.post("/p/alpha/config", [("label", "hello"), ("count", "5")])
    assert changed.status == 200
    assert "Saved 1 config value(s)." in changed.text
    conn = sqlite3.connect(
        str(data_root / "pipelines" / "alpha" / "config" / "pipeline_config.sqlite")
    )
    try:
        rows = conn.execute(
            "SELECT step_name, config_key, value_json FROM step_config_values"
        ).fetchall()
    finally:
        conn.close()
    assert rows == [("write", "count", "5")]

    # Validation failures are 400 and do not write.
    assert client.post("/p/alpha/config", {"nope": "1"}).status == 400
    assert client.post("/p/alpha/config", {"period": ""}).status == 400
    assert client.post("/p/alpha/config/reset", {}).status == 400
    assert client.post("/p/alpha/config/reset", {"all": "true"}).status == 200

    # A stored override reverts to default when the default is saved.
    client.post("/p/alpha/config", {"label": "custom"})
    revert = client.post("/p/alpha/config", {"label": "hello"})
    assert revert.status == 200
    assert "Saved 1 config value(s)." in revert.text
    assert app.resolve_pipeline("alpha")._store().path.is_file()


def test_dashboard_workflow_run_spawns_scoped_child_and_lock_409(dashboard):
    client, spawned, _app, data_root, _ = dashboard
    response = client.post(
        "/p/alpha/workflows/report/run",
        [
            ("label", "override"),
            ("count", "3"),
            ("flag", "true"),
            ("period", "2027"),
            ("no_cache", "true"),
            ("strict_quarantine", "true"),
        ],
    )
    assert response.status == 200
    assert "Started workflow" in response.text
    assert len(spawned) == 1
    args = spawned[0]
    assert args[:6] == [
        args[0],
        "-m",
        "eco_pipeline.cli",
        "--app",
        "fixture_app:build_app",
        "--data-root",
    ]
    assert str(data_root) in args
    assert "--pipeline" in args and args[args.index("--pipeline") + 1] == "alpha"
    assert "--prod" in args
    assert "--set" in args
    assert "label=override" in args
    assert "count=3" in args
    assert "flag=true" in args
    assert "period=2027" in args
    assert "--no-cache" in args
    assert "--strict-quarantine" in args
    assert args[args.index("run") + 1] == "report"

    bad_key = client.post("/p/alpha/workflows/report/run", {"unknown": "1"})
    assert bad_key.status == 400
    missing_required = client.post("/p/alpha/workflows/report/run", {"period": ""})
    assert missing_required.status == 400
    assert client.post("/p/alpha/workflows/nope/run", {}).status == 404
    assert len(spawned) == 1

    # Shared lock makes every pipeline's run/action return 409 and disables buttons.
    with PipelineLock(data_root, workflow="nightly", pipeline_id="beta"):
        claimed = client.post("/p/alpha/workflows/report/run", {"label": "x"})
        assert claimed.status == 409
        assert "Running beta / nightly" in claimed.text
        assert len(spawned) == 1
        action = client.post("/p/alpha/tabs/overview/action/acknowledge", {"note": "hello"})
        assert action.status == 409
        workflows = client.request("GET", "/p/alpha/workflows")
        assert "disabled" in workflows.text
        assert "Busy — Running beta / nightly" in workflows.text
        live = client.request("GET", "/p/alpha/runs/live-panel")
        assert live.status == 200
        assert "Running beta / nightly" in live.text
        assert 'hx-trigger="every 2s"' in live.text


def test_dashboard_modes_cookies_and_action_flow(dashboard):
    client, _spawned, _app, data_root, _ = dashboard
    prod_page = client.request("GET", "/p/alpha/workflows")
    assert "PRODUCTION" in prod_page.text

    toggled = client.post("/p/alpha/mode", {"next_mode": "dev"})
    assert toggled.status == 302
    cookie = toggled.header("Set-Cookie") or ""
    assert "eco_mode_alpha=dev" in cookie
    assert "Path=/p/alpha" in cookie
    assert "HttpOnly" in cookie
    assert "SameSite=Strict" in cookie

    alpha_dev = client.request(
        "GET", "/p/alpha/workflows", headers={"Cookie": "eco_mode_alpha=dev"}
    )
    assert "DEV SANDBOX" in alpha_dev.text
    beta_still_prod = client.request(
        "GET", "/p/beta/workflows", headers={"Cookie": "eco_mode_alpha=dev"}
    )
    assert 'class="eco-mode dev"' not in beta_still_prod.text
    assert 'class="eco-mode prod"' in beta_still_prod.text

    toggled_back = client.post(
        "/p/alpha/mode",
        {"next_mode": "prod"},
        headers={"Cookie": "eco_mode_alpha=dev"},
    )
    assert toggled_back.header("Set-Cookie")
    assert "eco_mode_alpha=prod" in (toggled_back.header("Set-Cookie") or "")
    assert client.post("/p/unknown/mode", {"next_mode": "dev"}).status == 404

    htmx_mode = client.post("/p/alpha/mode", {"next_mode": "dev"}, headers={"HX-Request": "true"})
    assert htmx_mode.status == 200
    assert htmx_mode.header("HX-Refresh") == "true"

    # Custom action validation, execution, log code and outcome rendering.
    assert client.post("/p/alpha/tabs/overview/action/acknowledge", {"note": ""}).status == 400
    assert client.post("/p/alpha/tabs/overview/action/missing", {"note": "x"}).status == 404
    outcome = client.post("/p/alpha/tabs/overview/action/acknowledge", {"note": "ready"})
    assert outcome.status == 200
    assert "Ack ready" in outcome.text
    assert "Done" in outcome.text
    assert outcome.header("HX-Refresh") == "true"
    records = read_log_records(data_root / "pipelines" / "alpha" / "logs")
    assert any(record.get("code") == "DASHBOARD_ACTION_EXECUTED" for record in records)

    htmx_outcome = client.post(
        "/p/alpha/tabs/overview/action/acknowledge",
        {"note": "fragment"},
        headers={"HX-Request": "true"},
    )
    assert htmx_outcome.status == 200
    assert "Ack fragment" in htmx_outcome.text
    assert "<html" not in htmx_outcome.text


def test_dashboard_csrf_origin_and_action_require_lock(dashboard):
    client, _spawned, _app, data_root, _ = dashboard
    assert client.post("/p/alpha/config", {"label": "x"}, origin=None).status == 403
    assert (
        client.post("/p/alpha/config", {"label": "x"}, origin="http://evil.example").status == 403
    )
    # Referer-only same-origin requests are accepted.
    good_referer = client.post(
        "/p/alpha/config",
        {"label": "referer-ok"},
        headers={"Referer": f"{client.origin}/p/alpha/workflows"},
        origin=None,
    )
    assert good_referer.status == 200
    assert "referer-ok" in client.request("GET", "/p/alpha/workflows").text

    # Missing Origin and Referer is rejected.
    assert client.request("POST", "/p/alpha/config", {"label": "x"}).status == 403

    # ActionForm with require_lock blocks while the shared lock is held.
    with PipelineLock(data_root, workflow="job"):
        locked = client.post("/p/alpha/tabs/overview/action/acknowledge", {"note": "blocked"})
        assert locked.status == 409


def test_dashboard_same_title_switcher_disambiguation_and_switcher_preserve_view(tmp_path):
    data_root = tmp_path / "data"

    def make_factory(pipeline_id: str) -> Any:
        def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
            return Pipeline(data_root, dev_mode=dev_mode, pipeline_id=pipeline_id)

        return factory

    app = DashboardApp(data_root, dev_mode=False)
    app.register(PipelineRegistration("one", "Same Title", make_factory("one")))
    app.register(PipelineRegistration("two", "Same Title", make_factory("two")))
    app.register(PipelineRegistration("three", "Other", make_factory("three")))
    server = make_server(app, "127.0.0.1", 0, app_spec="x:y", spawner=lambda args: None)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = Client(server)
        page = client.request("GET", "/p/one/workflows")
        assert "Same Title (one)" in page.text
        assert "Same Title (two)" in page.text
        assert "Other" in page.text
        assert "/p/two/workflows" in page.text
        assert "/p/three/workflows" in page.text
        assert client.request("GET", "/p/one").header("Location") == "/p/one/workflows"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_build_run_command_formats_overrides_and_legacy_selector():
    args = build_run_command(
        app_spec="pkg.mod:build",
        data_root="data",
        pipeline_id="alpha",
        legacy=False,
        workflow="wf",
        overrides={"b": True, "a": ("x", "y"), "c": None, "d": 4},
        dev_mode=True,
        no_cache=False,
        strict_quarantine=True,
    )
    assert "--dev" in args and "--prod" not in args
    assert args[args.index("--pipeline") + 1] == "alpha"
    assert "a=x,y" in args
    assert "b=true" in args
    assert "d=4" in args
    assert not any(item.startswith("c=") for item in args)
    assert "--no-cache" not in args
    assert "--strict-quarantine" in args

    legacy = build_run_command(
        app_spec="pkg.mod:build",
        data_root="data",
        pipeline_id="default",
        legacy=True,
        workflow="wf",
        overrides={},
        dev_mode=False,
        no_cache=False,
        strict_quarantine=False,
    )
    assert "--pipeline" not in legacy
    assert "--prod" in legacy


def test_legacy_single_pipeline_dashboard_paths_unchanged(tmp_path):
    data_root = tmp_path / "data"
    config_field = ConfigField("label", "str", default="hello")

    def legacy_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = Pipeline(data_root, dev_mode=dev_mode, run_label="legacy")
        pipe.register_site_config(SiteConfig(org_name="Legacy Org", client_repo="legacy/org-data"))
        out = pipe.local_file("output/legacy.txt")

        def write(report: Path, config: Any) -> None:
            report.write_text(str(config["label"]), encoding="utf-8")

        pipe.register_workflow(
            Workflow(
                "report",
                [Step("write", {}, {"report": out}, write, config={"label": config_field})],
            )
        )
        return pipe

    from eco_pipeline.dashboard.registry import load_dashboard_app

    app = load_dashboard_app(legacy_factory, data_root, False)
    spawned: list[list[str]] = []
    server = make_server(
        app,
        "127.0.0.1",
        0,
        app_spec="legacy_fixture:build_pipeline",
        spawner=lambda args: spawned.append(args),
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = Client(server)
        root = client.request("GET", "/")
        assert root.status == 302
        assert root.header("Location") == "/p/default/workflows"
        page = client.request("GET", "/p/default/workflows")
        assert page.status == 200
        assert "Legacy Org Data Pipeline" in page.text
        saved = client.post("/p/default/config", {"label": "legacy-change"})
        assert saved.status == 200
        assert (data_root / "config" / "pipeline_config.sqlite").is_file()
        assert not (data_root / "pipelines" / "default").exists()
        run = client.post("/p/default/workflows/report/run", {"label": "legacy-change"})
        assert run.status == 200
        assert len(spawned) == 1
        assert "--pipeline" not in spawned[0]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_dashboard_health_resync_route_is_dev_only(dashboard):
    client, _spawned, _app, _data_root, _ = dashboard
    prod = client.post("/p/alpha/health/resync", {"db": "primary"})
    assert prod.status == 400
    dev = client.post(
        "/p/alpha/health/resync",
        {"db": "primary"},
        headers={"Cookie": "eco_mode_alpha=dev"},
    )
    assert dev.status == 302
    assert dev.header("Location") == "/p/alpha/health"
    missing = client.post(
        "/p/alpha/health/resync",
        {"db": "missing"},
        headers={"Cookie": "eco_mode_alpha=dev"},
    )
    assert missing.status == 404


def test_cli_subprocess_selects_pipeline_and_runs(tmp_path):
    module = tmp_path / "subproc_dashboard_app.py"
    module.write_text(
        "\n".join(
            [
                "from eco_pipeline import ConfigField, Pipeline, Step, Workflow",
                "from eco_pipeline.dashboard import DashboardApp, PipelineRegistration",
                "",
                "def _make(name, data_root, dev_mode):",
                "    pipe = Pipeline(data_root, dev_mode=dev_mode,",
                "                    pipeline_id=name, run_label=name)",
                "    out = pipe.local_file(f'output/{name}.txt')",
                "    def write(report, config):",
                "        report.write_text(config['label'], encoding='utf-8')",
                "    step = Step('write', {}, {'report': out}, write,",
                "                config={'label': ConfigField('label', 'str', default='hello')})",
                "    pipe.register_workflow(Workflow('report', [step]))",
                "    return pipe",
                "",
                "def build_app(data_root, *, dev_mode=False):",
                "    app = DashboardApp(data_root, dev_mode=dev_mode)",
                "    app.register(PipelineRegistration('alpha', 'Alpha',",
                "        lambda data_root, dev_mode: _make('alpha', data_root, dev_mode)))",
                "    app.register(PipelineRegistration('beta', 'Beta',",
                "        lambda data_root, dev_mode: _make('beta', data_root, dev_mode)))",
                "    return app",
                "",
            ]
        ),
        encoding="utf-8",
    )
    repo_root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        [
            str(tmp_path),
            str(repo_root / "src"),
            env.get("PYTHONPATH", ""),
        ]
    ).rstrip(os.pathsep)
    data_root = tmp_path / "data"
    base = [
        sys.executable,
        "-m",
        "eco_pipeline.cli",
        "--app",
        "subproc_dashboard_app:build_app",
        "--data-root",
        str(data_root),
    ]
    missing = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        [*base, "config", "set", "label=x"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
        cwd=tmp_path,
    )
    assert missing.returncode == 1
    assert "--pipeline is required" in missing.stderr
    selected = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        [*base, "--pipeline", "alpha", "config", "set", "label=from-cli"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
        cwd=tmp_path,
    )
    assert selected.returncode == 0, selected.stderr
    ran = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        [*base, "--pipeline", "alpha", "run", "report"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
        cwd=tmp_path,
    )
    assert ran.returncode == 0, ran.stderr
    assert (data_root / "output" / "alpha.txt").read_text(encoding="utf-8") == "from-cli"
    assert (data_root / "pipelines" / "alpha" / "config" / "pipeline_config.sqlite").is_file()
    assert not (data_root / "pipelines" / "beta").exists()
