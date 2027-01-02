"""v0.4.1 patch fixes: coercion, lazy probes, dev publish, discovery, dashboard."""

from __future__ import annotations

import http.client
import json
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pytest
from fake_github import FakeGitHub

from eco_pipeline import (
    ConfigError,
    ConfigField,
    DashboardApp,
    DashboardContext,
    DashboardTab,
    FilterBar,
    GoogleSheetTab,
    ImageCard,
    ImageGallery,
    Pipeline,
    PipelineRegistration,
    SiteConfig,
    Step,
    Workflow,
)
from eco_pipeline.config import coerce_config_value
from eco_pipeline.dashboard.html_render import render_block, render_blocks
from eco_pipeline.dashboard.server import make_server
from eco_pipeline.dashboard.state import spawn_run_process
from eco_pipeline.dashboard.views_engine import render_data, render_live_panel
from eco_pipeline.interfaces import CSVFile, FieldSpec
from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter
from eco_pipeline.sqlite_release.exceptions import DevModeError, DirtyGitRepoError
from eco_pipeline.steps import archive_media, load_standard_tables, stage_raw
from tests.fakes import (
    FakeProvider,
    FakeSyncRunner,
    ManualClock,
)


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(  # noqa: S603 - test-local git, fixed args
        ["git", *args],  # noqa: S607 - test-local git binary
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout.strip()


def _git_repo(path: Path, *, dirty: bool = False) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    (path / "note.txt").write_text("base\n", encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", "base")
    if dirty:
        (path / "note.txt").write_text("dirty\n", encoding="utf-8")
    return path


def _write_sqlite(path: Path, script: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.executescript(script)
        conn.commit()
    finally:
        conn.close()


def _read_sqlite(path: Path) -> list[str]:
    conn = sqlite3.connect(str(path))
    try:
        return [row[0] for row in conn.execute("SELECT v FROM t ORDER BY v")]
    finally:
        conn.close()


class _Client:
    def __init__(self, server: Any) -> None:
        self.host = str(server.server_address[0])
        self.port = int(server.server_address[1])
        self.origin = f"http://{self.host}:{self.port}"

    def get(self, path: str) -> tuple[int, str]:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        try:
            conn.request("GET", path)
            response = conn.getresponse()
            body = response.read().decode("utf-8", errors="replace")
            return response.status, body
        finally:
            conn.close()

    def get_bytes(self, path: str) -> tuple[int, bytes]:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        try:
            conn.request("GET", path)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def post(self, path: str, data: Any) -> int:
        body = urlencode(data, doseq=True).encode("utf-8")
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        try:
            conn.request(
                "POST",
                path,
                body=body,
                headers={
                    "Content-Type": "application/x-www-form-urlencoded",
                    "Origin": self.origin,
                },
            )
            response = conn.getresponse()
            response.read()
            return int(response.status)
        finally:
            conn.close()


@contextmanager
def _serve(app: DashboardApp, *, spawner: Any = None) -> Any:
    server = make_server(
        app,
        "127.0.0.1",
        0,
        app_spec="fixture_app:build_app",
        spawner=spawner or (lambda args: None),
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield _Client(server)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _site() -> SiteConfig:
    return SiteConfig(org_name="Demo Org", client_repo="demo/org-data")


def _pipeline(tmp_path: Path, *, dev_mode: bool = False, **kwargs: Any) -> Pipeline:
    pipe = Pipeline(tmp_path / "data", dev_mode=dev_mode, pipeline_id="demo", **kwargs)
    pipe.register_site_config(_site())
    return pipe


# -- 1. config coercion ---------------------------------------------------------


def test_blank_optional_numeric_date_coerces_to_none_and_required_fails():
    for kind, default in (
        ("int", None),
        ("int", 7),
        ("float", None),
        ("float", 1.5),
        ("date", None),
        ("date", "2026-01-01"),
    ):
        field = ConfigField("value", kind, default=default, required=False)
        for blank in ("", "   "):
            assert coerce_config_value(field, blank) is None
    for kind in ("int", "float", "date"):
        field = ConfigField("value", kind, required=True)
        with pytest.raises(ConfigError):
            coerce_config_value(field, "")
        with pytest.raises(ConfigError):
            coerce_config_value(field, "  ")


def test_dashboard_blank_optional_workflow_and_config_forms_succeed(tmp_path):
    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = Pipeline(data_root, dev_mode=dev_mode, pipeline_id="demo")
        pipe.register_site_config(_site())
        step = Step(
            "work",
            {},
            {},
            lambda config: None,
            config={
                "count": ConfigField("count", "int", default=1),
                "ratio": ConfigField("ratio", "float", default=1.5),
                "when": ConfigField("when", "date", default="2026-01-01"),
            },
        )
        pipe.register_workflow(Workflow("wf", [step]))
        return pipe

    app = DashboardApp(tmp_path / "data", dev_mode=True)
    app.register(PipelineRegistration("demo", "Demo", factory, default=True))
    spawned: list[list[str]] = []
    with _serve(app, spawner=lambda args: spawned.append(args)) as client:
        status = client.post(
            "/p/demo/workflows/wf/run",
            [("count", ""), ("ratio", ""), ("when", "")],
        )
        assert status == 200
        assert len(spawned) == 1
        assert (
            client.post(
                "/p/demo/config",
                [("count", ""), ("ratio", ""), ("when", "")],
            )
            == 200
        )


# -- 2/3. lazy adapter, clean-tree deferral, dev publish ------------------------


def test_lazy_adapter_connects_only_on_real_io_and_dev_publish_is_noop(tmp_path):
    fake = FakeGitHub().start()
    code_repo = _git_repo(tmp_path / "code")
    try:
        adapter = SQLiteReleaseAdapter.lazy_connect(
            tmp_path / "data" / "probe.sqlite",
            "o/r",
            "probe",
            github_token="tok",  # noqa: S106 - fake credential
            code_repo_path=code_repo,
            create_if_missing=True,
            api_base=fake.api_base,
        )
        assert fake.calls == []
        assert not adapter.db_path.exists()
        with adapter.read_path(sync=False) as path:
            assert path == adapter.db_path
            assert not path.exists()
        assert fake.calls == []

        with adapter.read_path(sync=True) as path:
            assert path.exists()
        assert fake.calls
    finally:
        fake.stop()

    dev = SQLiteReleaseAdapter.lazy_connect(
        tmp_path / "dev" / "probe.sqlite",
        "o/r",
        "probe",
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=code_repo,
        dev_mode=True,
        create_if_missing=True,
        api_base="http://127.0.0.1:1",
    )
    assert dev.publish() is None
    with pytest.raises(DevModeError):
        dev.save()


def test_dirty_tree_registration_and_read_only_dashboard_do_not_network(tmp_path, monkeypatch):
    code_repo = _git_repo(tmp_path / "dirty", dirty=True)
    monkeypatch.setattr(
        SQLiteReleaseAdapter,
        "_client",
        lambda self: (_ for _ in ()).throw(AssertionError("read-only probe hit network")),
    )

    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = Pipeline(data_root, dev_mode=dev_mode, pipeline_id="demo")
        pipe.register_site_config(_site())
        db = pipe.register_database(
            "records",
            db_id="probe",
            publish_to_github=True,
            github_repo="demo/org-data",
            github_token="tok",  # noqa: S106 - fake credential
            code_repo_path=code_repo,
        )
        db.register_tableset("field").register_table(
            "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
        )
        return pipe

    app = DashboardApp(tmp_path / "data", dev_mode=False)
    app.register(PipelineRegistration("demo", "Demo", factory, default=True))
    with _serve(app) as client:
        assert client.get("/p/demo/workflows")[0] == 200
        assert client.get("/p/demo/health")[0] == 200
    assert not (tmp_path / "data" / "db" / "probe.sqlite").exists()
    assert not (tmp_path / "data" / "db").exists()

    # Write/publish paths still enforce clean-tree (direct adapter guard).
    with (
        pytest.raises(DirtyGitRepoError),
        SQLiteReleaseAdapter(
            db_path=tmp_path / "x" / "probe.sqlite",
            github_repo="o/r",
            db_id="probe",
            github_token="tok",  # noqa: S106 - fake credential
            code_repo_path=code_repo,
            api_base="http://127.0.0.1:1",
        ).write_path(),
    ):
        pass


def test_dev_workflow_does_not_publish_database(tmp_path):
    published: list[str] = []
    written: list[Path] = []

    class _Adapter:
        def __init__(self, path: Path) -> None:
            self.path = path

        @contextmanager
        def read_path(self, sync: bool = True):
            del sync
            yield self.path

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            del defer_publish
            written.append(self.path)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            yield self.path

        def publish(self) -> None:
            published.append(self.path.name)

    class _Factory:
        def __init__(self) -> None:
            self.handles: dict[str, _Adapter] = {}

        def __call__(self, db_id: str) -> _Adapter:
            if db_id not in self.handles:
                self.handles[db_id] = _Adapter(tmp_path / "dev" / f"{db_id}.sqlite")
            return self.handles[db_id]

        def exists(self, db_id: str) -> bool:
            return (tmp_path / "dev" / f"{db_id}.sqlite").exists()

        def remote_exists(self, db_id: str) -> bool:
            return False

    pipe = _pipeline(
        tmp_path,
        dev_mode=True,
        release_adapter_factory=_Factory(),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db = pipe.register_database("records", db_id="primary")
    table = db.register_tableset("field").register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    step = Step(
        "write",
        {},
        {"items": table},
        lambda items: {"rows": items.replace_rows([{"id": "A"}])},
    )
    pipe.register_workflow(Workflow("wf", [step]))
    result = pipe.run_workflow("wf")
    assert result["status"] == "completed"
    assert published == []
    assert written


# -- 4. discovery topology ------------------------------------------------------


def test_stage_raw_filters_frozen_only_and_media_index_lineage(tmp_path):
    pipe = _pipeline(tmp_path, dev_mode=True)
    folder = pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "unused"),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    db = pipe.register_database("records", db_id="records")
    table = db.register_tableset("field").register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    frozen_source = table.register_data_source(
        version="frozen-v1",
        source=CSVFile(folder, "frozen.csv"),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [{"id": row["__source_pk__"]} for row in rows],
        frozen=True,
    )
    live_source = table.register_data_source(
        version="live-v2",
        source=CSVFile(folder, "live.csv"),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [{"id": row["__source_pk__"]} for row in rows],
        frozen=False,
    )
    del frozen_source, live_source
    frozen_step = stage_raw("frozen", tables=[table], frozen_only=True)
    live_step = stage_raw("live", tables=[table], frozen_only=False)
    assert [asset.asset_id for asset in frozen_step.inputs.values()] == [
        folder.file("frozen.csv").asset_id
    ]
    assert [asset.asset_id for asset in live_step.inputs.values()] == [
        folder.file("live.csv").asset_id
    ]
    derived = next(iter(frozen_step.inputs.values()))
    assert "gdrive-dev" in str(derived.resolve())

    archive_step = archive_media(
        "archive",
        database=db,
        media_archive=pipe.register_media_archive("media"),
    )
    assert archive_step.inputs["media_index"].name == "media_index"
    load_step = load_standard_tables("load", database=db, tables=[table])
    assert load_step.outputs["media_index"].name == "media_index"


def test_describe_master_topology_has_steps_views_and_sinks(tmp_path):
    pipe = _pipeline(tmp_path)
    db = pipe.register_database("records", db_id="records")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", nullable=False, pk=True)])
    ts.register_view("v_items", "SELECT id FROM items")
    sheet = GoogleSheetTab(object(), "sheet-123", "Summary")  # type: ignore[arg-type]
    archive = pipe.register_media_archive("media")
    step = Step(
        "publish",
        {"items": table},
        {"sheet": sheet, "media": archive},
        lambda items, sheet, media: None,
    )
    pipe.register_workflow(Workflow("wf", [step]))
    markdown = pipe.describe()
    assert "View: v_items" in markdown
    assert "Step: publish" in markdown
    assert "Google Sheet: Summary" in markdown
    assert "Media archive: media" in markdown
    assert "-->|wf|" in markdown
    inventory = markdown.split("### Databases & tables", 1)[1].split("### Media archives", 1)[0]
    assert "v_items" in inventory and "view" in inventory


# -- 5. dashboard observability --------------------------------------------------


def test_live_panel_formats_structured_log_data_and_idle_polling(tmp_path):
    pipe = _pipeline(tmp_path)
    logs = pipe.log.logs_dir
    records = [
        {
            "ts": "t1",
            "level": "INFO",
            "code": "span_start",
            "message": "",
            "data": {"step": "load", "span": "load"},
        },
        {
            "ts": "t2",
            "level": "INFO",
            "code": "span_end",
            "message": "",
            "data": {
                "step": "load",
                "metrics": {"rows": 2},
                "duration_s": 1.23456,
            },
        },
        {
            "ts": "t3",
            "level": "ERROR",
            "code": "span_error",
            "message": "",
            "data": {"step": "broken", "exc_type": "ValueError", "exc": "boom"},
        },
    ]
    (logs / "run.jsonl").write_text(
        "\n".join(json.dumps(record) for record in records), encoding="utf-8"
    )
    ctx = DashboardContext(pipe, dev_mode=False)
    busy = render_live_panel(ctx, pipeline_id="demo", lock_meta={"workflow": "wf"})
    assert 'hx-trigger="every 2s"' in busy
    assert "step=load" in busy
    assert "metrics=rows=2" in busy
    assert "duration=1.235s" in busy
    assert "ValueError: boom" in busy
    idle = render_live_panel(ctx, pipeline_id="demo", lock_meta=None)
    assert 'hx-trigger="every 15s"' in idle


def test_spawn_run_process_captures_stderr_and_starts_reaper(tmp_path, monkeypatch):
    import eco_pipeline.dashboard.state as state_mod

    captured: dict[str, Any] = {}
    waited = threading.Event()

    class _FakeProc:
        pid = 4321

        def wait(self) -> int:
            waited.set()
            return 0

    def _fake_popen(args: Any, **kwargs: Any) -> _FakeProc:
        captured["args"] = args
        captured["kwargs"] = kwargs
        return _FakeProc()

    monkeypatch.setattr(state_mod.subprocess, "Popen", _fake_popen)
    proc = spawn_run_process(["cmd"], logs_dir=tmp_path / "logs")
    assert proc.pid == 4321
    assert waited.wait(timeout=2), "reaper thread never called wait()"
    assert captured["kwargs"]["stderr"] is not subprocess.DEVNULL
    assert (tmp_path / "logs").is_dir()

    monkeypatch.undo()
    real_logs = tmp_path / "real-logs"
    child = spawn_run_process(
        [sys.executable, "-c", "import sys; sys.stderr.write('child-boom')"],
        logs_dir=real_logs,
    )
    child.wait(timeout=10)
    deadline = time.monotonic() + 2
    stderr_path = real_logs / "runner-stderr.log"
    while time.monotonic() < deadline:
        if stderr_path.is_file() and "child-boom" in stderr_path.read_text(encoding="utf-8"):
            break
        time.sleep(0.02)
    assert "child-boom" in stderr_path.read_text(encoding="utf-8")


# -- 6. Tables & Files discovery -------------------------------------------------


def test_tables_files_downloads_scope_dedupe_manifest_temp_and_cap(tmp_path):
    pipe = _pipeline(tmp_path)
    data_root = tmp_path / "data"
    input_dir = pipe.local_dir("input_files")
    out_root = pipe.local_dir("output")
    out_nested = pipe.local_dir("output/nested")
    (data_root / "input_files").mkdir(parents=True, exist_ok=True)
    (data_root / "input_files" / "ignored.txt").write_text("x", encoding="utf-8")
    (data_root / "output" / "nested").mkdir(parents=True, exist_ok=True)
    (data_root / "output" / "a.txt").write_text("a", encoding="utf-8")
    (data_root / "output" / ".keep_manifest.json").write_text("{}", encoding="utf-8")
    (data_root / "output" / ".hidden.tmp").write_text("tmp", encoding="utf-8")
    (data_root / "output" / "nested" / "b.txt").write_text("b", encoding="utf-8")
    pipe.register_workflow(
        Workflow(
            "files",
            [
                Step(
                    "files",
                    {"input_dir": input_dir},
                    {"out_root": out_root, "out_nested": out_nested},
                    lambda input_dir, out_root, out_nested: None,
                )
            ],
        )
    )
    ctx = DashboardContext(pipe, dev_mode=False)
    # Explicit list_downloads still supports inputs.
    assert [item.rel_path for item in ctx.list_downloads(input_dir.asset_id)] == ["ignored.txt"]
    html = render_data(ctx, pipeline_id="demo", lock_meta=None, query={})
    assert "a.txt" in html and "nested/b.txt" in html
    assert html.count("nested/b.txt") == 1
    assert "ignored.txt" not in html
    assert ".keep_manifest.json" not in html
    assert ".hidden.tmp" not in html

    cap_dir = tmp_path / "data" / "many"
    cap_dir.mkdir(parents=True, exist_ok=True)
    for index in range(205):
        (cap_dir / f"f{index:03d}.txt").write_text("x", encoding="utf-8")
    cap_asset = pipe.local_dir("many")
    pipe.register_workflow(
        Workflow("many", [Step("many", {}, {"many": cap_asset}, lambda many: None)])
    )
    assert len(ctx.list_downloads(cap_asset.asset_id)) == 200


def test_tables_files_counts_pagination_and_schema_drawers(tmp_path):
    pipe = _pipeline(tmp_path)
    db_path = tmp_path / "data" / "db" / "primary.sqlite"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
        conn.executemany(
            "INSERT INTO items VALUES (?, ?)",
            [(index, f"v{index}") for index in range(250)],
        )
        conn.execute("CREATE VIEW v_items AS SELECT id, val FROM items")
        conn.execute("CREATE TABLE batches (batch_id INTEGER PRIMARY KEY, kind TEXT, ok INTEGER)")
        conn.commit()
    finally:
        conn.close()
    pipe.register_database("primary", db_id="primary")
    ctx = DashboardContext(pipe, dev_mode=False)
    first = render_data(
        ctx,
        pipeline_id="demo",
        lock_meta=None,
        query={"db": ["primary"], "table": ["items"]},
    )
    assert "200 row(s) shown of 250 (limit 200, offset 0)" in first
    assert "offset=200" in first
    second = render_data(
        ctx,
        pipeline_id="demo",
        lock_meta=None,
        query={"db": ["primary"], "table": ["items"], "offset": ["200"]},
    )
    assert "50 row(s) shown of 250 (limit 200, offset 200)" in second
    assert "offset=0" in second

    view = render_data(
        ctx,
        pipeline_id="demo",
        lock_meta=None,
        query={"db": ["primary"], "table": ["v_items"]},
    )
    assert "SELECT id, val FROM items" in view
    assert "<code>id</code>" in view and "<code>val</code>" in view
    system = render_data(
        ctx,
        pipeline_id="demo",
        lock_meta=None,
        query={"db": ["primary"], "table": ["batches"]},
    )
    assert "CREATE TABLE batches" in system


def test_tables_files_surfaces_google_sheet_preview_and_prod_link(tmp_path):
    def build(dev: bool) -> tuple[Pipeline, GoogleSheetTab, Path]:
        pipe = Pipeline(tmp_path / ("dev" if dev else "prod"), dev_mode=dev, pipeline_id="demo")
        pipe.register_site_config(_site())
        folder = pipe.register_cloud_folder(
            FakeProvider(FakeSyncRunner(), "unused"),
            "gdrive",
            "prod",
            dev_remote_id="dev",
        )
        tab = GoogleSheetTab(object(), "sheet-123", "Summary")  # type: ignore[arg-type]
        pipe.register_workflow(
            Workflow("sheet", [Step("write_sheet", {}, {"sheet": tab}, lambda sheet: None)])
        )
        preview = folder.local_dir / "output" / "_sheets_preview" / "Summary.csv"
        if dev:
            preview.parent.mkdir(parents=True, exist_ok=True)
            preview.write_text("a,b\n1,2\n", encoding="utf-8")
        return pipe, tab, preview

    dev_pipe, dev_tab, _preview = build(True)
    dev_ctx = DashboardContext(dev_pipe, dev_mode=True)
    dev_html = render_data(dev_ctx, pipeline_id="demo", lock_meta=None, query={})
    assert "Summary" in dev_html and "preview CSV" in dev_html
    downloads = dev_ctx.list_downloads(dev_tab.asset_id)
    assert [item.rel_path for item in downloads] == ["Summary.csv"]

    prod_pipe, prod_tab, _ = build(False)
    prod_ctx = DashboardContext(prod_pipe, dev_mode=False)
    prod_html = render_data(prod_ctx, pipeline_id="demo", lock_meta=None, query={})
    sheets_prefix = "https://docs.google.com/" + "spreadsheets/d/"
    assert f"{sheets_prefix}sheet-123/edit" in prod_html
    assert "preview CSV" not in prod_html
    assert prod_ctx.list_downloads(prod_tab.asset_id) == []


# -- 7. query params & FilterBar -------------------------------------------------


def test_filter_bar_and_query_param_rendering(tmp_path):
    pipe = Pipeline(tmp_path / "data")
    pipe.register_site_config(_site())
    ctx = DashboardContext(
        pipe,
        dev_mode=False,
        query={"survey_year": ["2026"], "active": ["true"]},
        query_string="survey_year=2026&active=true",
    )
    assert ctx.query_param("survey_year") == "2026"
    assert ctx.query_param("missing", "fallback") == "fallback"
    assert ctx.query == {"survey_year": ("2026",), "active": ("true",)}
    assert ctx.query_string == "survey_year=2026&active=true"
    filter_bar = FilterBar(
        title="Filters",
        fields=(
            ConfigField("survey_year", "int", default=None),
            ConfigField("active", "bool", default=False),
        ),
        submit_label="Apply",
    )
    html = render_block(filter_bar, ctx, pipeline_id="demo", tab_id="overview")
    assert 'method="get"' in html and 'action="/p/demo/tabs/overview"' in html
    assert 'name="survey_year" value="2026"' in html
    assert "checked" in html
    assert "Apply" in html
    assert render_block(filter_bar, ctx, pipeline_id="demo", tab_id=None) == ""
    with pytest.raises(ValueError, match="title"):
        FilterBar(title=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="submit_label"):
        FilterBar(submit_label=" ")
    blocks = (ImageCard("chart", "Chart"),)
    gallery_html = render_blocks(
        (ImageGallery(blocks),),
        ctx,
        pipeline_id="demo",
        tab_id="overview",
    )
    assert "?survey_year=2026&amp;active=true" in gallery_html


def test_dashboard_query_params_reach_custom_tab_and_image_provider(tmp_path):
    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = Pipeline(data_root, dev_mode=dev_mode, pipeline_id="demo")
        pipe.register_site_config(_site())

        def render(ctx: DashboardContext) -> tuple[Any, ...]:
            return (
                FilterBar(
                    fields=(ConfigField("survey_year", "int", default=None),),
                    title="Year",
                ),
                ImageGallery([ImageCard("chart", "Chart")]),
            )

        pipe.register_dashboard_tab(
            DashboardTab(
                "overview",
                "Overview",
                render,
                image_providers={
                    "chart": lambda ctx: (ctx.query_param("survey_year") or "none").encode()
                },
                default=True,
            )
        )
        return pipe

    app = DashboardApp(tmp_path / "data", dev_mode=False)
    app.register(PipelineRegistration("demo", "Demo", factory, default=True))
    with _serve(app) as client:
        status, body = client.get("/p/demo/tabs/overview?survey_year=2026")
        assert status == 200
        assert 'value="2026"' in body
        assert "/p/demo/images/overview/chart?survey_year=2026" in body
        status, payload = client.get_bytes("/p/demo/images/overview/chart?survey_year=2026")
        assert status == 200 and payload == b"2026"
        status, payload = client.get_bytes("/p/demo/images/overview/chart")
        assert status == 200 and payload == b"none"


def test_tables_files_google_sheet_preview_download_route(tmp_path):
    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = Pipeline(data_root, dev_mode=dev_mode, pipeline_id="demo")
        pipe.register_site_config(_site())
        folder = pipe.register_cloud_folder(
            FakeProvider(FakeSyncRunner(), "unused"),
            "gdrive",
            "prod",
            dev_remote_id="dev",
        )
        tab = GoogleSheetTab(object(), "sheet-123", "Summary")  # type: ignore[arg-type]
        preview = folder.local_dir / "output" / "_sheets_preview" / "Summary.csv"
        preview.parent.mkdir(parents=True, exist_ok=True)
        preview.write_text("a,b\n1,2\n", encoding="utf-8")
        pipe.register_workflow(
            Workflow("sheet", [Step("write_sheet", {}, {"sheet": tab}, lambda sheet: None)])
        )
        return pipe

    app = DashboardApp(tmp_path / "data", dev_mode=True)
    app.register(PipelineRegistration("demo", "Demo", factory, default=True))
    with _serve(app) as client:
        q = urlencode({"root": "gsheet:sheet-123/Summary", "path": "Summary.csv"})
        status, payload = client.get_bytes(f"/p/demo/files/download?{q}")
        assert status == 200
        assert payload == b"a,b\n1,2\n"
        status, _ = client.get_bytes(
            f"/p/demo/files/download?{urlencode({'root': 'gsheet:sheet-123/Summary', 'path': 'x'})}"
        )
        assert status == 404
