"""Dashboard UIBlock kit, Markdown renderer, context and state helper tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from eco_pipeline import (
    ActionForm,
    ActionOutcome,
    Callout,
    ConfigField,
    DashboardContext,
    DashboardTab,
    DataTable,
    DownloadItem,
    ExternalLinkBar,
    FileDownloadList,
    ImageCard,
    ImageGallery,
    MarkdownBlock,
    Metric,
    MetricGrid,
    Pipeline,
    RawHTML,
    Section,
    SiteConfig,
    Step,
    Workflow,
    WorkflowActionBar,
    WorkflowShortcut,
)
from eco_pipeline.dashboard.blocks import CopyableText
from eco_pipeline.dashboard.html_render import (
    esc,
    render_block,
    render_blocks,
    render_config_field,
    render_error_page,
)
from eco_pipeline.dashboard.markdown_render import render_markdown
from eco_pipeline.dashboard.state import (
    lock_summary,
    mode_cookie_header,
    mode_cookie_name,
    parse_cookie_header,
    probe_pipeline_lock,
    read_log_records,
    request_dev_mode,
)
from eco_pipeline.dashboard.views_engine import (
    render_data,
    render_health,
    render_live_panel,
    render_topology,
    render_workflows,
)
from eco_pipeline.lock import PipelineLock


def _pipe(tmp_path: Path, *, pipeline_id: str = "demo", dev_mode: bool = False) -> Pipeline:
    pipe = Pipeline(tmp_path / "data", dev_mode=dev_mode, pipeline_id=pipeline_id)
    pipe.register_site_config(
        SiteConfig(
            org_name="Demo <Org>",
            client_repo="demo/org-data",
            pipeline_title="Demo <Title>",
            rules={"limit": 2},
        )
    )
    return pipe


def test_markdown_renderer_gfm_mermaid_and_escaping():
    rendered = render_markdown(
        "# Heading\n\n| a | b |\n| - | - |\n| 1 | 2 |\n\n"
        "```mermaid\nflowchart LR\nA-->B\n```\n\n"
        "```python\nprint('x')\n```\n\n"
        "<script>alert(1)</script>\n"
    )
    assert "<h1>Heading</h1>" in rendered
    assert "<table>" in rendered and "<td>1</td>" in rendered
    assert '<div class="mermaid-diagram"><pre class="mermaid">' in rendered
    assert "A--&gt;B" in rendered
    assert '<pre><code class="language-python">' in rendered
    assert "<script>" not in rendered
    assert "&lt;script&gt;" in rendered
    assert render_markdown("") == ""
    links = render_markdown("[Docs](https://example.test/x) and a<br>b")
    assert 'href="https://example.test/x"' in links
    assert 'target="_blank"' in links and 'rel="noopener noreferrer"' in links
    assert "a<br>b" in links and "&lt;br&gt;" not in links


def test_ui_block_validation_and_conversion():
    with pytest.raises(ValueError, match="tone"):
        Metric("x", "1", tone="bad")
    with pytest.raises(ValueError, match="kind"):
        Callout("bad", "title")
    with pytest.raises(ValueError, match="workflow"):
        WorkflowShortcut("", "label")
    with pytest.raises(ValueError, match="label"):
        WorkflowShortcut("wf", "")
    with pytest.raises(ValueError, match="style"):
        WorkflowShortcut("wf", "label", style="bad")
    with pytest.raises(ValueError, match="mapping"):
        WorkflowShortcut("wf", "label", overrides="nope")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="action_id"):
        ActionForm("Bad Id", "Title")
    with pytest.raises(ValueError, match="title"):
        ActionForm("ok", " ")
    with pytest.raises(ValueError, match="require_lock"):
        ActionForm("ok", "Title", require_lock="yes")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="message"):
        ActionOutcome(message=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="refresh"):
        ActionOutcome(refresh="yes")  # type: ignore[arg-type]

    bar = WorkflowActionBar([WorkflowShortcut("wf", "Run", overrides={"x": 1})])
    assert isinstance(bar.shortcuts, tuple)
    table = DataTable(["a"], [[1], (2,)], empty_message="none")
    assert table.rows == ((1,), (2,))
    mapping_table = DataTable(["a", "b"], [{"b": 2, "a": 1}, {"a": 3}])
    assert mapping_table.rows == ((1, 2), (3, None))
    section = Section("S", [Callout("info", "T")], collapsible=True)
    assert isinstance(section.blocks, tuple)
    outcome = ActionOutcome(blocks=[Callout("ok", "Done")])  # type: ignore[arg-type]
    assert isinstance(outcome.blocks, tuple)
    links = ExternalLinkBar([("https://example.test", "Docs")])
    assert links.links == (("https://example.test", "Docs"),)


def test_dashboard_tab_validation_and_pipeline_registration(tmp_path):
    def render(ctx: object) -> tuple[object, ...]:
        del ctx
        return ()

    with pytest.raises(ValueError, match="tab_id"):
        DashboardTab("Bad Id", "T", render)
    with pytest.raises(ValueError, match="title"):
        DashboardTab("ok", " ", render)
    with pytest.raises(ValueError, match="render_fn"):
        DashboardTab("ok", "T", "nope")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="mapping"):
        DashboardTab("ok", "T", render, image_providers="x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="mapping"):
        DashboardTab("ok", "T", render, action_handlers="x")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="providers"):
        DashboardTab("ok", "T", render, image_providers={"x": "bad"})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="handlers"):
        DashboardTab("ok", "T", render, action_handlers={"x": "bad"})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="bool"):
        DashboardTab("ok", "T", render, default="yes")  # type: ignore[arg-type]

    pipe = _pipe(tmp_path)
    with pytest.raises(ValueError, match="DashboardTab"):
        pipe.register_dashboard_tab(object())
    first = pipe.register_dashboard_tab(DashboardTab("one", "One", render, default=True))
    assert pipe.dashboard_tab("one") is first
    assert pipe.dashboard_tabs == {"one": first}
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_dashboard_tab(DashboardTab("one", "One", render))
    with pytest.raises(ValueError, match="at most one default"):
        pipe.register_dashboard_tab(DashboardTab("two", "Two", render, default=True))
    with pytest.raises(ValueError, match="unknown dashboard tab"):
        pipe.dashboard_tab("missing")


def test_render_config_field_all_types_and_render_blocks(tmp_path):
    pipe = _pipe(tmp_path)
    ctx = DashboardContext(pipe, dev_mode=False)
    required_html = render_config_field(
        ConfigField("name", "str", required=True, description="help"), "x"
    )
    assert "required" in required_html
    assert "help" in render_config_field(ConfigField("name", "str", description="help"), "x")
    prefixed = render_config_field(ConfigField("name", "str"), "x", dom_id="wf-demo-name")
    assert 'id="wf-demo-name"' in prefixed
    assert 'for="wf-demo-name"' in prefixed
    assert 'name="name"' in prefixed
    assert 'type="number"' in render_config_field(ConfigField("n", "int"), 3)
    assert 'step="any"' in render_config_field(ConfigField("f", "float"), 1.5)
    assert 'type="date"' in render_config_field(ConfigField("d", "date"), "2026-01-01")
    assert 'type="checkbox"' in render_config_field(ConfigField("b", "bool"), True)
    select = render_config_field(ConfigField("c", "str", choices=("a", "b")), "b")
    assert "<select" in select and "selected>b<" in select
    assert render_config_field(ConfigField("l", "str_list"), ("a", "b")).find("a, b") != -1

    blocks = (
        WorkflowActionBar(
            [
                WorkflowShortcut("wf", "Run <now>", overrides={"k": "<v>"}),
                WorkflowShortcut("wf2", "Run", style="secondary"),
            ]
        ),
        MetricGrid([Metric("M", "<1>", subtitle="sub", tone="warn")]),
        ImageGallery([ImageCard("img", "Chart", caption="cap", alt="alt", full_width=True)]),
        MarkdownBlock("**bold**"),
        DataTable(["col"], [["<cell>"]], empty_message="empty"),
        DataTable(["col"], [], empty_message="empty"),
        CopyableText("Copy", "text<"),
        FileDownloadList([DownloadItem("local_file:output/a b.txt", "a b.txt", "A", "desc")]),
        ExternalLinkBar([("https://example.test/a", "ok"), ("javascript:alert(1)", "bad")]),
        Callout("warn", "Title", "line1\nline2"),
        Section(
            "Group",
            [Callout("ok", "Inner")],
            collapsible=True,
            open_by_default=False,
        ),
        Section("Plain", [RawHTML("<span>trusted</span>")]),
        ActionForm("act", "Act", [ConfigField("note", "str", required=True)]),
    )
    html = render_blocks(blocks, ctx, pipeline_id="demo", tab_id="tab", lock_meta={"workflow": "w"})
    assert "Run &lt;now&gt;" in html
    assert 'name="k" value="&lt;v&gt;"' in html
    assert "disabled" in html
    assert "&lt;1&gt;" in html
    assert "sub" in html
    assert "/p/demo/images/tab/img" in html and "full-width" in html
    assert "eco-image-download" in html and "download=" in html
    assert "<strong>bold</strong>" in html
    assert "&lt;cell&gt;" in html
    assert "empty" in html
    assert 'data-copy="text&lt;"' in html
    assert "/p/demo/files/download?root=local_file%3Aoutput%2Fa%20b.txt" in html
    assert "https://example.test/a" in html
    assert "javascript:alert(1)" not in html and 'href="#"' in html
    assert "<br>" in html
    assert "<details" in html and " open" not in html.split("<details", 1)[1].split(">", 1)[0]
    assert "<span>trusted</span>" in html
    assert "/p/demo/tabs/tab/action/act" in html

    # Production action form carries confirmation; busy lock disables it.
    prod_form = render_block(
        ActionForm("act", "Act", [ConfigField("note", "str")]),
        ctx,
        pipeline_id="demo",
        tab_id="tab",
        lock_meta={"workflow": "w"},
        dev_mode=False,
    )
    assert "data-confirm" in prod_form and "disabled" in prod_form
    no_lock_form = render_block(
        ActionForm("act", "Act", [ConfigField("note", "str")], require_lock=False),
        ctx,
        pipeline_id="demo",
        tab_id="tab",
        lock_meta={"workflow": "w"},
    )
    assert "disabled" not in no_lock_form
    assert render_block(ActionForm("act", "Act", []), ctx, pipeline_id="demo", tab_id=None) == ""
    assert (
        render_block(
            ImageGallery([ImageCard("img", "T")]),
            ctx,
            pipeline_id="demo",
            tab_id=None,
        )
        == '<div class="eco-images"></div>'
    )
    with pytest.raises(TypeError, match="unsupported UIBlock"):
        render_block(SimpleNamespace(), ctx, pipeline_id="demo")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="sequence"):
        render_blocks("not blocks", ctx, pipeline_id="demo")  # type: ignore[arg-type]
    assert "Error 404" in render_error_page(404, "<missing>")
    assert "&lt;missing&gt;" in render_error_page(404, "<missing>")
    assert esc(None) == ""


def test_dashboard_context_database_and_downloads(tmp_path):
    pipe = _pipe(tmp_path)
    data_root = tmp_path / "data"
    db_prod = data_root / "db" / "primary.sqlite"
    db_prod.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_prod))
    conn.execute("CREATE TABLE t (v TEXT)")
    conn.execute("INSERT INTO t VALUES ('hello')")
    conn.commit()
    conn.close()
    pipe.register_database("primary", db_id="primary")
    file_asset = pipe.local_file("out/a.txt")
    dir_asset = pipe.local_dir("out")
    (data_root / "out").mkdir(parents=True, exist_ok=True)
    (data_root / "out" / "a.txt").write_text("file-body", encoding="utf-8")
    (data_root / "out" / "sub").mkdir()
    (data_root / "out" / "sub" / "b.txt").write_text("b", encoding="utf-8")
    pipe.register_workflow(
        Workflow("files", [Step("files", {}, {"f": file_asset, "d": dir_asset}, lambda f, d: None)])
    )
    ctx = DashboardContext(pipe, dev_mode=False)
    assert ctx.pipeline is pipe
    assert ctx.dev_mode is False
    assert ctx.site_config.org_name == "Demo <Org>"
    assert ctx.database_path("primary") == db_prod
    ro = ctx.open_database_ro("primary")
    try:
        assert ro.execute("SELECT v FROM t").fetchone()[0] == "hello"
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("INSERT INTO t VALUES ('x')")
    finally:
        ro.close()
    downloads = ctx.list_downloads(file_asset.asset_id)
    assert [item.rel_path for item in downloads] == ["a.txt"]
    dir_downloads = ctx.list_downloads(dir_asset.asset_id)
    assert [item.rel_path for item in dir_downloads] == ["a.txt", "sub/b.txt"]
    assert ctx.list_downloads("missing") == []

    dev_pipe = _pipe(tmp_path, dev_mode=True)
    dev_pipe.register_database("primary", db_id="primary")
    dev_ctx = DashboardContext(dev_pipe, dev_mode=True)
    assert (
        dev_ctx.database_path("primary") == data_root / "db" / ".dev_sandbox" / "primary.dev.sqlite"
    )
    assert ctx.list_downloads("local_dir:out") != []
    (data_root / "out" / "a.txt").unlink()
    assert all(
        item.rel_path != "a.txt" or item.asset_id != file_asset.asset_id
        for item in ctx.list_downloads(file_asset.asset_id)
    )
    assert ctx.list_downloads(file_asset.asset_id) == []


def test_dashboard_state_helpers(tmp_path):
    assert mode_cookie_name("alpha") == "eco_mode_alpha"
    assert mode_cookie_header("alpha", True).startswith(
        "eco_mode_alpha=dev; Path=/p/alpha; HttpOnly; SameSite=Strict"
    )
    assert mode_cookie_header("alpha", False).startswith("eco_mode_alpha=prod;")
    assert parse_cookie_header(None) == {}
    assert parse_cookie_header("bad; x=1") == {"x": "1"}
    assert isinstance(parse_cookie_header("invalid=\x00"), dict)
    assert request_dev_mode(None, "alpha", True) is True
    assert request_dev_mode("eco_mode_alpha=prod", "alpha", True) is False
    assert request_dev_mode("eco_mode_alpha=dev", "alpha", False) is True
    assert request_dev_mode("eco_mode_alpha=weird", "alpha", False) is False

    data_root = tmp_path / "lockdata"
    data_root.mkdir()
    assert probe_pipeline_lock(data_root) is None
    with PipelineLock(data_root, workflow="wf", pipeline_id="alpha"):
        meta = probe_pipeline_lock(data_root)
        assert meta is not None
        assert meta["workflow"] == "wf" and meta["pipeline_id"] == "alpha"
        assert lock_summary(meta) == "Running alpha / wf"
    assert probe_pipeline_lock(data_root) is None
    assert lock_summary(None) == "Idle"
    assert lock_summary({"workflow": "wf"}) == "Running wf"
    assert lock_summary({}) == "Idle"
    (data_root / ".pipeline.lock").write_text("not json", encoding="utf-8")
    assert probe_pipeline_lock(data_root) is None
    with PipelineLock(data_root, workflow="wf"):
        meta = probe_pipeline_lock(data_root)
        assert meta is not None and meta.get("workflow") == "wf"

    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "one.jsonl").write_text(
        "\n".join(
            [
                json_line({"ts": "t", "code": "WORKFLOW_STARTED", "message": "go"}),
                "not-json",
                json_line({"ts": "t", "code": "WORKFLOW_COMPLETED", "message": "done"}),
            ]
        ),
        encoding="utf-8",
    )
    records = read_log_records(logs)
    assert [record["code"] for record in records] == [
        "WORKFLOW_STARTED",
        "WORKFLOW_COMPLETED",
    ]
    assert read_log_records(tmp_path / "missing") == []


def json_line(payload: dict[str, object]) -> str:
    import json

    return json.dumps(payload)


def test_standard_views_empty_pipeline(tmp_path):
    pipe = _pipe(tmp_path)
    ctx = DashboardContext(pipe, dev_mode=False)
    workflows = render_workflows(ctx, pipeline_id="demo", lock_meta=None)
    assert "No workflows registered" in workflows
    assert "No run logs yet." in workflows
    health = render_health(ctx, pipeline_id="demo", lock_meta=None)
    assert "No databases registered" in health
    data = render_data(ctx, pipeline_id="demo", lock_meta=None, query={})
    assert "No databases registered" in data
    assert "No downloadable LocalFile/LocalDir assets" in data
    topology = render_topology(ctx, pipeline_id="demo", lock_meta=None)
    assert "Demo &lt;Org&gt;" in topology
    assert "limit" in topology
    assert topology.count("Site rules") == 1
    live = render_live_panel(ctx, pipeline_id="demo", lock_meta=None)
    assert 'hx-trigger="every 15s"' in live
    assert "Idle" in live
    assert "No run log records yet." in live
    assert "No active progress." in live


def test_render_workflows_unique_dom_ids_and_shared_save_form(tmp_path):
    import re

    pipe = _pipe(tmp_path)
    field = ConfigField("shared", "str", default="x")
    pipe.register_workflow(
        Workflow("one", [Step("one", {}, {}, lambda config: None, config={"shared": field})])
    )
    pipe.register_workflow(
        Workflow("two", [Step("two", {}, {}, lambda config: None, config={"shared": field})])
    )
    ctx = DashboardContext(pipe, dev_mode=False)
    rendered = render_workflows(ctx, pipeline_id="demo", lock_meta=None)
    ids = re.findall(r'id="([^"]+)"', rendered)
    assert len(ids) == len(set(ids))
    assert 'id="wf-one-shared"' in rendered
    assert 'id="wf-two-shared"' in rendered
    assert rendered.count('name="shared"') == 2
    assert 'formaction="/p/demo/config"' in rendered
    assert 'class="eco-btn primary"' in rendered
    assert "eco-workflow-list" in rendered
    assert 'class="eco-disclosure eco-workflow-section"' in rendered
    for title in (
        "Synced CloudFolder roots",
        "External prerequisites",
        "Configuration",
        "Topology",
        "Steps",
        "Asset details",
    ):
        assert f"<summary>{title}</summary>" in rendered
    assert '<details class="eco-disclosure eco-workflow-section" open' not in rendered


def test_render_topology_links_rules_tables_and_folders_dev_prod(tmp_path):
    from eco_pipeline.interfaces import FieldSpec

    class _LinkProvider:
        def sync(self, *args, **kwargs):
            del args, kwargs

        def delete_remote(self, *args, **kwargs):
            del args, kwargs

        def list_remote_files(self, remote_id, rel_dir):
            del remote_id, rel_dir
            return []

        def external_url(self, remote_id):
            return f"https://folders.example/{remote_id}"

    def build(dev_mode):
        pipe = Pipeline(tmp_path / ("dev" if dev_mode else "prod"), dev_mode=dev_mode)
        pipe.register_site_config(
            SiteConfig(
                org_name="Demo",
                client_repo="demo/org",
                rules={
                    "master_spreadsheet_id": "sheet-master",
                    "summary_spreadsheet_id": "sheet-summary",
                    "limit": 2,
                },
            )
        )
        pipe.register_cloud_folder(
            _LinkProvider(),
            "gdrive",
            "prod-folder",
            dev_remote_id="dev-folder",
        )
        db = pipe.register_database("records", db_id="primary")
        ts = db.register_tableset("field")
        table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
        pipe.register_workflow(
            Workflow("files", [Step("files", {"items": table}, {}, lambda items: None)])
        )
        return pipe

    prod = build(False)
    prod_html = render_topology(
        DashboardContext(prod, dev_mode=False), pipeline_id="demo", lock_meta=None
    )
    assert prod_html.count("Site rules") == 1
    sheets_prefix = "https://docs.google.com/" + "spreadsheets/d/"
    assert f"{sheets_prefix}sheet-master/edit" in prod_html
    assert f"{sheets_prefix}sheet-summary/edit" in prod_html
    assert "https://folders.example/prod-folder" in prod_html
    assert "/p/demo/data?db=records" in prod_html
    assert "table=items" in prod_html
    assert 'target="_blank"' in prod_html

    dev = build(True)
    dev_html = render_topology(
        DashboardContext(dev, dev_mode=True), pipeline_id="demo", lock_meta=None
    )
    assert "https://folders.example/dev-folder" in dev_html
    assert "https://folders.example/prod-folder" not in dev_html


def test_mapping_table_renders_in_column_order(tmp_path):
    pipe = _pipe(tmp_path)
    ctx = DashboardContext(pipe, dev_mode=False)
    rendered = render_blocks(
        [DataTable(["a", "b"], [{"b": 2, "a": 1}])],
        ctx,
        pipeline_id="demo",
    )
    assert "<td>1</td><td>2</td>" in rendered


def test_dashboard_main_parser_and_invalid_app(tmp_path, monkeypatch, capsys):
    from eco_pipeline.dashboard import __main__ as dash_main

    parser = dash_main.build_parser()
    args = parser.parse_args(
        ["--app", "pkg.mod:factory", "--data-root", str(tmp_path), "--port", "9000"]
    )
    assert args.port == 9000 and args.default_mode == "dev"
    assert dash_main.main(["--app", "pkg.mod:missing", "--data-root", str(tmp_path)]) == 1
    assert "error:" in capsys.readouterr().err

    # Also cover the "factory returned wrong type" path.
    mod = SimpleNamespace(build=lambda data_root, dev_mode=False: object())
    monkeypatch.setitem(__import__("sys").modules, "dash_bad_fixture", mod)
    assert dash_main.main(["--app", "dash_bad_fixture:build", "--data-root", str(tmp_path)]) == 1
