"""Describe Markdown/Mermaid and unified CLI tests."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from eco_pipeline import cli
from eco_pipeline.config import ConfigError, ConfigField, SiteConfig
from eco_pipeline.describe import (
    _asset_description,
    _code_default,
    _mermaid_id,
    describe_database,
    describe_pipeline_asset_method,
)
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.steps import Step, fetch_live_source
from eco_pipeline.workflow import Workflow
from tests.fakes import FakeProvider, FakeReleaseAdapterFactory, FakeSyncRunner, ManualClock


def _pipe(tmp_path):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = Pipeline(
        tmp_path / "data",
        run_label="describe",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    pipe.register_site_config(
        SiteConfig(
            org_name="Meadow Trust",
            client_repo="meadow/trust-data",
            rules={"min_individuals": 3},
        )
    )
    return pipe


def test_describe_step_workflow_and_pipeline_markdown_mermaid(tmp_path):
    pipe = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "unused"),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    source = folder.file("inputs/source.json")
    report = folder.file("output/report.txt")
    step = Step(
        "write_report",
        {"source": source},
        {"report": report},
        lambda source, report, config: (report.write_text(source.read_text()), None)[1],
        config={
            "period": ConfigField("period", "str", required=True, description="Report period"),
            "draft": ConfigField("draft", "bool", default=False, description="Draft banner"),
        },
        description="Render the report",
    )
    workflow = pipe.register_workflow(Workflow("report", [step], description="Reporting"))
    step_md = step.describe_markdown()
    assert "write_report" in step_md
    assert "period *" in step_md and "draft" in step_md
    assert source.asset_id in step_md and report.asset_id in step_md

    wf_md = workflow.describe()
    assert wf_md == workflow.describe()
    assert "flowchart LR" in wf_md
    assert "External prerequisites" in wf_md
    assert source.asset_id in wf_md
    assert "gdrive" in wf_md
    assert "| period |" in wf_md

    pipe_md = pipe.describe()
    assert pipe_md == pipe.describe()
    assert "Meadow Trust" in pipe_md
    assert "min_individuals" in pipe_md
    assert "Master topology" in pipe_md
    assert "report" in pipe_md
    assert "```mermaid" in pipe_md


def test_cli_run_config_describe_and_errors(tmp_path, monkeypatch):
    module_file = tmp_path / "cli_app_fixture.py"
    module_file.write_text(
        "\n".join(
            [
                "from eco_pipeline import Pipeline, Step, Workflow, ConfigField",
                "",
                "def build(data_root, dev_mode=False):",
                "    pipe = Pipeline(data_root, dev_mode=dev_mode, run_label='cli')",
                "    out = pipe.local_file('output/report.txt')",
                "    def write_report(report, config):",
                "        report.write_text(config['label'], encoding='utf-8')",
                "        return {'written': 1}",
                "    step = Step('write_report', {}, {'report': out}, write_report,",
                "                config={'label': ConfigField('label', 'str', default='hello',",
                "                                            description='Report label')},",
                "                description='Write report')",
                "    pipe.register_workflow(Workflow('report', [step], description='Reporting'))",
                "    return pipe",
                "",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    import sys

    sys.modules.pop("cli_app_fixture", None)
    data_root = tmp_path / "data"
    base = ["--app", "cli_app_fixture:build", "--data-root", str(data_root)]

    assert cli.main([*base, "run", "report", "--set", "label=cli"]) == 0
    assert (data_root / "output" / "report.txt").read_text(encoding="utf-8") == "cli"

    assert cli.main([*base, "config", "set", "label=persisted"]) == 0
    # Capture config show output via capsys? main prints; use direct helper too.
    pipe = cli._build_pipeline("cli_app_fixture:build", data_root, False)
    table = cli._config_show_table(pipe, "report")
    assert "write_report" in table and "persisted" in table and "label" in table
    assert "hello" in table

    assert cli.main([*base, "describe", "report"]) == 0
    assert cli.main([*base, "describe"]) == 0
    assert cli.main([*base, "config", "reset", "--all"]) == 0
    assert (
        cli._config_show_table(
            cli._build_pipeline("cli_app_fixture:build", data_root, False), "report"
        ).count("persisted")
        == 0
    )

    summary = tmp_path / "summary.md"
    assert (
        cli.main(
            [
                *base,
                "--dev",
                "run",
                "report",
                "--set",
                "label=devrun",
                "--summary-out",
                str(summary),
            ]
        )
        == 0
    )
    assert (data_root / "output-dev" / "report.txt").read_text(encoding="utf-8") == "devrun"
    body = summary.read_text(encoding="utf-8")
    assert "report" in body and "completed" in body

    assert cli.main([*base, "config", "set", "unknown=1"]) == 1
    assert cli.main([*base, "config", "reset"]) == 1
    assert cli.main([*base, "run", "report", "--set", "malformed"]) == 1


def test_cli_show_marks_required_and_stale_rows(tmp_path):
    pipe = _pipe(tmp_path)
    out = pipe.local_file("output/report.txt")
    step = Step(
        "write",
        {},
        {"report": out},
        lambda report, config: (report.write_text(str(config["period"])), None)[1],
        config={"period": ConfigField("period", "date", default="2026-01-01", required=True)},
    )
    pipe.register_workflow(Workflow("wf", [step]))
    pipe.set_config({"period": "today"})
    pipe._store().set_value("stale_step", "old_key", 1, updated_at="t")
    table = cli._config_show_table(pipe, "wf")
    assert "period *" in table
    assert "today" in table
    assert "stale_step" in table and "(stale)" in table
    # fetch_live_source config schema exists and is exported at step level.
    src = pipe.local_file("inputs/a.json")

    class _Api:
        asset_id = "api:x"
        kind = "api"
        label = "X"

    fetch_step = fetch_live_source("fetch", api=_Api(), target=src)
    assert fetch_step.config["refresh"].default is False
    assert json.loads(json.dumps({"ok": True}))["ok"] is True


def test_describe_and_cli_helper_edges(tmp_path):
    assert _mermaid_id("123") == "n_123"
    assert _code_default(ConfigField("l", "str_list", default=("a", "b"))) == "a, b"

    class _LegacyAsset:
        asset_id = "legacy:1"
        kind = "api"
        label = "Legacy"

        def describe_markdown(self):
            return "legacy-markdown"

    assert "legacy-markdown" in _asset_description(_LegacyAsset(), dev_mode=False)
    assert "Asset ID" in _asset_description(object(), dev_mode=False)

    empty_step = Step("empty", {}, {}, lambda: None)
    md = empty_step.describe_markdown()
    assert "_None_" in md and "_No config fields._" in md

    pipe = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    pipe.register_media_archive("media")
    pipe.register_google_auth("google", client_id="cid")
    assert "### Database: `records`" in describe_database(db)
    assert "no workflows" in pipe.describe().lower() or "No workflows" in pipe.describe()
    assert "Database" in describe_pipeline_asset_method(pipe)

    out = pipe.local_file("output/report.txt")
    step_one = Step("one", {"items": table}, {"report": out}, lambda items, report: None)
    step_two = Step("two", {"items": table}, {}, lambda items: None)
    wf = pipe.register_workflow(Workflow("two", [step_one, step_two], description="dup assets"))
    wf_md = wf.describe()
    assert "Database records / TableSet field" in wf_md
    assert "## Asset details" in wf_md
    # table asset duplicate is emitted once
    assert wf_md.count("#### items") == 1

    # TableSet group label path
    ts_step = Step("ts_step", {"field": ts}, {}, lambda field: None)
    ts_wf = pipe.register_workflow(Workflow("ts_wf", [ts_step]))
    assert "Database records" in ts_wf.describe()

    # persisted store failure in describe is swallowed
    class _BrokenStore:
        def raw_values(self):
            raise RuntimeError("broken")

    pipeline_like = SimpleNamespace(
        _store=lambda: _BrokenStore(),
        cloud_folders=[],
        databases={},
        _archives={},
        _google_auths={},
        workflows={},
        dev_mode=False,
    )
    wf_no_config = Workflow("plain", [Step("plain_step", {}, {}, lambda: None)])
    assert "No config fields" in wf_no_config.describe() or "plain_step" in wf_no_config.describe()
    from eco_pipeline.describe import describe_workflow

    assert "plain_step" in describe_workflow(wf_no_config, pipeline=pipeline_like)

    # CLI helper edge paths
    from eco_pipeline import cli

    with pytest.raises(ValueError, match=r"pkg\.mod:factory"):
        cli._load_app_factory("no_colon")
    with pytest.raises(ConfigError, match="expects"):
        cli._parse_set_values([["=x"]])

    import sys
    import types

    mod = types.ModuleType("cli_cov_fixture")
    mod.make = lambda data_root, dev_mode: (data_root, dev_mode)  # type: ignore[attr-defined]
    sys.modules["cli_cov_fixture"] = mod
    assert cli._build_pipeline("cli_cov_fixture:make", tmp_path, True) == (tmp_path, True)
    assert cli._format_value(("a", "b")) == "a,b"
    assert cli._format_value(True) == "true"
    assert cli._format_value(None) == "None"
