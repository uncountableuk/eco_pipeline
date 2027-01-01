"""Multi-pipeline registry, pipeline state isolation and CLI selection tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from eco_pipeline import Pipeline, SiteConfig, cli
from eco_pipeline.cache import StepCache
from eco_pipeline.config import ConfigField, StepConfig
from eco_pipeline.dashboard.registry import (
    DEFAULT_PIPELINE_ID,
    DashboardApp,
    PipelineConstructionError,
    PipelineRegistration,
    load_dashboard_app,
    select_pipeline_id,
    validate_pipeline_id,
)
from eco_pipeline.steps import Step


def _legacy_pipeline(data_root: Path, *, dev_mode: bool = False, title: str = "") -> Pipeline:
    pipe = Pipeline(data_root, dev_mode=dev_mode, run_label="legacy")
    if title:
        pipe.register_site_config(
            SiteConfig(
                org_name="Meadow Trust", client_repo="meadow/trust-data", pipeline_title=title
            )
        )
    return pipe


def test_pipeline_id_validates_and_namespaces_state_paths(tmp_path):
    with pytest.raises(ValueError, match="invalid pipeline_id"):
        Pipeline(tmp_path, pipeline_id="Bad Slug")
    with pytest.raises(ValueError, match="invalid pipeline_id"):
        validate_pipeline_id("-leading")

    data_root = tmp_path / "data"
    pipe = Pipeline(data_root, pipeline_id="survey-a", run_label="a")
    assert pipe.pipeline_id == "survey-a"
    assert pipe.state_root == data_root / "pipelines" / "survey-a"
    assert pipe.log.logs_dir == data_root / "pipelines" / "survey-a" / "logs"

    step = Step(
        "load",
        {},
        {},
        lambda config: None,
        config={"period": ConfigField("period", "str", default="2026")},
    )
    pipe._index_step(step)
    pipe.set_config({"period": "2027"})
    assert (data_root / "pipelines" / "survey-a" / "config" / "pipeline_config.sqlite").is_file()
    config = pipe._resolve_step_config(step, pipe._store().raw_values(), {})
    cache = pipe._step_cache(
        step, StepConfig(step.name, dict(config)), no_cache=False, ephemeral_outputs=False
    )
    assert isinstance(cache, StepCache)
    assert cache.path == data_root / "pipelines" / "survey-a" / "cache" / "step_cache.sqlite"

    # Dev mode uses the dev-aware filenames inside the same pipeline namespace.
    dev_pipe = Pipeline(data_root, pipeline_id="survey-a", dev_mode=True)
    assert dev_pipe.log.logs_dir == data_root / "pipelines" / "survey-a" / "logs-dev"
    dev_pipe._index_step(step)
    dev_pipe.set_config({"period": "2028"})
    assert (
        data_root / "pipelines" / "survey-a" / "config" / "pipeline_config.dev.sqlite"
    ).is_file()


def test_pipeline_without_id_keeps_legacy_layout_and_explicit_logs(tmp_path):
    data_root = tmp_path / "data"
    pipe = Pipeline(data_root)
    assert pipe.pipeline_id is None
    assert pipe.state_root == data_root
    assert pipe.log.logs_dir == data_root / "logs"
    pipe.set_config({})
    (data_root / "config").mkdir(parents=True, exist_ok=True)
    custom = Pipeline(data_root, logs_dir="gdrive/logs", dev_mode=True)
    assert custom.log.logs_dir == data_root / "gdrive-dev" / "logs"

    # Applying a pipeline id namespaces default paths and resets config store.
    pipe.log.info("WORKFLOW_COMPLETED", "before id")
    old_store = pipe._store()
    pipe._apply_pipeline_id("later")
    assert pipe.pipeline_id == "later"
    assert pipe.state_root == data_root / "pipelines" / "later"
    assert pipe.log.logs_dir == data_root / "pipelines" / "later" / "logs"
    assert pipe._store() is not old_store
    assert (
        pipe._store().path
        == data_root / "pipelines" / "later" / "config" / "pipeline_config.sqlite"
    )
    pipe._apply_pipeline_id("later")  # idempotent
    with pytest.raises(ValueError, match="identity mismatch"):
        pipe._apply_pipeline_id("other")


def test_pipeline_registration_and_app_validation():
    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="alpha")

    with pytest.raises(ValueError, match="invalid pipeline_id"):
        PipelineRegistration("Bad", "Bad", factory)
    with pytest.raises(ValueError, match="title"):
        PipelineRegistration("alpha", "  ", factory)
    with pytest.raises(ValueError, match="callable"):
        PipelineRegistration("alpha", "Alpha", "nope")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="bool"):
        PipelineRegistration("alpha", "Alpha", factory, default=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="int"):
        PipelineRegistration("alpha", "Alpha", factory, order=True)

    app = DashboardApp()
    alpha = PipelineRegistration("alpha", "Alpha", factory, default=True, order=2)
    beta = PipelineRegistration("beta", "Beta", factory, order=1)
    gamma = PipelineRegistration("gamma", "Gamma", factory, order=1)
    app.register(alpha)
    app.register(beta)
    app.register(gamma)
    assert [reg.pipeline_id for reg in app.pipelines] == ["beta", "gamma", "alpha"]
    assert app.default_pipeline is alpha
    assert app.get("beta") is beta
    with pytest.raises(KeyError, match="unknown pipeline_id"):
        app.get("missing")
    with pytest.raises(ValueError, match="duplicate pipeline_id"):
        app.register(PipelineRegistration("alpha", "Other", factory))
    with pytest.raises(ValueError, match="multiple default"):
        app.register(PipelineRegistration("delta", "Delta", factory, default=True))
    with pytest.raises(TypeError, match="PipelineRegistration"):
        app.register("not-a-registration")  # type: ignore[arg-type]

    empty = DashboardApp()
    with pytest.raises(ValueError, match="no registered pipelines"):
        _ = empty.default_pipeline
    first = PipelineRegistration("first", "First", factory)
    empty.register(first)
    assert empty.default_pipeline is first


def test_dashboard_app_resolves_caches_and_validates_identity(tmp_path):
    calls: list[tuple[str, bool]] = []

    def alpha_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        calls.append(("alpha", dev_mode))
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="alpha")

    def beta_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        calls.append(("beta", dev_mode))
        return Pipeline(data_root, dev_mode=dev_mode)  # identity propagated

    def mismatch_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="different")

    def broken_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        raise RuntimeError("boom")

    app = DashboardApp(tmp_path / "data")
    app.register(PipelineRegistration("alpha", "Alpha", alpha_factory))
    app.register(PipelineRegistration("beta", "Beta", beta_factory))
    app.register(PipelineRegistration("mismatch", "Mismatch", mismatch_factory))
    app.register(PipelineRegistration("broken", "Broken", broken_factory))

    first = app.resolve_pipeline("alpha")
    assert first.dev_mode is False
    assert app.resolve_pipeline("alpha") is first
    assert calls == [("alpha", False)]
    dev = app.resolve_pipeline("alpha", dev_mode=True)
    assert dev is not first and dev.dev_mode is True
    assert calls == [("alpha", False), ("alpha", True)]

    beta = app.resolve_pipeline("beta")
    assert beta.pipeline_id == "beta"
    assert beta.state_root == tmp_path / "data" / "pipelines" / "beta"

    with pytest.raises(PipelineConstructionError, match="identity mismatch"):
        app.resolve_pipeline("mismatch")
    with pytest.raises(PipelineConstructionError, match="failed to construct pipeline 'broken'"):
        app.resolve_pipeline("broken")
    # A failed unrelated pipeline does not break alpha.
    assert app.resolve_pipeline("alpha") is first

    # Missing app data root and explicit override.
    def solo_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="solo")

    unbound = DashboardApp()
    unbound.register(PipelineRegistration("solo", "Solo", solo_factory))
    with pytest.raises(PipelineConstructionError, match="no data_root"):
        unbound.resolve_pipeline("solo")
    assert unbound.resolve_pipeline("solo", data_root=tmp_path / "data").pipeline_id == "solo"


def test_legacy_pipeline_factory_wraps_with_default_id_and_keeps_paths(tmp_path):
    data_root = tmp_path / "data"

    def legacy_factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return _legacy_pipeline(Path(data_root), dev_mode=dev_mode, title="Field Work")

    app = load_dashboard_app(legacy_factory, data_root, False)
    regs = app.pipelines
    assert len(regs) == 1
    assert regs[0].pipeline_id == DEFAULT_PIPELINE_ID
    assert regs[0].title == "Field Work"
    pipe = app.resolve_pipeline(DEFAULT_PIPELINE_ID)
    assert pipe.pipeline_id is None  # legacy paths unchanged
    assert pipe.state_root == data_root
    assert pipe.log.logs_dir == data_root / "logs"
    assert app.resolve_pipeline(DEFAULT_PIPELINE_ID) is pipe

    def untitled(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        pipe = _legacy_pipeline(Path(data_root), dev_mode=dev_mode)
        pipe.register_site_config(
            SiteConfig(org_name="Meadow Trust", client_repo="meadow/trust-data")
        )
        return pipe

    app2 = load_dashboard_app(untitled, data_root, False)
    assert app2.pipelines[0].title == "Meadow Trust Data Pipeline"

    def bad_legacy(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="custom")

    with pytest.raises(PipelineConstructionError, match="pipeline_id"):
        load_dashboard_app(bad_legacy, data_root, False)

    with pytest.raises(TypeError, match="must return Pipeline or DashboardApp"):
        load_dashboard_app(lambda data_root: object(), data_root, False)


def test_select_pipeline_id_rules(tmp_path):
    def factory(data_root: str | Path, dev_mode: bool = False) -> Pipeline:
        return Pipeline(data_root, dev_mode=dev_mode, pipeline_id="a")

    single = DashboardApp(tmp_path)
    single.register(PipelineRegistration("a", "A", factory))
    assert select_pipeline_id(single, None) == "a"
    assert select_pipeline_id(single, "a") == "a"
    with pytest.raises(ValueError, match="unknown pipeline_id"):
        select_pipeline_id(single, "missing")

    multi = DashboardApp(tmp_path)
    multi.register(PipelineRegistration("a", "A", factory))
    multi.register(PipelineRegistration("b", "B", factory))
    with pytest.raises(ValueError, match="--pipeline is required"):
        select_pipeline_id(multi, None)
    assert select_pipeline_id(multi, "b") == "b"

    with pytest.raises(ValueError, match="no registered pipelines"):
        select_pipeline_id(DashboardApp(tmp_path), None)


def test_cli_selects_pipeline_from_dashboard_app_factory(tmp_path, monkeypatch):
    module_file = tmp_path / "dash_app_fixture.py"
    module_file.write_text(
        "\n".join(
            [
                "from eco_pipeline import ConfigField, Pipeline, Step, Workflow",
                "from eco_pipeline.dashboard.registry import DashboardApp, PipelineRegistration",
                "",
                "def _make(name, data_root, dev_mode, identified=True):",
                "    pipe = Pipeline(data_root, dev_mode=dev_mode,",
                "                    pipeline_id=name if identified else None,",
                "                    run_label=name)",
                "    out = pipe.local_file(f'output/{name}.txt')",
                "    def write(report, config):",
                "        report.write_text(config['label'], encoding='utf-8')",
                "        return {'written': 1}",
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
                "def build_single(data_root, dev_mode=False):",
                "    app = DashboardApp(data_root, dev_mode=dev_mode)",
                "    app.register(PipelineRegistration('solo', 'Solo',",
                "        lambda data_root, dev_mode: _make('solo', data_root, dev_mode)))",
                "    return app",
                "",
                "def build_legacy(data_root, dev_mode=False):",
                "    return _make('legacy', data_root, dev_mode, identified=False)",
                "",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("dash_app_fixture", None)
    data_root = tmp_path / "data"
    base = [
        "--app",
        "dash_app_fixture:build_app",
        "--data-root",
        str(data_root),
        "--dev",
    ]

    assert cli.main([*base, "config", "set", "label=x"]) == 1  # selector required
    assert cli.main([*base, "--pipeline", "missing", "config", "set", "label=x"]) == 1
    assert cli.main([*base, "--pipeline", "alpha", "config", "set", "label=alpha-only"]) == 0
    assert cli.main([*base, "--pipeline", "alpha", "run", "report"]) == 0
    assert (data_root / "output-dev" / "alpha.txt").read_text(encoding="utf-8") == "alpha-only"
    assert (data_root / "pipelines" / "alpha" / "config" / "pipeline_config.dev.sqlite").is_file()
    assert not (data_root / "pipelines" / "beta" / "config" / "pipeline_config.dev.sqlite").exists()

    single = [
        "--app",
        "dash_app_fixture:build_single",
        "--data-root",
        str(data_root),
    ]
    assert cli.main([*single, "config", "set", "label=solo"]) == 0
    assert (data_root / "pipelines" / "solo" / "config" / "pipeline_config.sqlite").is_file()

    legacy = [
        "--app",
        "dash_app_fixture:build_legacy",
        "--data-root",
        str(data_root),
    ]
    assert cli.main([*legacy, "config", "set", "label=legacy"]) == 0
    assert cli.main([*legacy, "--pipeline", "default", "config", "set", "label=legacy2"]) == 0
    assert cli.main([*legacy, "--pipeline", "other", "config", "set", "label=x"]) == 1
    assert (data_root / "config" / "pipeline_config.sqlite").is_file()
