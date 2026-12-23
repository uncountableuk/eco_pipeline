"""Step/Workflow declaration, configuration resolution and six-phase runner tests."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from eco_pipeline.config import (
    ConfigField,
    ConfigRegistrationError,
    MissingRequiredConfigError,
    UnknownConfigKeyError,
)
from eco_pipeline.database import ReadTable, WriteTable
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.steps import (
    Step,
    archive_media,
    fetch_live_source,
    load_standard_tables,
    stage_raw,
)
from eco_pipeline.workflow import (
    MissingPrerequisiteError,
    QuarantineNotEmptyError,
    Workflow,
)
from tests.fakes import (
    DictSource,
    FakeProvider,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)


def _pipe(tmp_path, **kwargs):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    runner = FakeSyncRunner()
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="workflow",
        release_adapter_factory=factory,
        sync_runner=runner,
        clock=clock,
        **kwargs,
    )
    return pipe, factory, runner, clock


def _log_codes(pipe) -> list[str]:
    return [
        json.loads(line)["code"] for line in pipe.log.path.read_text(encoding="utf-8").splitlines()
    ]


def test_step_registration_validation_and_no_run_method():
    local = object()
    with pytest.raises(ValueError, match="invalid step name"):
        Step("Bad Name", {}, {}, lambda: None)
    with pytest.raises(ValueError, match="overlap"):
        Step("s", {"x": local}, {"x": local}, lambda x: None)
    with pytest.raises(ValueError, match="reserved"):
        Step("s", {"config": local}, {}, lambda config: None)
    with pytest.raises(ValueError, match="do not match"):
        Step("s", {"x": local}, {}, lambda y: None)
    with pytest.raises(ValueError, match="does not accept"):
        Step(
            "s",
            {"x": local},
            {},
            lambda x: None,
            config={"k": ConfigField("k", "str")},
        )
    with pytest.raises(ValueError, match="must be a ConfigField"):
        Step("s", {"x": local}, {}, lambda x: None, config={"k": object()})  # type: ignore[dict-item]
    with pytest.raises(ValueError, match="does not match field name"):
        Step(
            "s",
            {"x": local},
            {},
            lambda x, config: None,
            config={"wrong": ConfigField("k", "str")},
        )
    assert not hasattr(Step, "run")
    step = Step(
        "ok-step",
        {"x": local},
        {"y": local},
        lambda x, y, config: {"n": 1},
        config={"k": ConfigField("k", "str", default="v")},
    )
    assert step.inputs["x"] is local and step.outputs["y"] is local
    assert "Config" in step.describe_markdown() or "Configuration" in step.describe_markdown()


def test_workflow_flattening_and_config_schema():
    local = object()
    report = Step(
        "report",
        {"x": local},
        {},
        lambda x, config: None,
        config={"period": ConfigField("period", "str", default="2026")},
    )
    summary = Step(
        "summary",
        {"x": local},
        {},
        lambda x, config: None,
        config={
            "period": ConfigField("period", "str", default="2026"),
            "draft": ConfigField("draft", "bool", default=False),
        },
    )
    inner = Workflow("inner", [report])
    outer = Workflow("outer", [inner, summary], description="desc")
    assert [step.name for step in outer.steps] == ["report", "summary"]
    schema = outer.config_schema()
    assert set(schema) == {"period", "draft"}
    assert schema["period"][1] == ("report", "summary")
    assert schema["draft"][0].type == "bool"
    conflict = Step(
        "conflict",
        {"x": local},
        {},
        lambda x, config: None,
        config={"period": ConfigField("period", "int", default=1)},
    )
    with pytest.raises(ConfigRegistrationError, match="conflicting types"):
        Workflow("bad", [report, conflict]).config_schema()
    with pytest.raises(ValueError, match="duplicate step names"):
        Workflow("dup", [report, report])


def test_pipeline_config_addressing_required_today_and_global_conflicts(tmp_path):
    pipe, _, _, clock = _pipe(tmp_path)
    report_file = pipe.local_file("output/report.txt")
    report = Step(
        "report",
        {},
        {"report": report_file},
        lambda report, config: (report.write_text(f"{config['period']}"), None)[1],
        config={
            "period": ConfigField("period", "date", default="2026-01-01"),
            "label": ConfigField("label", "str", default="x"),
            "required_key": ConfigField("required_key", "str", required=True),
        },
    )
    other = Step(
        "other",
        {},
        {},
        lambda config: None,
        config={"period": ConfigField("period", "date", default="2026-01-01")},
    )
    pipe.register_workflow(Workflow("wf", [report]))
    with pytest.raises(ConfigRegistrationError, match="conflicting"):
        pipe.register_step(
            Step(
                "bad",
                {},
                {},
                lambda config: None,
                config={"period": ConfigField("period", "int", default=1)},
            )
        )
    # Broadcast applies to every declaring step; qualified only to one.
    pipe.register_step(other)
    pipe.set_config({"label": "broadcast"})
    pipe.set_config({"report.label": "qualified"})
    assert pipe.get_config("wf")["report"]["label"] == "qualified"
    assert pipe.get_config()["other"]["period"] == "2026-01-01"
    assert pipe.get_config("wf")["report"]["period"] == "2026-01-01"
    with pytest.raises(UnknownConfigKeyError, match="unknown config key"):
        pipe.set_config({"missing": 1})
    with pytest.raises(UnknownConfigKeyError, match="unknown step"):
        pipe.set_config({"nope.label": "x"})
    with pytest.raises(UnknownConfigKeyError, match="unknown config key"):
        pipe.set_config({"other.label": "x"})

    # Literal today persistence advances with the pipeline clock.
    pipe.set_config({"period": "today"})
    store = pipe._store().raw_values()
    assert store[("report", "period")] == "today"
    assert store[("other", "period")] == "today"
    pipe.reset_config("other.period")
    assert ("other", "period") not in pipe._store().raw_values()
    report_file.resolve().parent.mkdir(parents=True, exist_ok=True)
    with pytest.raises(MissingRequiredConfigError, match=r"report\.required_key"):
        pipe.run_workflow("wf")
    clock.tick(86400)  # next day
    pipe.set_config({"required_key": "present"})
    pipe.run_workflow("wf")
    assert report_file.resolve().read_text(encoding="utf-8") == "2026-01-02"
    pipe.reset_config(all=True)
    assert pipe._store().raw_values() == {}
    with pytest.raises(ValueError, match="at least one key"):
        pipe.reset_config()


def test_workflow_success_coalesces_publish_and_logs_metrics(tmp_path):
    events: list[tuple[str, Any]] = []

    class _Adapter:
        def __init__(self, path: Path) -> None:
            self.path = path

        @contextmanager
        def read_path(self):
            yield self.path

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            events.append(("write", defer_publish))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            yield self.path

        def publish(self):
            events.append(("publish", None))

    class _Factory:
        def __init__(self) -> None:
            self.handles: dict[str, _Adapter] = {}

        def __call__(self, db_id: str):
            if db_id not in self.handles:
                self.handles[db_id] = _Adapter(tmp_path / "releases" / f"{db_id}.sqlite")
            return self.handles[db_id]

        def exists(self, db_id: str) -> bool:
            return (tmp_path / "releases" / f"{db_id}.sqlite").exists()

        def remote_exists(self, db_id: str) -> bool:
            return False

    factory = _Factory()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="wf-success",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    items = ts.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("n", "int")],
    )
    report = pipe.local_file("output/report.txt")

    def write_items(items: WriteTable) -> dict[str, int]:
        items.replace_rows([{"id": "A", "n": 2}, {"id": "B", "n": 3}])
        return {"rows": 2}

    def summarize(items: ReadTable, report: Path) -> dict[str, int]:
        rows = items.fetch_dicts()
        report.write_text(",".join(row["id"] for row in rows), encoding="utf-8")
        return {"rows": len(rows)}

    pipe.register_workflow(
        Workflow(
            "build",
            [
                Step("write_items", {}, {"items": items}, write_items),
                Step(
                    "summarize",
                    {"items": items},
                    {"report": report},
                    summarize,
                ),
            ],
        )
    )
    result = pipe.run_workflow("build")
    assert result["status"] == "completed"
    assert report.resolve().read_text(encoding="utf-8") == "A,B"
    assert events == [("write", True), ("publish", None)]
    codes = _log_codes(pipe)
    assert "WORKFLOW_STARTED" in codes and "WORKFLOW_COMPLETED" in codes
    lines = [json.loads(line) for line in pipe.log.path.read_text(encoding="utf-8").splitlines()]
    span_ends = [line for line in lines if line["code"] == "span_end"]
    assert any(line["data"]["metrics"] == {"rows": 2} for line in span_ends)
    assert not any(line["code"] == "RUN_FAILED" for line in lines)
    backup = Path(str(tmp_path / "releases" / "primary.sqlite") + ".wf-bak")
    assert not backup.exists()


def test_workflow_failure_restores_database_and_never_publishes(tmp_path):
    events: list[tuple[str, Any]] = []

    class _Adapter:
        def __init__(self, path: Path) -> None:
            self.path = path

        @contextmanager
        def read_path(self):
            yield self.path

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            events.append(("write", defer_publish))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            yield self.path

        def publish(self):
            events.append(("publish", None))

    class _Factory:
        def __init__(self) -> None:
            self.handles: dict[str, _Adapter] = {}

        def __call__(self, db_id: str):
            if db_id not in self.handles:
                self.handles[db_id] = _Adapter(tmp_path / "releases" / f"{db_id}.sqlite")
            return self.handles[db_id]

        def exists(self, db_id: str) -> bool:
            return (tmp_path / "releases" / f"{db_id}.sqlite").exists()

        def remote_exists(self, db_id: str) -> bool:
            return False

    pipe = Pipeline(
        tmp_path / "data",
        run_label="wf-fail",
        release_adapter_factory=_Factory(),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    items = ts.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("n", "int")],
    )
    # Seed one row through direct WriteTable + finalize.
    path = db.active_db_path()
    assert path is not None
    seed = WriteTable(items, db_path=path, clock=pipe._clock)
    seed.replace_rows([{"id": "ORIG", "n": 1}])
    seed.finalize("seed")
    seed.close()
    events.clear()

    def write_items(items: WriteTable) -> None:
        items.replace_rows([{"id": "NEW", "n": 9}])

    def explode() -> None:
        raise RuntimeError("boom")

    pipe.register_workflow(
        Workflow(
            "fail",
            [
                Step("write_items", {}, {"items": items}, write_items),
                Step("explode", {}, {}, explode),
            ],
        )
    )
    with pytest.raises(RuntimeError, match="boom"):
        pipe.run_workflow("fail")
    assert events == [("write", True)]
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("SELECT id FROM items").fetchall() == [("ORIG",)]
    finally:
        conn.close()
    assert not Path(str(path) + ".wf-bak").exists()
    lines = [json.loads(line) for line in pipe.log.path.read_text(encoding="utf-8").splitlines()]
    assert any(line["code"] == "span_error" for line in lines)
    assert any(line["code"] == "RUN_FAILED" and line["level"] == "ERROR" for line in lines)


def test_prerequisite_missing_fails_before_steps_and_releases_lock(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    missing = pipe.local_file("inputs/missing.csv")
    ran = {"n": 0}

    def use(input: Path, report: Path) -> None:
        ran["n"] += 1

    report = pipe.local_file("output/report.txt")
    pipe.register_workflow(
        Workflow("pre", [Step("use", {"input": missing}, {"report": report}, use)])
    )
    with pytest.raises(MissingPrerequisiteError, match="missing file"):
        pipe.run_workflow("pre")
    assert ran["n"] == 0
    # Lock was released: a fresh run can acquire it (and fails again on prerequisites).
    with pytest.raises(MissingPrerequisiteError):
        pipe.run_workflow("pre")


def test_stage_raw_and_load_standard_tables_strict_quarantine(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("d", "date"),
        ],
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "d": "not-a-date"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "d": row["d"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        on_error="quarantine",
        frozen=False,
    )
    pipe.register_workflow(
        Workflow(
            "ingest",
            [
                stage_raw("stage", tables=[table]),
                load_standard_tables("load", database=db, tables=["items"]),
            ],
        )
    )
    with pytest.raises(QuarantineNotEmptyError, match="quarantine"):
        pipe.run_workflow("ingest", strict_quarantine=True)
    result = pipe.run_workflow("ingest")
    assert result["status"] == "completed"
    codes = _log_codes(pipe)
    assert "QUARANTINE_ROW" in codes


def test_ephemeral_outputs_cache_trust_and_normal_regeneration(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    report = pipe.local_file("output/report.txt")
    calls = {"n": 0}

    def render(report: Path, cache: Any) -> dict[str, int]:
        digest = cache.digest("report-v1")
        if cache.is_fresh("report", digest, required_path=report):
            return {"skipped": 1, "written": 0}
        calls["n"] += 1
        report.write_text(f"render {calls['n']}", encoding="utf-8")
        cache.record("report", digest)
        return {"skipped": 0, "written": 1}

    pipe.register_workflow(Workflow("render", [Step("render", {}, {"report": report}, render)]))
    first = pipe.run_workflow("render")
    assert first["steps"][0]["metrics"] == {"skipped": 0, "written": 1}
    path = report.resolve()
    path.unlink()
    ephemeral = pipe.run_workflow("render", ephemeral_outputs=True)
    assert ephemeral["steps"][0]["metrics"] == {"skipped": 1, "written": 0}
    assert not path.exists()
    normal = pipe.run_workflow("render")
    assert normal["steps"][0]["metrics"] == {"skipped": 0, "written": 1}
    assert path.exists()


def test_keep_manifest_scoped_pruning_and_path_traversal(tmp_path):
    pipe, _, runner, _ = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(
        FakeProvider(
            runner,
            "unused",
        ),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    runner.remote_files = {
        "output/report": ["keep.csv", "stale.csv"],
        "output/sibling": ["sibling.csv"],
    }
    out_dir = folder.subdir("output/report")

    def write_report(out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        (out / "keep.csv").write_text("a,b\n", encoding="utf-8")
        (out / ".keep_manifest.json").write_text(
            json.dumps({"version": 1, "paths": ["keep.csv"]}), encoding="utf-8"
        )

    pipe.register_workflow(
        Workflow("report", [Step("write_report", {}, {"out": out_dir}, write_report)])
    )
    pipe.run_workflow("report")
    assert ("delete", "prod", "output/report/stale.csv") in runner.calls
    assert not any(
        call[2].startswith("output/sibling") for call in runner.calls if call[0] == "delete"
    )
    assert ("delete", "prod", "output/report/keep.csv") not in runner.calls

    def bad_report(out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        (out / ".keep_manifest.json").write_text(
            json.dumps({"version": 1, "paths": ["../escape.csv"]}), encoding="utf-8"
        )

    pipe.register_workflow(Workflow("bad", [Step("bad_report", {}, {"out": out_dir}, bad_report)]))
    with pytest.raises(ValueError, match="unsafe path"):
        pipe.run_workflow("bad")


def test_builtin_fetch_live_source_and_archive_media_max_age(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    source_file = pipe.local_file("inputs/live.json")
    seen: list[tuple[Path, bool]] = []

    class _Api:
        @property
        def asset_id(self) -> str:
            return "api:fake"

        kind = "api"
        label = "Fake API"

        def get_live_sheets_ref_data(self, dest: Path, *, refresh: bool = False) -> Path:
            seen.append((dest, refresh))
            dest.write_text("{}", encoding="utf-8")
            return dest

    pipe.register_workflow(
        Workflow(
            "fetch",
            [fetch_live_source("fetch", api=_Api(), target=source_file, default_refresh=True)],
        )
    )
    pipe.run_workflow("fetch")
    assert seen == [(source_file.resolve(), True)]
    # Existing target with refresh default true still fetches; run no override.
    assert source_file.resolve().exists()

    # archive_media runtime max age reaches the live adapter.
    db = pipe.register_database("records", db_id="primary")
    calls: list[tuple[str, int | None]] = []

    class _Adapter:
        def download(
            self, name: str, dest: Path, captured_at: str | None = None, *, max_age_days=None
        ) -> bool:
            calls.append((name, max_age_days))
            dest.write_bytes(b"photo-bytes")
            return True

    archive = pipe.register_media_archive(
        "media",
        source_adapter=_Adapter(),
        max_archive_bytes=10_000,
    )
    ts = db.register_tableset("field", media_archive=archive)
    table = ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "photo": "p.jpg"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "photo": row["photo"], "__source_pk__": row["__source_pk__"]}
            for row in rows
        ],
        frozen=True,
    )
    ts.load_all()
    pipe.register_workflow(
        Workflow("media", [archive_media("archive", database=db, media_archive=archive)])
    )
    pipe.run_workflow("media", overrides={"max_media_age_days": 17})
    assert calls == [("p.jpg", 17)]
    with ts.open_db() as path:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            assert conn.execute("SELECT status FROM media_index WHERE name='p.jpg'").fetchone() == (
                "present",
            )
        finally:
            conn.close()
