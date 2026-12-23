"""Step/Workflow declaration, configuration resolution and six-phase runner tests."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from eco_pipeline.config import (
    ConfigField,
    ConfigRegistrationError,
    MissingRequiredConfigError,
    StepConfig,
    UnknownConfigKeyError,
)
from eco_pipeline.database import (
    MediaReader,
    RawSlice,
    ReadTable,
    SheetTabSink,
    WriteTable,
)
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.media import MediaArchive
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.steps import (
    Step,
    _callable_accepts,
    archive_media,
    fetch_live_source,
    load_standard_tables,
    stage_raw,
)
from eco_pipeline.workflow import (
    MissingPrerequisiteError,
    QuarantineNotEmptyError,
    Workflow,
    WorkflowError,
    WorkflowRunner,
    _emit_raw,
    _validate_keep_manifest,
)
from tests.fakes import (
    DictSource,
    FakeLog,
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


def _git(repo: Path, *args: str) -> None:
    proc = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        ["git", *args],  # noqa: S607 - test-local git binary
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def _temp_git_repo(tmp_path: Path, *, dirty: bool = False) -> Path:
    repo = tmp_path / ("dirty-repo" if dirty else "clean-repo")
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "note.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    if dirty:
        (repo / "note.txt").write_text("dirty\n", encoding="utf-8")
    return repo


def test_steps_builtins_edge_paths(tmp_path):
    with pytest.raises(ValueError, match="fn must be callable"):
        Step("s", {}, {}, object())  # type: ignore[arg-type]
    # **kwargs accepts config without explicit config parameter
    Step("s", {}, {}, lambda **kwargs: None, config={"k": ConfigField("k", "str")})
    assert _callable_accepts(lambda x=1: None, "x")
    assert not _callable_accepts(lambda: None, "x")

    pipe, _, _, _ = _pipe(tmp_path)
    target = pipe.local_file("out/live.json")
    target_path = target.resolve()
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(
        json.dumps({"fetched_at": "2026-01-01T00:00:00+00:00"}), encoding="utf-8"
    )
    calls: list[str] = []

    class _FetchApi:
        asset_id = "api:fetch"
        kind = "api"
        label = "Fetch API"

        def fetch(self, dest: Path) -> None:
            calls.append("fetch")

    step = fetch_live_source("get", api=_FetchApi(), target=target, default_refresh=False)
    pipe.register_workflow(Workflow("fetch_wf", [step]))
    result = pipe.run_workflow("fetch_wf")
    assert result["steps"][0]["metrics"]["skipped"] == 1
    assert calls == []

    class _ZipApi:
        asset_id = "api:zip"
        kind = "api"
        label = "Zip API"

        def get_zip(self, dest: Path) -> None:
            calls.append("zip")

    step2 = fetch_live_source("get2", api=_ZipApi(), target=target, default_refresh=True)
    pipe.register_workflow(Workflow("fetch_zip", [step2]))
    pipe.run_workflow("fetch_zip")
    assert calls == ["zip"]

    def callable_api(dest: Path, refresh: bool = False) -> None:
        calls.append(f"callable:{refresh}")

    step3 = fetch_live_source("get3", api=callable_api, target=target, default_refresh=True)
    pipe.register_workflow(Workflow("fetch_callable", [step3]))
    pipe.run_workflow("fetch_callable")
    assert calls[-1] == "callable:True"

    class _BadApi:
        asset_id = "api:bad"
        kind = "api"
        label = "Bad"

    step4 = fetch_live_source("get4", api=_BadApi(), target=target, default_refresh=True)
    pipe.register_workflow(Workflow("fetch_bad", [step4]))
    with pytest.raises(RuntimeError, match="no supported live fetch"):
        pipe.run_workflow("fetch_bad")

    # stage_raw/load_standard_tables table selection variants
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    assert "raw" in stage_raw("by_mapping", tables={"items": table}).outputs
    assert "raw" in stage_raw("by_tableset", tables=ts).outputs
    assert "raw" in stage_raw("by_database", tables=db).outputs
    assert "raw" in stage_raw("by_single", tables=table).outputs
    with pytest.raises(ValueError, match="must be a Table"):
        stage_raw("bad", tables="items")
    with pytest.raises(ValueError, match="unknown table reference"):
        stage_raw("bad2", tables=["items"])
    assert "raw" in load_standard_tables("load_ts", database=ts).outputs
    assert "raw" in load_standard_tables("load_all", database=db).outputs
    assert "raw" in load_standard_tables("load_one", database=db, tables=[table]).outputs
    with pytest.raises(ValueError, match="Database or TableSet"):
        load_standard_tables("bad_db", database=object())
    with pytest.raises(ValueError, match="unknown table"):
        load_standard_tables("bad_table", database=ts, tables=["nope"])

    export_dir = pipe.local_dir("exported")
    archive = pipe.register_media_archive("media")
    step_export = archive_media(
        "archive_export",
        database=db,
        media_archive=archive,
        export_new_dir=export_dir,
    )
    assert "export" in step_export.outputs


def test_keep_manifest_validation_and_summary_failure(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    manifest = out / ".keep_manifest.json"
    manifest.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        _validate_keep_manifest(out)
    manifest.write_text(json.dumps({"version": 2, "paths": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="version 1"):
        _validate_keep_manifest(out)
    manifest.write_text(json.dumps({"version": 1, "paths": "x"}), encoding="utf-8")
    with pytest.raises(ValueError, match="list of strings"):
        _validate_keep_manifest(out)
    manifest.write_text(json.dumps({"version": 1, "paths": ["/abs"]}), encoding="utf-8")
    with pytest.raises(ValueError, match="unsafe path"):
        _validate_keep_manifest(out)
    manifest.write_text(json.dumps({"version": 1, "paths": ["a/../../b"]}), encoding="utf-8")
    with pytest.raises(ValueError, match="unsafe path"):
        _validate_keep_manifest(out)

    # invalid workflow declarations
    with pytest.raises(ValueError, match="invalid workflow name"):
        Workflow("Bad Name", [])
    with pytest.raises(TypeError, match="Step or Workflow"):
        Workflow("bad", [object()])  # type: ignore[list-item]

    # FakeLog fallback emitter and failed summary output
    log = FakeLog()
    _emit_raw(log, "ERROR", "RUN_FAILED", "boom", {"x": 1})
    assert log.calls == [("ERROR", "RUN_FAILED", "boom", {"x": 1})]

    pipe, _, _, _ = _pipe(tmp_path)
    report = pipe.local_file("output/report.txt")

    def explode(report: Path) -> None:
        raise RuntimeError("summary-fail")

    pipe.register_workflow(Workflow("explode", [Step("explode", {}, {"report": report}, explode)]))
    summary = tmp_path / "summary.md"
    with pytest.raises(RuntimeError, match="summary-fail"):
        pipe.run_workflow("explode", summary_out=summary)
    body = summary.read_text(encoding="utf-8")
    assert "summary-fail" in body and "failed" in body


def test_workflow_dirty_git_sync_prerequisites_and_asset_edges(tmp_path):
    # Dirty git refusal with explicit code_repo_path on published DB/archive
    dirty_repo = _temp_git_repo(tmp_path, dirty=True)
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database(
        "records",
        db_id="primary",
        publish_to_github=True,
        github_repo="o/r",
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=dirty_repo,
    )
    ts_dirty = db.register_tableset("field")
    table_dirty = ts_dirty.register_table("items", schema=[FieldSpec("id", "str", pk=True)])

    def write_item(item: WriteTable) -> None:
        item.replace_rows([{"id": "A"}])

    pipe.register_workflow(
        Workflow("dirty", [Step("write_item", {}, {"item": table_dirty}, write_item)])
    )
    with pytest.raises(Exception, match="dirty tree"):
        pipe.run_workflow("dirty")

    # Archive dirty check branch
    pipe2, _, _, _ = _pipe(tmp_path / "p2")
    archive = pipe2.register_media_archive(
        "media",
        publish_to_github=True,
        github_repo="o/r",
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=dirty_repo,
    )
    db2 = pipe2.register_database("records", db_id="primary2")
    db2.register_tableset("field", media_archive=archive)
    out2 = pipe2.local_file("output/report.txt")
    pipe2.register_workflow(
        Workflow(
            "dirty_media", [Step("w", {}, {"report": out2}, lambda report: report.write_text("x"))]
        )
    )
    with pytest.raises(Exception, match="dirty tree"):
        pipe2.run_workflow("dirty_media")

    # Sync called once for published touched DBs when clean input
    sync_events: list[str] = []

    class _SyncAdapter:
        def __init__(self, path: Path) -> None:
            self.path = path

        @contextmanager
        def read_path(self):
            yield self.path

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            self.path.parent.mkdir(parents=True, exist_ok=True)
            yield self.path

        def sync(self):
            sync_events.append("sync")

        def publish(self):
            sync_events.append("publish")

    class _SyncFactory:
        def __init__(self) -> None:
            self.handles: dict[str, _SyncAdapter] = {}

        def __call__(self, db_id: str):
            if db_id not in self.handles:
                self.handles[db_id] = _SyncAdapter(tmp_path / "sync" / f"{db_id}.sqlite")
            return self.handles[db_id]

        def exists(self, db_id: str) -> bool:
            return False

        def remote_exists(self, db_id: str) -> bool:
            return False

    pipe3 = Pipeline(
        tmp_path / "p3",
        run_label="sync",
        release_adapter_factory=_SyncFactory(),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db3 = pipe3.register_database(
        "records",
        db_id="sync-db",
        publish_to_github=True,
        github_repo="o/r",
        github_token="tok",  # noqa: S106 - fake credential
    )
    ts3 = db3.register_tableset("field")
    table3 = ts3.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    table3.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    ts3.load_all()
    sync_events.clear()
    pipe3.register_workflow(
        Workflow(
            "sync_wf",
            [load_standard_tables("load", database=db3, tables=["items"])],
        )
    )
    pipe3.run_workflow("sync_wf")
    assert sync_events.count("sync") >= 1 and "publish" in sync_events

    # Asset missing checks: LocalDir, non-consumable Table/TableSet, RawSlice/MediaArchive skip
    pipe4, _, _, _ = _pipe(tmp_path / "p4")
    runner = WorkflowRunner(pipe4, Workflow("tmp", []))
    missing_dir = pipe4.local_dir("no_dir")
    assert "missing directory" in (runner._asset_missing(missing_dir) or "")
    assert runner._asset_missing(pipe4.local_dir(".")) is None
    db4 = pipe4.register_database("records", db_id="primary4")
    ts4 = db4.register_tableset("field")
    table4 = ts4.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    assert "not consumable" in (runner._asset_missing(table4) or "")
    assert "not consumable" in (runner._asset_missing(ts4) or "")
    assert runner._asset_missing(RawSlice("raw", database=db4)) is None
    archive4 = pipe4.register_media_archive("media")
    assert runner._asset_missing(archive4) is None

    # _step_path fallback read_path and missing path error
    read_resources: list[Any] = []
    path = runner._step_path(db4, {}, read_resources)
    assert isinstance(path, Path) and read_resources
    for res in read_resources:
        res.__exit__(None, None, None)
    with pytest.raises(RuntimeError, match="cannot resolve database read path"):
        runner._step_path(SimpleNamespace(active_db_path=lambda: None), {}, [])

    # _archive_service fallback via _archive_database and missing link error
    db4.register_tableset("linked", media_archive=archive4)
    archive4._archive_database = db4
    tableset, service = runner._archive_service(archive4, {})
    assert tableset.name == "linked" and service is not None
    orphan = MediaArchive("orphan")
    with pytest.raises(RuntimeError, match="not linked"):
        runner._archive_service(orphan, {})


def test_workflow_tableset_mapping_sheet_sink_media_reader_and_errors(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("n", "int"),
        ],
    )
    ts.register_view("v_items", "SELECT id FROM items")
    report = pipe.local_file("output/report.txt")

    def write_items(field: dict[str, WriteTable]) -> dict[str, int]:
        field["items"].replace_rows([{"id": "A", "n": 1}, {"id": "B", "n": 2}])
        return {"written": 2}

    def read_items(field: dict[str, ReadTable], report: Path) -> dict[str, int]:
        rows = field["items"].fetch_dicts()
        view_rows = field["v_items"].fetch_dicts()
        assert [row["id"] for row in view_rows] == ["A", "B"]
        report.write_text(",".join(row["id"] for row in rows), encoding="utf-8")
        return {"read": len(rows)}

    pipe.register_workflow(
        Workflow(
            "mapping",
            [
                Step("write_items", {}, {"field": ts}, write_items),
                Step("read_items", {"field": ts}, {"report": report}, read_items),
            ],
        )
    )
    result = pipe.run_workflow("mapping")
    assert result["steps"][0]["metrics"] == {"written": 2}
    assert report.resolve().read_text(encoding="utf-8") == "A,B"

    # SheetTabSink output asset path
    log_binds: list[str] = []

    class _SheetTab:
        asset_id = "gsheet:sheet/Report"
        kind = "gsheet"
        label = "Google Sheet: Report"
        tab_name = "Report"
        spreadsheet_id = "sheet"

        def describe_markdown(self, *, dev_mode: bool = False) -> str:
            return "sheet"

        def bind_log(self, log: Any) -> _SheetTab:
            log_binds.append("log")
            return self

        def bind_clock(self, clock: Any) -> _SheetTab:
            log_binds.append("clock")
            return self

        def write_rows(self, headers: list[Any], rows: list[Any]) -> dict[str, Any]:
            return {"published": True, "rows": len(rows)}

    tab = _SheetTab()

    def write_sheet(sheet: Any) -> dict[str, int]:
        assert isinstance(sheet, SheetTabSink)
        sheet.write_rows(["id"], [["A"]])
        return {"sheets": 1}

    pipe.register_workflow(
        Workflow("sheet", [Step("write_sheet", {}, {"sheet": tab}, write_sheet)])
    )
    assert pipe.run_workflow("sheet")["status"] == "completed"
    assert log_binds == ["log", "clock"]

    # Direct runner checks: metrics validation, build kwargs errors, source bind,
    # media reader input, Step asset rejection, keep-manifest edge paths.
    runner = WorkflowRunner(pipe, Workflow("scratch", []))
    metric_step = Step("metric_step", {}, {}, lambda: None)
    with pytest.raises(ValueError, match="non-mapping"):
        runner._validate_metrics(metric_step, 5)
    with pytest.raises(ValueError, match="non-string metric key"):
        runner._validate_metrics(metric_step, {1: 2})
    with pytest.raises(ValueError, match="must be int/float/str/bool"):
        runner._validate_metrics(metric_step, {"x": []})

    class _NoSignatureCallable:
        @property
        def __signature__(self):
            raise ValueError("no signature")

        def __call__(self) -> None:
            return None

    sigless_step = Step("sigless", {}, {}, _NoSignatureCallable())
    kwargs = runner._build_kwargs(
        sigless_step,
        {},
        StepConfig("sigless", {}),
        no_cache=False,
        ephemeral_outputs=False,
    )
    assert "config" in kwargs and "site" in kwargs and "cache" in kwargs
    extra_param_step = Step("extra_param", {}, {}, lambda missing, **kwargs: None)
    with pytest.raises(RuntimeError, match="unresolved parameter"):
        runner._build_kwargs(
            extra_param_step,
            {},
            StepConfig("extra_param", {}),
            no_cache=False,
            ephemeral_outputs=False,
        )

    class _RaisingClient:
        def bind_log(self, log: Any) -> None:
            raise RuntimeError("bind failed")

    assert isinstance(
        runner._resolve_asset_handle(
            _RaisingClient(),
            name="api",
            is_output=False,
            sessions={},
            read_resources=[],
            write_tables=[],
            config=StepConfig("s", {}),
        ),
        _RaisingClient,
    )

    archive = pipe.register_media_archive("media")
    ts_media = db.register_tableset("linked", media_archive=archive)
    media_reader = runner._resolve_asset_handle(
        archive,
        name="media",
        is_output=False,
        sessions={},
        read_resources=[],
        write_tables=[],
        config=StepConfig("s", {}),
    )
    assert isinstance(media_reader, MediaReader)
    assert ts_media.tables == {}
    with pytest.raises(TypeError, match="steps cannot be passed"):
        runner._resolve_asset_handle(
            metric_step,
            name="step",
            is_output=False,
            sessions={},
            read_resources=[],
            write_tables=[],
            config=StepConfig("s", {}),
        )

    # _quarantine_count branches
    fake_session = SimpleNamespace(path=None, database=SimpleNamespace(name="db"))
    assert runner._quarantine_count(fake_session) == 0  # type: ignore[arg-type]
    bad_path = tmp_path / "bad.sqlite"
    bad_path.write_text("not sqlite", encoding="utf-8")
    fake_session.path = bad_path
    assert runner._quarantine_count(fake_session) == 0  # type: ignore[arg-type]

    # _collect_keep_manifests no-manifest and folder-root branches
    folder = pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "unused"),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    no_manifest_step = Step(
        "no_manifest", {}, {"out": folder.subdir("output/none")}, lambda out: None
    )
    assert runner._collect_keep_manifests(no_manifest_step) == []
    root_dir = folder.subdir(".")
    root_path = root_dir.resolve()
    root_path.mkdir(parents=True, exist_ok=True)
    (root_path / ".keep_manifest.json").write_text(
        json.dumps({"version": 1, "paths": []}), encoding="utf-8"
    )
    root_step = Step("root_manifest", {}, {"out": root_dir}, lambda out: None)
    assert runner._collect_keep_manifests(root_step) == []
    # duplicate keep manifests merge
    runner._prune_keep_manifests(
        [(folder, "output/dup", ["a.csv"]), (folder, "output/dup", ["b.csv"])]
    )


def test_workflow_not_consumable_and_failure_log_push(tmp_path):
    pipe, _, _runner, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table_a = ts.register_table("a", schema=[FieldSpec("id", "str", pk=True)])
    ts.register_table("b", schema=[FieldSpec("id", "str", pk=True)])
    pipe.register_workflow(
        Workflow(
            "partial",
            [
                Step(
                    "write_a",
                    {},
                    {"a": table_a},
                    lambda a: (a.replace_rows([{"id": "A"}]), None)[1],
                )
            ],
        )
    )
    with pytest.raises(WorkflowError, match="not consumable"):
        pipe.run_workflow("partial")

    # Failure log push onto a registered cloud folder
    pipe2, _, sync_runner, _ = _pipe(tmp_path / "p2", logs_dir="gdrive/logs")
    pipe2.register_cloud_folder(
        FakeProvider(sync_runner, "unused"),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    report = pipe2.local_file("output/report.txt")

    def boom(report: Path) -> None:
        raise RuntimeError("push-logs")

    pipe2.register_workflow(Workflow("boom", [Step("boom", {}, {"report": report}, boom)]))
    with pytest.raises(RuntimeError, match="push-logs"):
        pipe2.run_workflow("boom")
    logs_dir = pipe2.log.logs_dir
    assert any(
        call[0] == "to" and call[1] == str(logs_dir) and call[2] == "prod"
        for call in sync_runner.calls
    )


def test_fetch_live_source_dated_dir_and_single_file_freshness(tmp_path):
    pipe, _, _, clock = _pipe(tmp_path)
    live_dir = pipe.local_dir("pulls")
    calls: list[Path] = []

    class _ZipApi:
        asset_id = "api:zip"
        kind = "api"
        label = "Zip API"

        def get_zip(self, dest: Path) -> Path:
            calls.append(dest)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(b"zip-bytes")
            return dest

    step = fetch_live_source("get_live", api=_ZipApi(), target=live_dir, default_refresh=False)
    pipe.register_workflow(Workflow("live_dir", [step]))
    first = pipe.run_workflow("live_dir")
    expected = live_dir.resolve() / "2026-01-01.zip"
    assert calls == [expected]
    assert first["steps"][0]["metrics"]["fetched"] == 1
    assert expected.exists()
    second = pipe.run_workflow("live_dir")
    assert second["steps"][0]["metrics"]["skipped"] == 1
    assert calls == [expected]
    assert "FETCH_REUSED_TODAY" in _log_codes(pipe)
    third = pipe.run_workflow("live_dir", overrides={"refresh": True})
    assert third["steps"][0]["metrics"]["fetched"] == 1
    assert len(calls) == 2

    # LocalFile freshness uses envelope fetched_at or mtime.
    single = pipe.local_file("inputs/ref.json")
    single_path = single.resolve()
    single_path.parent.mkdir(parents=True, exist_ok=True)
    single_path.write_text(
        json.dumps({"fetched_at": "2025-12-31T00:00:00+00:00"}), encoding="utf-8"
    )
    single_calls: list[Path] = []

    class _FileApi:
        asset_id = "api:file"
        kind = "api"
        label = "File API"

        def fetch(self, dest: Path) -> None:
            single_calls.append(dest)
            dest.write_text(
                json.dumps({"fetched_at": "2026-01-01T00:00:00+00:00"}),
                encoding="utf-8",
            )

    pipe.register_workflow(
        Workflow(
            "live_file",
            [fetch_live_source("get_file", api=_FileApi(), target=single)],
        )
    )
    stale = pipe.run_workflow("live_file")
    assert stale["steps"][0]["metrics"]["fetched"] == 1
    assert single_calls == [single_path]
    fresh = pipe.run_workflow("live_file")
    assert fresh["steps"][0]["metrics"]["skipped"] == 1
    assert len(single_calls) == 1
    # Advance clock to next day: same envelope is stale again.
    clock.tick(86_400)
    next_day = pipe.run_workflow("live_file")
    assert next_day["steps"][0]["metrics"]["fetched"] == 1
    assert len(single_calls) == 2


def test_workflow_sheet_tab_inherits_dev_mode_and_data_root_preview(tmp_path):
    from eco_pipeline.gsheets import GoogleSheetTab

    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = Pipeline(
        tmp_path / "data",
        run_label="sheet-dev",
        dev_mode=True,
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    folder = pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "unused"),
        "gdrive",
        "prod-remote",
        dev_remote_id="dev-remote",
    )
    tab = GoogleSheetTab(object(), "prod-sheet", "Raw data")  # dev_mode False by default

    def write_sheet(sheet: Any) -> dict[str, int]:
        result = sheet.write_rows(["id"], [["A"]])
        assert result["published"] is False
        return {"sheets": 1}

    pipe.register_workflow(
        Workflow("sheet_dev", [Step("write_sheet", {}, {"sheet": tab}, write_sheet)])
    )
    pipe.run_workflow("sheet_dev")
    assert tab.dev_mode is True
    preview = tab._preview_path()
    expected_root = folder.local_dir / "output" / "_sheets_preview"
    assert preview == expected_root / "Raw data.csv"
    assert preview.is_file()
    assert preview.is_relative_to(tmp_path / "data")

    # No cloud folder registered: preview still stays under data_root, not CWD.
    pipe2 = Pipeline(
        tmp_path / "data2",
        run_label="sheet-dev2",
        dev_mode=True,
        release_adapter_factory=FakeReleaseAdapterFactory(tmp_path / "releases2"),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    tab2 = GoogleSheetTab(object(), "prod-sheet", "Raw data")
    pipe2.register_workflow(
        Workflow(
            "sheet_dev2",
            [
                Step(
                    "write_sheet",
                    {},
                    {"sheet": tab2},
                    lambda sheet: sheet.write_rows(["id"], [["A"]]),
                )
            ],
        )
    )
    pipe2.run_workflow("sheet_dev2")
    assert tab2._preview_path().is_relative_to(tmp_path / "data2")


def test_nested_keep_manifests_prune_and_cleanup(tmp_path):
    pipe, _, runner, _ = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(
        FakeProvider(runner, "unused"),
        "gdrive",
        "prod",
        dev_remote_id="dev",
    )
    runner.remote_files = {
        "output/2025/site_reports": ["keep.csv", "stale.csv"],
        "output/2026/site_reports": ["new.csv"],
    }
    output_root = folder.subdir("output")

    def write_reports(out: Path) -> None:
        year_dir = out / "2025" / "site_reports"
        year_dir.mkdir(parents=True, exist_ok=True)
        (year_dir / "keep.csv").write_text("a,b\n", encoding="utf-8")
        manifest = year_dir / ".keep_manifest.json"
        manifest.write_text(json.dumps({"version": 1, "paths": ["keep.csv"]}), encoding="utf-8")

    pipe.register_workflow(
        Workflow(
            "reports",
            [Step("write_reports", {}, {"out": output_root}, write_reports)],
        )
    )
    pipe.run_workflow("reports")
    assert ("delete", "prod", "output/2025/site_reports/stale.csv") in runner.calls
    assert not any(
        call[0] == "delete" and call[2].startswith("output/2026/") for call in runner.calls
    )
    assert not (output_root.resolve() / "2025" / "site_reports" / ".keep_manifest.json").exists()

    # Failure cleanup removes manifests written by earlier successful steps.
    def write_manifest(out: Path) -> None:
        year_dir = out / "2027" / "site_reports"
        year_dir.mkdir(parents=True, exist_ok=True)
        (year_dir / ".keep_manifest.json").write_text(
            json.dumps({"version": 1, "paths": []}), encoding="utf-8"
        )

    def fail() -> None:
        raise RuntimeError("later failure")

    pipe.register_workflow(
        Workflow(
            "failing_reports",
            [
                Step("write_manifest", {}, {"out": output_root}, write_manifest),
                Step("fail", {}, {}, fail),
            ],
        )
    )
    with pytest.raises(RuntimeError, match="later failure"):
        pipe.run_workflow("failing_reports")
    assert not (output_root.resolve() / "2027" / "site_reports" / ".keep_manifest.json").exists()


def test_workflow_reads_database_media_index_system_table(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=True,
    )
    ts.load_all()
    report = pipe.local_file("output/media_index.txt")

    def inspect_index(media_index: ReadTable, report: Path) -> dict[str, int]:
        rows = media_index.fetch_dicts()
        report.write_text(str(len(rows)), encoding="utf-8")
        return {"rows": len(rows)}

    pipe.register_workflow(
        Workflow(
            "inspect",
            [
                Step(
                    "inspect_index",
                    {"media_index": db.media_index_table},
                    {"report": report},
                    inspect_index,
                )
            ],
        )
    )
    result = pipe.run_workflow("inspect")
    assert result["steps"][0]["metrics"] == {"rows": 0}
    assert report.resolve().read_text(encoding="utf-8") == "0"


def test_read_only_input_database_not_opened_for_write_or_published(tmp_path):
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
        run_label="read-only",
        release_adapter_factory=_Factory(),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db = pipe.register_database(
        "records",
        db_id="primary",
        publish_to_github=True,
        github_repo="o/r",
        github_token="tok",  # noqa: S106 - fake credential
    )
    ts = db.register_tableset("field")
    table = ts.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True)],
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=True,
    )
    ts.load_all()
    events.clear()
    report = pipe.local_file("output/report.txt")

    def summarize(items: ReadTable, report: Path) -> dict[str, int]:
        rows = items.fetch_dicts()
        report.write_text(",".join(row["id"] for row in rows), encoding="utf-8")
        return {"rows": len(rows)}

    pipe.register_workflow(
        Workflow(
            "read_only",
            [Step("summarize", {"items": table}, {"report": report}, summarize)],
        )
    )
    pipe.run_workflow("read_only")
    assert events == []
    assert report.resolve().read_text(encoding="utf-8") == "A"
    db_path = db.active_db_path()
    assert db_path is not None
    assert not Path(str(db_path) + ".wf-bak").exists()
