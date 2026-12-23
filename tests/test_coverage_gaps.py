"""Additional edge-case coverage for Wave 2 modules (offline, deterministic)."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import subprocess
import zipfile
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from eco_pipeline.cache import StepCache
from eco_pipeline.config import (
    ConfigError,
    ConfigField,
    ConfigRegistrationError,
    ConfigStore,
    SiteConfig,
    StepConfig,
    UnknownConfigKeyError,
    coerce_config_value,
    ensure_config_field_compatible,
    resolve_config_value,
)
from eco_pipeline.database import (
    Database,
    MediaReader,
    MediaWriter,
    RawSlice,
    RawSliceHandle,
    ReadTable,
    SheetTabSink,
    WriteTable,
    _adapter_db_path,
)
from eco_pipeline.describe import (
    _asset_description,
    _code_default,
    _mermaid_id,
    describe_database,
    describe_pipeline_asset_method,
)
from eco_pipeline.folders import CloudFolder, GoogleDrive, LocalFile
from eco_pipeline.interfaces import FieldSpec, ZippedCSV
from eco_pipeline.media import MediaArchive
from eco_pipeline.pipeline import Pipeline, _git_head, _LocalFactory
from eco_pipeline.rclone import RcloneSyncRunner
from eco_pipeline.steps import (
    Step,
    _callable_accepts,
    archive_media,
    fetch_live_source,
    load_standard_tables,
    stage_raw,
)
from eco_pipeline.tables import TableSet, _newest_zip_pks
from eco_pipeline.workflow import (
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
    ScriptedLiveAdapter,
)


def _pipe(tmp_path, **kwargs):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    runner = FakeSyncRunner()
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="coverage",
        release_adapter_factory=factory,
        sync_runner=runner,
        clock=clock,
        **kwargs,
    )
    return pipe, factory, runner, clock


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


# -- config / cache edge coverage -------------------------------------------


def test_config_validation_coercion_and_canonical_edges(tmp_path):
    with pytest.raises(ConfigError, match="must match"):
        ConfigField("Bad-Key", "str")
    with pytest.raises(ConfigError, match="required must be a bool"):
        ConfigField("x", "str", required=1)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="choices must be a tuple"):
        ConfigField("x", "str", choices=["a"])  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="choices must not be empty"):
        ConfigField("x", "str", choices=())
    with pytest.raises(ConfigError, match="wants str"):
        coerce_config_value(ConfigField("s", "str"), 1)
    with pytest.raises(ConfigError, match="wants int"):
        coerce_config_value(ConfigField("i", "int"), "abc")
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), True)
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), "abc")
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), object())
    with pytest.raises(ConfigError, match="wants str_list"):
        coerce_config_value(ConfigField("l", "str_list"), ["A", 1])
    with pytest.raises(ConfigError, match="wants str_list"):
        coerce_config_value(ConfigField("l", "str_list"), 5)
    with pytest.raises(ConfigError, match="unknown config field type"):
        coerce_config_value(
            SimpleNamespace(name="x", type="bogus", default=None, required=False, choices=None), 1
        )
    assert (
        coerce_config_value(ConfigField("d", "date"), dt.datetime(2026, 7, 5, 12, tzinfo=dt.UTC))
        == "2026-07-05"
    )
    assert (
        coerce_config_value(ConfigField("d", "date"), "today")
        == dt.datetime.now(dt.UTC).date().isoformat()
    )
    with pytest.raises(ConfigError, match="not one of"):
        resolve_config_value(ConfigField("mode", "str", choices=("a", "b")), "c")

    with pytest.raises(ConfigError, match="non-finite"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"f": float("nan")})
    with pytest.raises(ConfigError, match="keys must be strings"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"m": {1: "x"}})
    with pytest.raises(ConfigError, match="eco_pipeline_repo"):
        SiteConfig(org_name="X", client_repo="a/b", eco_pipeline_repo="bad")
    with pytest.raises(ConfigError, match="rules must be a mapping"):
        SiteConfig(org_name="X", client_repo="a/b", rules=[1])  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="rule key"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"Bad": 1})
    site = SiteConfig(org_name="X", client_repo="a/b", logo_path="logo.png")  # type: ignore[arg-type]
    assert isinstance(site.logo_path, Path)

    standalone = StepConfig({"a": 1})
    assert len(standalone) == 1 and standalone.step_name == ""
    with pytest.raises(TypeError, match="either"):
        StepConfig({"a": 1}, {"b": 2})
    assert "StepConfig" in repr(standalone)
    schema = {"a": ConfigField("a", "str", default="x")}
    cfg = StepConfig("s", {"a": "x"}, schema=schema)
    assert cfg.schema["a"].name == "a"
    complex_cfg = StepConfig(
        "s",
        {"items": [1, 2], "day": dt.date(2026, 1, 2), "ts": dt.datetime(2026, 1, 2)},
    )
    assert len(complex_cfg.digest()) == 64

    store = ConfigStore(tmp_path, dev_mode=False)
    with sqlite3.connect(store.path) as conn:
        conn.execute("INSERT INTO step_config_values VALUES ('s', 'bad', 'not-json', 't')")
    assert store.raw_values()[("s", "bad")] == "not-json"
    store.set_values({}, updated_at="t")
    assert store.delete_keys([]) == 0

    with pytest.raises(ConfigRegistrationError, match="conflicting choices"):
        ensure_config_field_compatible(
            ConfigField("k", "str", choices=("a", "b")),
            ConfigField("k", "str", choices=("a", "c")),
        )


def test_cache_digest_all_types_and_empty_salt(tmp_path):
    values = [None, True, 1.5, {"b": 1, "a": 2}, [1, 2], {1, 2}, object()]
    first = StepCache.digest(*values)
    assert first == StepCache.digest(*values)
    assert len(first) == 64
    cache = StepCache(tmp_path, step_name="s", salt="")
    assert cache.is_fresh("k", "d") is False
    cache.record("k", "d")
    assert cache.is_fresh("k", "d") is True


# -- database/handles/pipeline/describe/folders edges -----------------------


def test_database_and_handles_edge_paths(tmp_path):
    assert _adapter_db_path(object()) is None
    with pytest.raises(ValueError, match="non-empty name"):
        Database("", "db", object(), clock=ManualClock(), log=object())
    pipe, _factory, _, clock = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    assert db.db_id == "primary" and db.log is pipe.log and db.clock is clock
    assert db.media_archive is None and db.tablesets["field"] is ts
    with pytest.raises(ValueError, match="unknown tableset"):
        db.tableset("nope")
    with pytest.raises(ValueError, match="non-empty name"):
        db.register_tableset("")
    with db.read_path() as path:
        assert isinstance(path, Path)
    with db.write_path(defer_publish=False) as path:
        assert isinstance(path, Path)
    db.load_all()  # empty tablesets: no-op loop
    assert db.is_consumable() is False
    assert ts.db_id == "primary"
    assert ts.tables == {} and ts.views == {}
    assert "No tables registered" in ts.describe_markdown()

    # TableSet view validation / selection / asset properties
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    with pytest.raises(ValueError, match="already has view"):
        ts.register_view("v", "SELECT 1")
        ts.register_view("v", "SELECT 1")
    with pytest.raises(ValueError, match="must match"):
        ts.register_view("bad-name", "SELECT 1")
    with pytest.raises(ValueError, match="needs SQL"):
        ts.register_view("v2", "")
    assert ts.tables["items"] is table and table.schema == table.spec
    assert table.label == "Table: items"
    assert ts._select_tables(None) == [table]
    assert ts._select_tables(["items"]) == [table]
    with pytest.raises(ValueError, match="unknown table"):
        ts._select_tables(["nope"])
    with pytest.raises(ValueError, match="unknown table"):
        ts._select_tables([object()])

    # RawSlice validation + handle fallback / connection without session callback
    with pytest.raises(ValueError, match="non-empty name"):
        RawSlice("")
    raw = RawSlice("items", database=db)
    handle = RawSliceHandle(raw)
    assert handle._tableset() is ts
    with handle.connection() as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
    raw_with_table = RawSlice("listed", tables=[table], database=db)
    listed_handle = RawSliceHandle(raw_with_table)
    assert listed_handle.stage_raw() == {"staged": 0}
    assert listed_handle.load_standard_tables() == {"rows": 0}
    # direct tables argument grouping path
    assert handle.stage_raw([table], frozen_only=True) == {"staged": 0}
    assert handle.load_standard_tables([table]) == {"rows": 0}

    # ReadTable view/no-spec fallback + unresolved path
    db_path = db.active_db_path()
    assert db_path is not None
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE VIEW IF NOT EXISTS v_items AS SELECT id FROM items")
    view_reader = ReadTable("v_items", db_path=db_path)
    assert view_reader.fetch_dicts() == []
    with pytest.raises(RuntimeError, match="cannot resolve database path"):
        ReadTable(object())
    table_reader = ReadTable(table)
    assert table_reader.db_path == db_path
    table_reader.close()

    # WriteTable validation/media ref/no-pk/finalize empty/unresolved path
    media_table = ts.register_table(
        "media_items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
    )
    writer = WriteTable(media_table, db_path=db_path, clock=clock)
    writer.upsert_rows([{"id": "A", "photo": "p.jpg"}])
    media_id = writer.conn.execute("SELECT photo FROM media_items").fetchone()[0]
    assert isinstance(media_id, int)
    writer.upsert_rows([{"id": "B", "photo": media_id}])
    writer.close()
    with pytest.raises(ValueError, match="must be a mapping"):
        WriteTable(media_table, db_path=db_path).replace_rows([[1]])  # type: ignore[list-item]
    with pytest.raises(ValueError, match="duplicate primary key"):
        WriteTable(media_table, db_path=db_path).replace_rows([{"id": "A"}, {"id": "A"}])
    with pytest.raises(RuntimeError, match="cannot resolve database path"):
        _ = WriteTable(SimpleNamespace(name="loose", spec=[])).conn
    no_pk_table = ts.register_table("loose", schema=[FieldSpec("x", "str")])
    no_pk_writer = WriteTable(no_pk_table, db_path=db_path)
    no_pk_writer.upsert_rows([{"x": "a"}, {"x": "b"}])
    no_pk_writer.close()
    unused = WriteTable(no_pk_table, db_path=db_path)
    assert unused.finalize("unused") is None
    unused.close()

    # ReadTable/MediaReader/MediaWriter/SheetTabSink small surfaces
    class _Service:
        def serve(self, ref: int | str):
            return SimpleNamespace(blob_hash="fallback") if ref == "x" else None

    reader = MediaReader(_Service())
    assert reader.archive_id is None
    assert reader.blob_hash("x") == "fallback"
    assert reader.blob_hash("y") is None

    calls: list[tuple[Any, ...]] = []

    class _WriterService:
        def backfill(self, **kwargs: Any):
            calls.append(tuple(sorted(kwargs.items())))
            return SimpleNamespace(inserted=0, updated=0)

    writer_handle = MediaWriter(_WriterService())
    writer_handle.retry()
    assert calls

    class _Tab:
        tab_name = "Report"
        spreadsheet_id = "sheet"

        def write_rows(self, headers: list[Any], rows: list[Any]):
            return None

    sink = SheetTabSink(_Tab())
    assert sink.tab_name == "Report"


def test_pipeline_registration_lifecycle_and_config_edges(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="SiteConfig instance"):
        _pipe(tmp_path)[0].register_site_config(object())  # type: ignore[arg-type]
    assert _git_head(None) is None
    assert _git_head(tmp_path / "missing-repo") is None

    pipe, _factory, _, _ = _pipe(tmp_path)
    with pytest.raises(ValueError, match="unknown database"):
        pipe.database("nope")
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_database("records", db_id="primary")
        pipe.register_database("records", db_id="primary")
    with pytest.raises(ValueError, match="invalid archive_id"):
        pipe.register_media_archive("Bad_Id")

    local = _LocalFactory(tmp_path / "data", dev_mode=True)
    (tmp_path / "data" / "db" / ".dev_sandbox").mkdir(parents=True)
    (tmp_path / "data" / "db" / ".dev_sandbox" / "x.dev.sqlite").write_bytes(b"")
    assert local.exists("x") is True

    # dirty-tree clean guards on registration paths without injected factory
    from eco_pipeline.local_adapter import LocalReleaseAdapter

    clean_repo = _temp_git_repo(tmp_path)
    no_factory = Pipeline(tmp_path / "data2", run_label="clean", clock=ManualClock())
    no_factory.register_site_config(SiteConfig(org_name="X", client_repo="a/b"))

    def fake_build_handle(self, db_id, **kwargs):
        return LocalReleaseAdapter(tmp_path / "data2" / "db" / f"{db_id}.sqlite", db_id=db_id)

    def fake_factory_for(self, **kwargs):
        return lambda db_id: LocalReleaseAdapter(
            tmp_path / "data2" / "db" / f"{db_id}.sqlite", db_id=db_id
        )

    monkeypatch.setattr(Pipeline, "_build_handle", fake_build_handle)
    monkeypatch.setattr(Pipeline, "_factory_for", fake_factory_for)
    legacy = no_factory.register_tableset(
        "legacy",
        db_id="legacy-db",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    assert legacy.name == "legacy"
    no_factory.register_database(
        "dirty_db",
        db_id="dirty-db",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    no_factory.register_media_archive(
        "clean-media",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    dirty_repo = _temp_git_repo(tmp_path, dirty=True)
    with pytest.raises(Exception, match="dirty tree"):
        no_factory.register_database(
            "dirty_refused",
            db_id="dirty-refused",
            publish_to_github=True,
            github_token="tok",  # noqa: S106 - fake credential
            code_repo_path=dirty_repo,
        )

    # binder seam + set order + run_all paths
    class _BindProvider(FakeProvider):
        def bind_runner(self, runner: Any = None) -> Any:
            self.bound = runner
            return runner

    provider = _BindProvider(FakeSyncRunner(), "unused")
    pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    assert provider.bound is pipe._sync_runner

    db = pipe.register_database("records2", db_id="records2")
    ts1 = db.register_tableset("first")
    ts2 = db.register_tableset("second")
    pipe.set_tableset_order("first", "second")
    assert [ts.name for ts in pipe._ordered_tablesets()] == ["first", "second"]
    with pytest.raises(ValueError, match="every registered tableset exactly once"):
        pipe.set_tableset_order("first")

    # run_all with unknown tableset still performs exit sync
    with pytest.raises(ValueError, match="unknown tableset"):
        pipe.run_all(tablesets=["missing"])
    # run_all loads a simple tableset successfully
    ts1_table = ts1.register_table("t", schema=[FieldSpec("id", "str", pk=True)])
    ts1_table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    pipe.run_all(tablesets=["first"])
    assert pipe.tableset("first") is ts1 and pipe.tableset("second") is ts2

    # step/workflow registration errors
    step_a = Step("a", {}, {}, lambda: None)
    pipe.register_step(step_a)
    assert pipe.steps["a"] is step_a
    with pytest.raises(ConfigRegistrationError, match="already registered"):
        pipe.register_step(Step("a", {}, {}, lambda: None))
    with pytest.raises(ValueError, match="Workflow instance"):
        pipe.register_workflow(object())
    pipe.register_workflow(Workflow("wf", [step_a]))
    with pytest.raises(ConfigRegistrationError, match="already registered"):
        pipe.register_workflow(Workflow("wf", [step_a]))
    with pytest.raises(ValueError, match="unknown workflow"):
        pipe.workflow("nope")

    # config errors on pipeline API
    with pytest.raises(UnknownConfigKeyError, match="invalid config key"):
        pipe.set_config({"": "x"})
    required_step = Step(
        "req",
        {},
        {},
        lambda config: None,
        config={"needed": ConfigField("needed", "str", required=True)},
    )
    pipe.register_step(required_step)
    with pytest.raises(ValueError, match="required config"):
        pipe.set_config({"needed": ""})
    pipe.set_config({})  # empty update no-op
    with pytest.raises(UnknownConfigKeyError, match="unknown step"):
        pipe.reset_config("nope.any")
    with pytest.raises(UnknownConfigKeyError, match="unknown config key"):
        pipe.reset_config("missing")
    pipe._store().set_value("ghost", "old_key", 1, updated_at="t")
    pipe.reset_config("old_key")
    assert pipe._store().raw_values() == {}

    # prune_remote_dir unsafe keep/path filters
    folder = pipe.cloud_folder("gdrive")
    with pytest.raises(ValueError, match="unsafe keep entry"):
        pipe.prune_remote_dir(folder, "output/x", ["a/../b"])
    pipe._sync_runner.remote_files = {"output/x": ["../evil", "keep.csv"]}
    deleted = pipe.prune_remote_dir(folder, "output/x", ["keep.csv"])
    assert deleted == []

    # Database.publish falls back to save() when no publish()
    events: list[str] = []

    class _SaveAdapter:
        def save(self):
            events.append("save")

    save_db = Database(
        "save",
        "save",
        _SaveAdapter(),
        clock=ManualClock(),
        log=pipe.log,
    )
    save_db.publish()
    assert events == ["save"]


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

    pipe, _, _, _ = _pipe(tmp_path)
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


def test_folders_google_drive_and_local_asset_edges(tmp_path):
    with pytest.raises(ValueError, match="must be relative"):
        LocalFile("/abs/file", data_root=tmp_path)
    with pytest.raises(ValueError, match="escapes its root"):
        LocalFile("../escape", data_root=tmp_path)
    with pytest.raises(ValueError, match="needs a folder"):
        LocalFile("x")
    asset = LocalFile("file.txt", data_root=tmp_path)
    assert asset.path == tmp_path / "file.txt"
    asset.data_root = None
    with pytest.raises(RuntimeError, match="no resolvable root"):
        asset.resolve()

    class _Provider(FakeProvider):
        pass

    provider = _Provider(FakeSyncRunner(), "unused")
    with pytest.raises(ValueError, match="non-empty remote_id"):
        CloudFolder(provider, "gdrive", "", data_root=tmp_path)
    with pytest.raises(ValueError, match="unknown sync_type"):
        CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="bogus")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="project-relative"):
        CloudFolder(provider, "/abs", "r", data_root=tmp_path)
    push_only = CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="push")
    push_only.pull()
    push_only.sync()
    pull_only = CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="pull")
    pull_only.push()

    # GoogleDrive config path derived from runner, token errors, config identity errors
    runner = RcloneSyncRunner(config_path=tmp_path / "runner.conf")
    drive = GoogleDrive({}, runner=runner)
    assert drive._config_file() == tmp_path / "runner.conf"
    bad_json = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": "not-json",
        },
        runner=FakeSyncRunner(),
    )
    with pytest.raises(RuntimeError, match="not JSON"):
        bad_json._render_config()
    no_refresh = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": "{}",
        },
        runner=FakeSyncRunner(),
    )
    with pytest.raises(RuntimeError, match="no refresh_token"):
        no_refresh._render_config()
    assert bad_json._config_identity("client_id = x\nclient_secret = y\ntoken = not-json") is None
    assert no_refresh._config_identity("client_id = x\nclient_secret = y\ntoken = {}") is None
    existing_conf = tmp_path / "existing.conf"
    existing_conf.write_text("[gdrive]\n", encoding="utf-8")
    empty_drive = GoogleDrive({}, runner=FakeSyncRunner(), config_path=existing_conf)
    empty_drive._ensure_configured()

    calls: list[list[str]] = []

    def fake_run(cmd: list[str], timeout: int):
        calls.append(cmd)
        return SimpleNamespace(returncode=0, stdout="a.csv\nsub/b.csv\n", stderr="")

    live_runner = RcloneSyncRunner(config_path=tmp_path / "live.conf", run=fake_run)
    live = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": '{"refresh_token": "rt"}',
        },
        runner=live_runner,
        config_path=tmp_path / "live.conf",
    )
    live.delete_remote("remote", "x/y")
    assert live.list_remote_files("remote", "x") == ["a.csv", "sub/b.csv"]
    assert len(calls) == 2


# -- media edge coverage ----------------------------------------------------


def test_media_blob_hash_export_and_legacy_max_age(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    adapter_calls: list[tuple[str, Any]] = []

    class _LegacyAdapter:
        def download(self, name, dest, captured_at=None):
            adapter_calls.append((name, captured_at))
            dest.write_bytes(b"data")
            return True

    archive = pipe.register_media_archive(
        "media",
        source_adapter=_LegacyAdapter(),
        max_archive_bytes=10_000,
    )
    assert "Media archive" in archive.describe_markdown()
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
    export_dir = tmp_path / "exported"
    report = ts.media.backfill(max_age_days=5, export_new_dir=export_dir)
    assert report.inserted == 1
    assert adapter_calls == [("p.jpg", None)]
    assert (export_dir / "p.jpg").read_bytes() == b"data"
    assert ts.media.blob_hash("p.jpg") is not None
    assert ts.media.blob_hash(1) == ts.media.blob_hash("p.jpg")
    assert ts.media.blob_hash("missing.jpg") is None
    assert ts.media.blob_hash(999) is None
    assert ts.media.blob_hash(True) is None
    # retry accepts runtime max_age_days path
    ts.media.backfill(names=["p.jpg"], only_statuses=("missing", "placeholder"))
    ts.media.retry()


# -- table lifecycle edge coverage -----------------------------------------


def test_tables_edges_stage_transform_views_and_validation(tmp_path):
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
    val = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "d": "bad-date"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "d": row["d"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        on_error="quarantine",
        frozen=False,
    )
    ts.register_view("v_items", "SELECT id FROM items")
    with pytest.raises(ValueError, match="needs a string branch"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            branch=1,  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="FileSource"):
        table.register_data_source(
            version="v2",
            source=object(),  # type: ignore[arg-type]
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            frozen=False,
        )
    with pytest.raises(ValueError, match="callable pk_rule"):
        table.register_data_source(
            version="v2", source=DictSource([]), pk_rule=1, map_fn=lambda rows: [], frozen=False
        )
    with pytest.raises(ValueError, match="callable map_fn"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=1,
            frozen=False,
        )
    with pytest.raises(ValueError, match="unknown on_error"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            on_error="bad",  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="unknown on_orphan"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            on_orphan="bad",  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="load order takes DataSources"):
        table.data_source_load_order(object())  # type: ignore[arg-type]
    assert val.version == "v1" and val.branch == "" and val.is_frozen() is False
    assert val.source.load_records() is not None

    # direct stage_raw / transform_staged / no-op / frozen filter
    report = ts.stage_raw()
    assert report.kind == "ingest"
    assert ts.stage_raw(frozen_only=True).batch_id is None
    from eco_pipeline.rawstore import ensure_schema

    memory = sqlite3.connect(":memory:")
    try:
        ensure_schema(memory)
        assert ts._latest_unreconciled_ingest(memory, "items") is None
    finally:
        memory.close()
    transformed = ts.transform_staged()
    assert transformed is not None
    # second transform is a no-op without a new ingest
    assert ts.transform_staged().batch_id is None
    # table.load_all_data_sources and schema alias
    ts2 = db.register_tableset("second")
    table2 = ts2.register_table("other", schema=[FieldSpec("id", "str", pk=True)])
    src2 = table2.register_data_source(
        version="v1",
        source=DictSource([{"id": "B"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    table2.load_all_data_sources()
    table2.data_source_load_order(src2)

    # managed write validation edge errors
    managed_ts = db.register_tableset("managed")
    managed = managed_ts.register_table(
        "managed",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("n", "int"),
        ],
    )
    managed.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "n": 1}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: rows,
        frozen=False,
    )
    with managed_ts.write_connection() as conn:
        conn.execute("DROP TABLE IF EXISTS managed")
        conn.execute("CREATE TABLE managed (id TEXT, n INTEGER)")
        conn.execute("INSERT INTO managed VALUES (NULL, 1)")
    with pytest.raises(ValueError, match="NULL"):
        managed_ts.record_managed_write("managed", inserted=1)
    with managed_ts.write_connection() as conn:
        conn.execute("DELETE FROM managed")
        conn.execute("INSERT INTO managed VALUES ('A', 1)")
        conn.execute("INSERT INTO managed VALUES ('A', 2)")
    with pytest.raises(ValueError, match="duplicate primary key"):
        managed_ts.record_managed_write("managed", inserted=2)
    with pytest.raises(ValueError, match="non-negative int"):
        managed_ts.record_managed_write("managed", inserted=-1)
    assert managed.name == "managed"

    # write_connection __exit__ outside context error
    writer_conn = TableSet._WriteConnection(managed_ts)
    with pytest.raises(RuntimeError, match="outside its context"):
        writer_conn.__exit__(None, None, None)


def test_newest_zip_pk_errors_and_staged_records_source(tmp_path):
    missing = tmp_path / "missing.zip"
    with pytest.raises(ValueError, match="zip not found"):
        _newest_zip_pks(missing, "x.csv", lambda row: row["id"])
    good = tmp_path / "good.zip"
    with zipfile.ZipFile(good, "w") as archive:
        archive.writestr("data.csv", "id\nA\n")
    with pytest.raises(ValueError, match="not in zip"):
        _newest_zip_pks(good, "other.csv", lambda row: row["id"])
    with pytest.raises(ValueError, match="pk_rule failed"):
        _newest_zip_pks(good, "data.csv", lambda row: (_ for _ in ()).throw(RuntimeError("bad")))

    # network-free staged source reading ZippedCSV dated dirs / error branches
    from eco_pipeline.tables import _StagedRecordsSource

    folder = tmp_path / "drive"
    dated = folder / "pulls"
    dated.mkdir(parents=True)
    zip_path = dated / "2026-01-01.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("data.csv", "id\nA\n")
    live = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="data.csv",
        fetch_rule="one_per_day",
    )
    rows = list(_StagedRecordsSource(live).load_records())
    assert rows == [{"id": "A"}]
    no_csv = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="",
        fetch_rule="one_per_day",
    )
    with pytest.raises(ValueError, match="needs csv_file"):
        list(_StagedRecordsSource(no_csv).load_records())
    empty_dir = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(folder / "empty"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="data.csv",
        fetch_rule="one_per_day",
    )
    with pytest.raises(FileNotFoundError, match="no staged zip"):
        list(_StagedRecordsSource(empty_dir).load_records())
    wrong_member = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="missing.csv",
        fetch_rule="one_per_day",
    )
    with pytest.raises(ValueError, match="not in zip"):
        list(_StagedRecordsSource(wrong_member).load_records())


# -- steps edge coverage ----------------------------------------------------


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
    target_path.write_text("existing", encoding="utf-8")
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


# -- workflow edge coverage -------------------------------------------------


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
        assert "v_items" in field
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
