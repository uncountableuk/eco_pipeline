"""Database/TableSet/Table hierarchy, local assets and table handles."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from eco_pipeline.config import SiteConfig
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
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.rawstore import ensure_schema
from tests.fakes import (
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
        run_label="db-assets",
        release_adapter_factory=factory,
        sync_runner=runner,
        clock=clock,
        **kwargs,
    )
    return pipe, factory, runner, clock


def test_database_tableset_hierarchy_and_lookup(tmp_path):
    pipe, _factory, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    field_data = db.register_tableset("field_data")
    reference = db.register_tableset("reference")
    samples = field_data.register_table(
        "samples",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("name", "str"),
        ],
    )
    ref = reference.register_table("ref_species", schema=[FieldSpec("code", "str", pk=True)])
    field_data.register_view("v_samples", "SELECT id FROM samples")

    assert pipe.database("records") is db
    assert db.tableset("field_data") is field_data
    assert pipe.tableset("field_data") is field_data
    assert pipe.tableset("reference") is reference
    assert samples.database is db
    assert samples.tableset is field_data
    assert samples.kind == "table" and field_data.kind == "tableset"
    assert samples.asset_id == "db:records/table:samples"
    assert ref.asset_id == "db:records/table:ref_species"
    assert field_data.asset_id == "db:records/tableset:field_data"
    md = samples.describe_markdown()
    assert "samples" in md and "| id | str | no | yes |" in md
    assert "v_samples" in field_data.describe_markdown()
    assert db.describe_markdown()
    with pytest.raises(ValueError, match="already registered"):
        db.register_tableset("field_data")
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_tableset("field_data", db_id="other")


def test_legacy_tableset_identity_and_shared_database(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    ts = pipe.register_tableset("legacy_ts", db_id="legacy-db")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    assert pipe.tableset("legacy_ts") is ts
    assert table.tableset is ts
    assert table.database is ts.database
    assert ts.handle is ts.database.handle


def test_site_config_registration_and_github_repo_defaults(tmp_path):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = Pipeline(
        tmp_path / "data",
        run_label="site",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    default_site = pipe.site_config
    assert default_site.rules == {}
    with pytest.raises(RuntimeError, match="SiteConfig is not registered"):
        pipe.get_client_repo_name()
    assert pipe.get_eco_pipeline_repo_name() == "uncountableuk/eco_pipeline"
    site = SiteConfig(
        org_name="Meadow Trust",
        client_repo="meadow/trust-data",
        eco_pipeline_repo="fork/engine",
        rules={"min_individuals": 3},
    )
    assert pipe.register_site_config(site) is site
    assert pipe.site_config is site
    assert pipe.get_client_repo_name() == "meadow/trust-data"
    assert pipe.get_eco_pipeline_repo_name() == "fork/engine"

    db = pipe.register_database(
        "records",
        db_id="records",
        publish_to_github=True,
        github_token="fake-token",  # noqa: S106 - in-process double only
    )
    assert db.github_repo == "meadow/trust-data"
    archive = pipe.register_media_archive(
        "media",
        publish_to_github=True,
        github_token="fake-token",  # noqa: S106 - in-process double only
    )
    assert archive.github_repo == "meadow/trust-data"
    assert archive.code_repo_path is None


def test_local_file_and_dir_repo_static_is_read_only_in_both_modes(tmp_path):
    logo = tmp_path / "branding" / "logo.png"
    logo.parent.mkdir(parents=True)
    logo.write_bytes(b"png")
    static_dir = tmp_path / "branding"
    for dev_mode in (False, True):
        pipe, _, _, _ = _pipe(tmp_path, dev_mode=dev_mode)
        f = pipe.local_file("logo.png", repo_static=logo)
        d = pipe.local_dir("branding", repo_static=static_dir)
        assert isinstance(f, LocalFile) and isinstance(d, LocalDir)
        assert f.resolve(dev_mode=True) == logo
        assert f.resolve(dev_mode=False) == logo
        assert d.resolve(dev_mode=True) == static_dir
        assert "read-only" in f.describe_markdown(dev_mode=dev_mode).lower()
        normal = pipe.local_file("reports/summary.csv")
        expected = (
            tmp_path / "data" / ("reports-dev/summary.csv" if dev_mode else "reports/summary.csv")
        )
        assert normal.resolve() == expected


def test_cloud_folder_subdir_and_file_assets(tmp_path):
    pipe, _, runner, _ = _pipe(tmp_path)
    provider = FakeProvider(runner, "unused")
    folder = pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    sub = folder.subdir("inputs")
    file_asset = folder.file("inputs/reference.json")
    assert sub.resolve() == folder.local_dir / "inputs"
    assert file_asset.resolve() == folder.local_dir / "inputs" / "reference.json"
    assert "Cloud folder" in sub.describe_markdown()
    assert sub.kind == "local_dir" and file_asset.kind == "local_file"


def test_read_write_table_handles_validate_and_receipt(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field_data")
    table = ts.register_table(
        "samples",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("count", "int", nullable=False),
            FieldSpec("note", "str"),
        ],
    )
    db_path = db.active_db_path()
    assert db_path is not None
    writer = WriteTable(table, db_path=db_path, clock=pipe._clock)
    writer.replace_rows([{"id": "A", "count": 2, "note": "first"}])
    writer.upsert_rows([{"id": "A", "count": 3, "note": "updated"}, {"id": "B", "count": 1}])
    receipt = writer.finalize("load")
    assert receipt is not None and receipt.kind == "transform"
    assert receipt.inserted == 2 and receipt.updated == 1

    reader = ReadTable(table, db_path=db_path)
    assert reader.fetch_dicts() == [
        {"id": "A", "count": 3, "note": "updated"},
        {"id": "B", "count": 1, "note": None},
    ]
    assert reader.fetch_dicts("id = ?", ("B",)) == [{"id": "B", "count": 1, "note": None}]
    reader.close()
    writer.close()

    with pytest.raises(ValueError, match="unknown columns"):
        WriteTable(table, db_path=db_path).replace_rows([{"id": "A", "bogus": 1}])
    with pytest.raises(ValueError, match="not nullable"):
        WriteTable(table, db_path=db_path).replace_rows([{"id": "A", "count": None}])

    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute("SELECT kind, ok FROM batches").fetchall()
        assert rows == [("transform", 1)]
    finally:
        conn.close()


def test_raw_slice_and_sheet_sink_handles(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field_data")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    raw = RawSlice("items-raw", tables=[table], database=db)
    assert raw.kind == "raw_slice" and raw.asset_id == "raw_slice:items-raw"
    assert "Database" in raw.describe_markdown()

    class _Tab:
        tab_name = "Report"
        spreadsheet_id = "sheet-1"

        def write_rows(self, headers, rows):
            return {"rows": len(list(rows)), "headers": list(headers)}

    sink = SheetTabSink(_Tab())
    assert sink.write_rows(["A"], [[1]])["rows"] == 1
    assert sink.spreadsheet_id == "sheet-1"

    class _Service:
        def serve(self, ref):
            return f"served:{ref}"

        def blob_hash(self, ref):
            return "abc" if ref == "x" else None

    reader = MediaReader(_Service())
    assert reader.serve("x") == "served:x"
    assert reader.blob_hash("x") == "abc"
    assert reader.blob_hash("y") is None


def test_database_deferred_write_and_publish_seam(tmp_path):
    events: list[tuple[str, Any]] = []

    class _Adapter:
        @contextmanager
        def read_path(self):
            yield tmp_path / "db.sqlite"

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            events.append(("write", defer_publish))
            yield tmp_path / "db.sqlite"

        def publish(self):
            events.append(("publish", None))

    db = __import__("eco_pipeline.database", fromlist=["Database"]).Database(
        "records",
        "records",
        _Adapter(),
        clock=ManualClock(),
        log=object(),
    )
    with db.write_path(defer_publish=True) as path:
        assert path == tmp_path / "db.sqlite"
    assert events == [("write", True)]
    db.publish()
    assert events == [("write", True), ("publish", None)]
    assert db.is_consumable() is False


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


def test_database_media_index_table_asset(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", pk=True)])
    asset = db.media_index_table
    assert asset.asset_id == "db:records/table:media_index"
    assert asset.kind == "table" and asset.is_system_table is True
    assert asset.database is db
    assert [field.name for field in asset.spec] == [
        "media_id",
        "name",
        "status",
        "archive_name",
        "blob_hash",
        "last_attempt_at",
        "captured_at",
    ]
    assert "media_index" in asset.describe_markdown()
    # Ensure schema exists, then read the system table through ReadTable.
    db_path = db.active_db_path()
    assert db_path is not None
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        ensure_schema(conn)
    reader = ReadTable(asset, db_path=db_path)
    assert reader.fetch_dicts() == []
    reader.close()
    assert table.name == "items"


def test_ensure_schema_does_not_commit_or_rerun_ddl_on_initialized_connection():
    conn = sqlite3.connect(":memory:")
    try:
        ensure_schema(conn)
        conn.execute("CREATE TABLE tx_probe (id TEXT)")
        conn.commit()
        conn.execute("BEGIN")
        conn.execute("INSERT INTO tx_probe VALUES ('pending')")
        ensure_schema(conn)
        conn.rollback()
        assert conn.execute("SELECT COUNT(*) FROM tx_probe").fetchone() == (0,)
    finally:
        conn.close()


def test_write_table_bulk_replace_and_transaction_rollback(tmp_path):
    from eco_pipeline.rawstore import INGEST_BATCH_ROWS

    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("n", "int"),
        ],
    )
    db_path = db.active_db_path()
    assert db_path is not None
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        writer = WriteTable(table, conn=conn, clock=pipe._clock)
        # initialize schema and commit before testing rollback
        _ = writer.conn
        conn.commit()
        rows = [{"id": f"R{i:05d}", "n": i} for i in range(INGEST_BATCH_ROWS + 25)]
        writer.replace_rows(rows)
        conn.rollback()
        assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (0,)
        writer2 = WriteTable(table, conn=conn, clock=pipe._clock)
        writer2.replace_rows(rows)
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (len(rows),)
        writer2.upsert_rows(
            [
                {"id": "R00000", "n": 999},
                {"id": "NEW", "n": 5},
            ]
        )
        assert writer2._updated == 1 and writer2._inserted == len(rows) + 1
        receipt = writer2.finalize("bulk", commit=False)
        assert receipt is not None
        conn.rollback()
        assert conn.execute("SELECT COUNT(*) FROM batches").fetchone() == (0,)
        assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (len(rows),)
    finally:
        conn.close()
