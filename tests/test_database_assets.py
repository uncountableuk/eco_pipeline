"""Database/TableSet/Table hierarchy, local assets and table handles."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any

import pytest

from eco_pipeline.config import SiteConfig
from eco_pipeline.database import MediaReader, RawSlice, ReadTable, SheetTabSink, WriteTable
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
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
