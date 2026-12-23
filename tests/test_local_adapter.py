"""Local-only handle: plain file, no sync, no publish (Phase 3) + dev sandbox."""

import sqlite3
from pathlib import Path

import pytest

from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.local_adapter import LocalReleaseAdapter
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.sqlite_release.exceptions import (
    DatabaseNotFoundError,
    DevModeRequiredError,
)
from tests.fakes import DictSource, FakeSyncRunner, ManualClock


def _rows(path):
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return conn.execute("SELECT * FROM t ORDER BY a").fetchall()
    finally:
        conn.close()


def _write_rows(path, values):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS t (a TEXT)")
        conn.executemany("INSERT INTO t VALUES (?)", [(v,) for v in values])
        conn.commit()
    finally:
        conn.close()


def test_write_then_read_round_trip(tmp_path):
    handle = LocalReleaseAdapter(tmp_path / "db" / "observations.sqlite", db_id="observations")
    with handle.write_path() as path:
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE t (a TEXT)")
        conn.execute("INSERT INTO t VALUES ('x')")
        conn.commit()
        conn.close()
    with handle.read_path() as path:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        assert conn.execute("SELECT * FROM t").fetchall() == [("x",)]
        conn.close()


def test_dash_ids_only():
    with pytest.raises(ValueError, match="db_id"):
        LocalReleaseAdapter("x.sqlite", db_id="Has_Caps")


def test_dev_mode_seeds_sandbox_and_leaves_production_untouched(tmp_path):
    prod = tmp_path / "db" / "observations.sqlite"
    _write_rows(prod, ["prod"])
    handle = LocalReleaseAdapter(prod, db_id="observations", dev_mode=True)
    assert handle.db_path == prod
    assert handle.sandbox_path == tmp_path / "db" / ".dev_sandbox" / "observations.dev.sqlite"
    assert handle.active_db_path == handle.sandbox_path
    assert handle.sandbox_path.exists()  # seeded copy-on-write at handle resolution
    with handle.read_path() as path:
        assert path == handle.sandbox_path
        assert _rows(path) == [("prod",)]
    with handle.write_path() as path:
        assert path == handle.sandbox_path
        conn = sqlite3.connect(str(path))
        conn.execute("INSERT INTO t VALUES ('dev')")
        conn.commit()
        conn.close()
    assert _rows(handle.sandbox_path) == [("dev",), ("prod",)]
    assert _rows(prod) == [("prod",)]  # production never mutated


def test_dev_mode_existing_sandbox_is_not_reseeded(tmp_path):
    prod = tmp_path / "db" / "observations.sqlite"
    _write_rows(prod, ["prod"])
    sandbox = tmp_path / "db" / ".dev_sandbox" / "observations.dev.sqlite"
    _write_rows(sandbox, ["local-dev"])
    handle = LocalReleaseAdapter(prod, db_id="observations", dev_mode=True)
    with handle.read_path() as path:
        assert _rows(path) == [("local-dev",)]


def test_dev_mode_resync_restores_from_production_and_purge_removes_only_sandbox(tmp_path):
    prod = tmp_path / "db" / "observations.sqlite"
    _write_rows(prod, ["prod"])
    handle = LocalReleaseAdapter(prod, db_id="observations", dev_mode=True)
    _write_rows(handle.sandbox_path, ["dev"])
    Path(handle.sandbox_path).with_name(handle.sandbox_path.name + "-wal").write_text(
        "wal", encoding="utf-8"
    )
    handle.resync()
    assert _rows(handle.sandbox_path) == [("prod",)]
    assert _rows(prod) == [("prod",)]
    handle.purge()
    assert not handle.sandbox_path.exists()
    assert not handle.sandbox_path.with_name(handle.sandbox_path.name + "-wal").exists()
    assert _rows(prod) == [("prod",)]


def test_resync_and_purge_require_dev_mode(tmp_path):
    handle = LocalReleaseAdapter(tmp_path / "db" / "observations.sqlite", db_id="observations")
    with pytest.raises(DevModeRequiredError):
        handle.resync()
    with pytest.raises(DevModeRequiredError):
        handle.purge()


def test_resync_without_production_raises(tmp_path):
    handle = LocalReleaseAdapter(
        tmp_path / "db" / "observations.sqlite", db_id="observations", dev_mode=True
    )
    with pytest.raises(DatabaseNotFoundError, match="nothing to resync from"):
        handle.resync()


def test_pipeline_dev_mode_routes_local_tableset_to_sandbox(tmp_path):
    pipe = Pipeline(
        tmp_path / "data",
        dev_mode=True,
        run_label="local-dev",
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "__source_pk__": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows],
        frozen=False,
    )
    tableset.load_all()
    sandbox = tmp_path / "data" / "db" / ".dev_sandbox" / "ts-db.dev.sqlite"
    production = tmp_path / "data" / "db" / "ts-db.sqlite"
    assert sandbox.exists()
    assert not production.exists()
    assert tableset.is_consumable() is True
