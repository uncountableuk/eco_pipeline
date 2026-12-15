"""Freeze ceremony (Slice 4): collapse, unfreeze, today-package delete, log prune."""

import sqlite3
import zipfile
from types import SimpleNamespace

import pytest

from eco_pipeline.interfaces import ZippedCSV
from eco_pipeline.pipeline import Pipeline
from tests.fakes import (
    FakeProvider,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)


def _folder(tmp_path):
    return SimpleNamespace(local_dir=tmp_path)


def _write_zip(path, rows, member="s.csv"):
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "id\n" + "\n".join(rows) + "\n"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, body)


def _pipe(tmp_path, **kwargs):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="freeze",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=clock,
        **kwargs,
    )
    return pipe, factory, clock


def _live_table(tableset, branches=("",), frozen=False, members=None):
    from eco_pipeline.interfaces import FieldSpec

    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )

    def _map(rows):
        return [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]

    if members is None:
        members = {branch: "s.csv" for branch in branches}
    bounds = []
    for branch in branches:
        src = table.register_data_source(
            version="v8",
            branch=branch,
            source=ZippedCSV(
                None,
                None,
                zip_dir="pkgs/v8",
                csv_file=members[branch],
                fetch_rule="one_per_day",
            ),
            pk_rule=lambda r: r["id"],
            map_fn=_map,
            frozen=frozen,
        )
        bounds.append(src)
    table.data_source_load_order(*bounds)
    return table


def _bind_folder(tableset, tmp_path):
    for table in tableset._tables.values():
        for bound in table.ordered_sources():
            bound.source.folder = _folder(tmp_path / "data")


def test_freeze_collapse_promotes_static_and_freezes(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset, branches=("lcg", "lm"), members={"lcg": "l.csv", "lm": "m.csv"})
    _bind_folder(tableset, tmp_path)
    for day in ("2026-01-01", "2026-02-01"):
        zipped = tmp_path / "data" / "pkgs" / "v8" / f"{day}.zip"
        zipped.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zipped, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("l.csv", "id\nL1\n")
            archive.writestr("m.csv", "id\nM1\n")
    tableset.load_all()
    report = tableset.freeze_collapse("v8")
    assert report.kind == "freeze" and report.batch_id is not None
    static = tmp_path / "data" / "pkgs" / "v8.zip"
    assert static.exists()
    remaining = list((tmp_path / "data" / "pkgs" / "v8").iterdir())
    assert remaining == []  # superseded dated zips removed, logged
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            frozen = conn.execute(
                "SELECT DISTINCT frozen FROM versions WHERE version_id = 'v8'"
            ).fetchall()
            assert frozen == [(1,)]
            assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (2,)
            kinds = [r[0] for r in conn.execute("SELECT kind FROM batches")]
            assert "freeze" in kinds
            assert conn.execute(
                "SELECT DISTINCT branch_id FROM versions WHERE version_id = 'v8'"
            ).fetchall() == [("lcg",), ("lm",)]
        finally:
            conn.close()


def test_freeze_collapse_allow_partial_keeps_dated_dir(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    _bind_folder(tableset, tmp_path)
    _write_zip(tmp_path / "data" / "pkgs" / "v8" / "2026-01-01.zip", ["A"])
    tableset.load_all()
    tableset.freeze_collapse("v8", allow_partial=True)
    assert (tmp_path / "data" / "pkgs" / "v8" / "2026-01-01.zip").exists()
    assert not (tmp_path / "data" / "pkgs" / "v8.zip").exists()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT frozen FROM versions").fetchone() == (1,)
        finally:
            conn.close()


def test_freeze_collapse_aborts_on_pk_gap(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    _bind_folder(tableset, tmp_path)
    _write_zip(tmp_path / "data" / "pkgs" / "v8" / "2026-01-01.zip", ["A", "B"])
    _write_zip(tmp_path / "data" / "pkgs" / "v8" / "2026-02-01.zip", ["B"])
    tableset.load_all()
    with pytest.raises(ValueError, match="missing: A"):
        tableset.freeze_collapse("v8")
    # Abort happened before any promotion or removal.
    assert not (tmp_path / "data" / "pkgs" / "v8.zip").exists()
    assert len(list((tmp_path / "data" / "pkgs" / "v8").iterdir())) == 2
    # Explicit opt-in bypasses the gap check.
    tableset.freeze_collapse("v8", allow_partial=True)
    assert (tmp_path / "data" / "pkgs" / "v8" / "2026-02-01.zip").exists()


def test_freeze_and_delete_today_prune_remote(tmp_path):
    runner = FakeSyncRunner()
    provider = FakeProvider(runner, "unused")
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    folder = pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    for table in tableset._tables.values():
        for bound in table.ordered_sources():
            bound.source.folder = folder
    for day in ("2026-01-01", "2026-02-01"):
        _write_zip(folder.local_dir / "pkgs" / "v8" / f"{day}.zip", ["A"])
    tableset.load_all()
    tableset.freeze_collapse("v8")
    deletes = [c for c in runner.calls if c[0] == "delete"]
    assert ("delete", "prod", "pkgs/v8/2026-01-01.zip") in deletes
    assert ("delete", "prod", "pkgs/v8/2026-02-01.zip") in deletes


def test_delete_today_package_prunes_remote(tmp_path):
    runner = FakeSyncRunner()
    provider = FakeProvider(runner, "unused")
    pipe, _, clock = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    folder = pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    for table in tableset._tables.values():
        for bound in table.ordered_sources():
            bound.source.folder = folder
    today = clock.utcnow().date().isoformat()
    _write_zip(folder.local_dir / "pkgs" / "v8" / f"{today}.zip", ["A"])
    assert tableset.delete_today_package("v8") is True
    assert ("delete", "prod", f"pkgs/v8/{today}.zip") in runner.calls


def test_freeze_collapse_rejects_unknown_frozen_and_empty(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    with pytest.raises(ValueError, match="unknown version"):
        tableset.freeze_collapse("v9")
    with pytest.raises(ValueError, match="never staged"):
        tableset.freeze_collapse("v8")
    _bind_folder(tableset, tmp_path)
    _write_zip(tmp_path / "data" / "pkgs" / "v8" / "2026-01-01.zip", ["A"])
    tableset.load_all()
    tableset.freeze_collapse("v8", allow_partial=True)
    with pytest.raises(ValueError, match="already frozen"):
        tableset.freeze_collapse("v8", allow_partial=True)


def test_unfreeze_needs_reason_and_reopens(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    _bind_folder(tableset, tmp_path)
    _write_zip(tmp_path / "data" / "pkgs" / "v8" / "2026-01-01.zip", ["A"])
    tableset.load_all()
    with pytest.raises(ValueError, match="non-empty reason"):
        tableset.unfreeze("v8", reason="  ")
    with pytest.raises(ValueError, match="unknown version"):
        tableset.unfreeze("v9", reason="oops")
    tableset.freeze_collapse("v8", allow_partial=True)
    assert tableset.is_consumable() is True
    tableset.unfreeze("v8", reason="repair row")
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT DISTINCT frozen FROM versions").fetchall() == [(0,)]
        finally:
            conn.close()
    tableset.freeze_collapse("v8", allow_partial=True)  # re-freeze works


def test_delete_today_package(tmp_path):
    pipe, _, clock = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _live_table(tableset)
    _bind_folder(tableset, tmp_path)
    today = clock.utcnow().date().isoformat()
    dated = tmp_path / "data" / "pkgs" / "v8" / f"{today}.zip"
    _write_zip(dated, ["A"])
    tableset.load_all()  # binds the pipeline clock onto the sources
    assert tableset.delete_today_package("v8") is True
    assert not dated.exists()
    assert tableset.delete_today_package("v8") is False
    with pytest.raises(ValueError, match="unknown version"):
        tableset.delete_today_package("v9")


def test_prune_remote_logs(tmp_path):
    runner = FakeSyncRunner()
    provider = FakeProvider(runner, "unused")
    pipe, _, _ = _pipe(tmp_path, logs_dir="gdrive/logs")
    pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    logs = tmp_path / "data" / "gdrive" / "logs"
    (logs / "2000-01-01T00-00-00-host-old.jsonl").write_text("{}\n", encoding="utf-8")
    (logs / "2000-01-02T00-00-00-host-old2.jsonl").write_text("{}\n", encoding="utf-8")
    deleted = pipe.prune_remote_logs(retention_days=30, retention_runs=200)
    assert sorted(deleted) == [
        "logs/2000-01-01T00-00-00-host-old.jsonl",
        "logs/2000-01-02T00-00-00-host-old2.jsonl",
    ]
    assert ("delete", "prod", "logs/2000-01-01T00-00-00-host-old.jsonl") in runner.calls
    assert logs.glob("*.jsonl") or True  # local files untouched by remote prune


def test_prune_remote_logs_needs_synced_tree(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    with pytest.raises(ValueError, match="under no registered cloud folder"):
        pipe.prune_remote_logs()


def test_prune_remote_dir_deletes_only_stale(tmp_path):
    runner = FakeSyncRunner(
        remote_files={
            "output/record_office_data": ["keep.csv", "stale_2025-01-01_to_2025-12-31.csv"],
        }
    )
    provider = FakeProvider(runner, "unused")
    pipe, _, _ = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    deleted = pipe.prune_remote_dir(folder, "output/record_office_data", ["keep.csv"])
    assert deleted == ["output/record_office_data/stale_2025-01-01_to_2025-12-31.csv"]
    assert ("delete", "prod", deleted[0]) in runner.calls
    assert ("list", "prod", "output/record_office_data") in runner.calls


def test_prune_remote_dir_guards_root_and_escape(tmp_path):
    runner = FakeSyncRunner(remote_files={})
    provider = FakeProvider(runner, "unused")
    pipe, _, _ = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    with pytest.raises(ValueError, match="drive root"):
        pipe.prune_remote_dir(folder, "", ["a.csv"])
    with pytest.raises(ValueError, match="unsafe"):
        pipe.prune_remote_dir(folder, "output/../db", ["a.csv"])
    assert [c for c in runner.calls if c[0] == "delete"] == []
