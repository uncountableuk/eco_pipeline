"""Live-source mirroring: deletion pruning, breaker, quarantine, receipts."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from typing import Any

import pytest

from eco_pipeline import FieldSpec, Pipeline
from eco_pipeline.interfaces import FileSource
from eco_pipeline.rawstore import EmptyLiveSourceError, RawLoad, RawStore, ensure_schema
from tests.fakes import (
    DictSource,
    FakeLog,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)

ID = lambda row: row["id"]  # noqa: E731


class _MutableSource(FileSource):
    """In-process source whose rows can change between load runs."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        super().__init__(None)
        self.rows = rows

    def load_records(self) -> Iterable[dict[str, Any]]:
        yield from (dict(row) for row in self.rows)


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def _load(conn, rows, *, clock=None, log=None, **kwargs):
    store = RawStore(conn, clock=clock or ManualClock(), log=log)
    params = {
        "table": "surveys",
        "version": "v1",
        "source": DictSource(rows),
        "pk_rule": ID,
        "member": "live.csv",
        "frozen": False,
        **kwargs,
    }
    return store.load([RawLoad(**params)])


def test_live_load_prunes_deleted_rows_and_reports_receipt(conn):
    clock = ManualClock()
    log = FakeLog()
    first = _load(conn, [{"id": "A"}, {"id": "B"}, {"id": "C"}], clock=clock, log=log)
    assert first.deleted == 0
    second = _load(conn, [{"id": "A"}, {"id": "C"}], clock=clock, log=log)
    assert second.deleted == 1
    assert conn.execute("SELECT source_pk FROM raw ORDER BY source_pk").fetchall() == [
        ("A",),
        ("C",),
    ]
    detail = json.loads(
        conn.execute(
            "SELECT detail_json FROM batches WHERE batch_id = ?", (second.batch_id,)
        ).fetchone()[0]
    )
    assert detail["deleted"] == 1
    assert detail["deleted_pks"] == ["B"]
    logs = [call for call in log.calls if call[1] == "RAW_MIRROR_PRUNED"]
    assert len(logs) == 1
    assert logs[0][0] == "INFO"
    assert logs[0][3] == {
        "table": "surveys",
        "version": "v1",
        "branch": "",
        "deleted": 1,
        "deleted_pks": ["B"],
    }


def test_frozen_and_append_only_sources_never_prune(conn):
    _load(conn, [{"id": "A"}, {"id": "B"}], frozen=True)
    _load(conn, [{"id": "A"}], frozen=True)  # already frozen: stream skipped
    assert conn.execute("SELECT source_pk FROM raw ORDER BY source_pk").fetchall() == [
        ("A",),
        ("B",),
    ]
    _load(conn, [{"id": "A"}, {"id": "B"}], version="v2", merge_policy="append_only")
    report = _load(conn, [{"id": "A"}], version="v2", merge_policy="append_only")
    assert report.deleted == 0
    assert conn.execute("SELECT COUNT(*) FROM raw WHERE version_id = 'v2'").fetchone() == (3,)
    # append_only empty loads are also exempt from the empty-source breaker.
    _load(conn, [], version="v2", merge_policy="append_only")


def test_large_seen_pks_prune_uses_temp_table(conn):
    rows = [{"id": f"R{i:04d}"} for i in range(1001)]
    _load(conn, rows)
    remaining = [row for row in rows if row["id"] != "R0500"]
    report = _load(conn, remaining)
    assert report.deleted == 1
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (1000,)
    assert conn.execute("SELECT source_pk FROM raw WHERE source_pk = 'R0500'").fetchone() is None
    assert (
        conn.execute(
            "SELECT name FROM sqlite_temp_master WHERE type = 'table' AND name = '_seen_pks'"
        ).fetchone()
        is None
    )


def test_empty_live_source_breaker_raises_and_rolls_back(conn):
    log = FakeLog()
    _load(conn, [{"id": "A"}, {"id": "B"}], log=log)
    batches_before = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
    with pytest.raises(EmptyLiveSourceError, match="empty live source"):
        _load(conn, [], log=log)
    assert conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0] == batches_before
    assert conn.execute("SELECT source_pk FROM raw ORDER BY source_pk").fetchall() == [
        ("A",),
        ("B",),
    ]
    # Explicit opt-in permits pruning an empty upstream export.
    report = _load(conn, [], log=log, allow_empty=True)
    assert report.deleted == 2
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
    detail = json.loads(
        conn.execute(
            "SELECT detail_json FROM batches WHERE batch_id = ?", (report.batch_id,)
        ).fetchone()[0]
    )
    assert detail["deleted"] == 2
    assert detail["deleted_pks"] == ["A", "B"]


def test_empty_first_load_is_allowed_and_all_quarantine_does_not_trip_breaker(conn):
    empty = _load(conn, [])
    assert empty.inserted == 0 and empty.deleted == 0 and empty.batch_id is None
    _load(conn, [{"id": "A"}])
    log = FakeLog()
    report = _load(conn, [{"id": None}], on_error="quarantine", log=log)
    assert report.deleted == 1  # unseen upstream A pruned; ordinal > 0 so breaker did not fire
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
    (quarantined,) = conn.execute("SELECT source_pk, error_code FROM raw_quarantine").fetchall()
    assert quarantined == (None, "null source_pk")
    assert "QUARANTINE_ROW" in log.codes("WARN")


def test_live_load_clears_ingest_quarantine_but_keeps_transform_quarantine(conn):
    first = _load(conn, [{"id": "A"}, {"id": None}], on_error="quarantine")
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_quarantine WHERE error_code = 'null source_pk'"
    ).fetchone() == (1,)
    conn.execute(
        "INSERT INTO raw_quarantine (batch_id, table_id, version_id, branch_id, source_pk,"
        " payload, error_code, error_detail, quarantined_at)"
        " VALUES (?, 'surveys', 'v1', '', 'X', '{}', 'TRANSFORM_VALIDATION_FAILED',"
        " 'bad value', '2026-01-01T00:00:00+00:00')",
        (first.batch_id,),
    )
    conn.commit()
    _load(conn, [{"id": "A"}], on_error="quarantine")  # null-PK defect resolved upstream
    rows = conn.execute(
        "SELECT source_pk, error_code FROM raw_quarantine ORDER BY quarantine_id"
    ).fetchall()
    assert rows == [("X", "TRANSFORM_VALIDATION_FAILED")]


def _pipe(tmp_path):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="mirror",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=clock,
    )
    return pipe, factory, clock


def _wire_live(tableset, source, *, spec=None, map_fn=None, **kwargs):
    table = tableset.register_table(
        "items",
        schema=spec or [FieldSpec("id", "str", nullable=False, pk=True)],
    )
    table.register_data_source(
        version="v1",
        source=source,
        pk_rule=lambda r: r["id"],
        map_fn=map_fn
        or (lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]),
        frozen=False,
        **kwargs,
    )
    return table


def test_public_table_live_mirror_prunes_raw_and_standard_rows(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A"}, {"id": "B"}])
    _wire_live(tableset, source)
    tableset.load_all()
    source.rows = [{"id": "A"}]
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
            assert conn.execute("SELECT source_pk FROM raw").fetchall() == [("A",)]
            ingest = conn.execute(
                "SELECT detail_json FROM batches WHERE kind = 'ingest'"
                " ORDER BY batch_id DESC LIMIT 1"
            ).fetchone()[0]
            assert json.loads(ingest)["deleted_pks"] == ["B"]
        finally:
            conn.close()
    assert "RAW_MIRROR_PRUNED" in pipe.log.path.read_text(encoding="utf-8")


def test_public_table_empty_source_breaker_preserves_prior_state(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A"}])
    _wire_live(tableset, source)
    tableset.load_all()
    source.rows = []
    with pytest.raises(EmptyLiveSourceError):
        tableset.load_all()
    assert tableset.is_consumable() is True
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
            assert conn.execute("SELECT source_pk FROM raw").fetchall() == [("A",)]
        finally:
            conn.close()


def test_public_table_allow_empty_opt_in_prunes_all_rows(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A"}, {"id": "B"}])
    _wire_live(tableset, source, allow_empty=True)
    tableset.load_all()
    source.rows = []
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (0,)
            assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
            detail = json.loads(
                conn.execute(
                    "SELECT detail_json FROM batches WHERE kind = 'ingest'"
                    " ORDER BY batch_id DESC LIMIT 1"
                ).fetchone()[0]
            )
            assert detail["deleted"] == 2
            assert detail["deleted_pks"] == ["A", "B"]
        finally:
            conn.close()


def test_public_scoped_transform_honours_allow_empty(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A"}])
    table = _wire_live(tableset, source, allow_empty=True)
    tableset.load_all()
    source.rows = []
    table.transform_scoped("v1")
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
            # Scoped upsert never deletes unmapped standard rows.
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
        finally:
            conn.close()


def test_public_table_stale_transform_quarantine_cleared_on_correction(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A", "d": "2026-05-17"}, {"id": "B", "d": "not-a-date"}])

    def _map(rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [{"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wire_live(
        tableset,
        source,
        spec=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("d", "date"),
        ],
        map_fn=_map,
        on_error="quarantine",
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT source_pk FROM raw_quarantine").fetchall() == [("B",)]
        finally:
            conn.close()
    source.rows = [{"id": "A", "d": "2026-05-17"}, {"id": "B", "d": "2026-05-18"}]
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items ORDER BY id").fetchall() == [
                ("A",),
                ("B",),
            ]
            assert conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone() == (0,)
        finally:
            conn.close()


def test_public_table_stale_transform_quarantine_cleared_on_upstream_delete(tmp_path):
    pipe, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = _MutableSource([{"id": "A", "d": "2026-05-17"}, {"id": "B", "d": "not-a-date"}])

    def _map(rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [{"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wire_live(
        tableset,
        source,
        spec=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("d", "date"),
        ],
        map_fn=_map,
        on_error="quarantine",
    )
    tableset.load_all()
    source.rows = [{"id": "A", "d": "2026-05-17"}]
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
            assert conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone() == (0,)
        finally:
            conn.close()
