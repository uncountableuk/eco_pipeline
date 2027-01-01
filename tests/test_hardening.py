"""Streaming digest/mappings, schema evolution and symbolic date tokens."""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from eco_pipeline import cli
from eco_pipeline.config import ConfigField, coerce_config_value
from eco_pipeline.database import WriteTable
from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.orchestrator import _normalise_for_compare, rows_digest
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.steps import Step
from eco_pipeline.workflow import Workflow
from tests.fakes import DictSource, FakeReleaseAdapterFactory, FakeSyncRunner, ManualClock


def _pipe(tmp_path: Path) -> Pipeline:
    return Pipeline(
        tmp_path / "data",
        run_label="hardening",
        release_adapter_factory=FakeReleaseAdapterFactory(tmp_path / "releases"),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )


def test_streaming_digest_matches_previous_full_json_serialisation():
    rows = [
        {
            "z": "naïve ☕",
            "a": True,
            "d": date(2026, 1, 2),
            "dt": datetime(2026, 1, 2, 3, 4, tzinfo=UTC),
            "f": 2.0,
            "n": None,
            "frac": 1.25,
        },
        {"z": "β", "a": False, "d": None, "dt": None, "f": 3, "n": "x", "frac": -0.5},
    ]
    expected = hashlib.sha256(_normalise_for_compare(rows).encode("utf-8")).hexdigest()
    assert rows_digest(iter(rows)) == expected
    assert rows_digest([]) == hashlib.sha256(b"[]").hexdigest()
    assert rows_digest(rows) != rows_digest(list(reversed(rows)))


def test_chunked_iterator_map_fn_inserts_rows_and_quarantines_bad_chunks(tmp_path):
    pipe = _pipe(tmp_path)
    ts = pipe.register_tableset("ts", db_id="ts-db")
    table = ts.register_table(
        "chunked",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("note", "str"),
        ],
    )

    def _chunk_map(rows):
        chunk: list[dict] = []
        for row in rows:
            chunk.append(
                {
                    "id": row["id"],
                    "note": "x",
                    "__source_pk__": row["__source_pk__"],
                }
            )
            if len(chunk) == 2:
                yield chunk
                chunk = []
        if chunk:
            yield chunk

    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}, {"id": "B"}, {"id": "C"}]),
        pk_rule=lambda row: row["id"],
        map_fn=_chunk_map,
        frozen=True,
    )
    ts.load_all()
    with ts.open_db() as path:
        conn = sqlite3.connect(path)
        try:
            assert conn.execute("SELECT id, note FROM chunked ORDER BY id").fetchall() == [
                ("A", "x"),
                ("B", "x"),
                ("C", "x"),
            ]
        finally:
            conn.close()

    # Streaming generator + quarantine preserves valid rows and disposition.
    q_ts = pipe.register_tableset("quarantine_ts", db_id="quarantine-db")
    q_table = q_ts.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True)],
    )

    def _bad_generator(rows):
        for row in rows:
            if row["id"] == "bad":
                yield {"__source_pk__": row["__source_pk__"]}  # missing non-null id
            else:
                yield {"id": row["id"], "__source_pk__": row["__source_pk__"]}

    q_table.register_data_source(
        version="v1",
        source=DictSource([{"id": "good"}, {"id": "bad"}, {"id": "also-good"}]),
        pk_rule=lambda row: row["id"],
        map_fn=_bad_generator,
        on_error="quarantine",
        frozen=True,
    )
    q_ts.load_all()
    with q_ts.open_db() as path:
        conn = sqlite3.connect(path)
        try:
            assert conn.execute("SELECT id FROM items ORDER BY id").fetchall() == [
                ("also-good",),
                ("good",),
            ]
            assert conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone() == (1,)
        finally:
            conn.close()


def test_write_table_schema_policies_migrate_and_recreate(tmp_path):
    pipe = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="records")
    ts = db.register_tableset("field")
    path = db.active_db_path()
    assert path is not None

    # Default fail: WriteTable.conn raises on drift.
    fail_table = ts.register_table(
        "fail_table", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    seed = WriteTable(fail_table, db_path=path, clock=pipe._clock)
    seed.replace_rows([{"id": "A"}])
    seed.finalize("seed")
    seed.close()
    fail_table._spec.append(FieldSpec("note", "str"))
    with pytest.raises(ValueError, match="schema drift"):
        _ = WriteTable(fail_table, db_path=path, clock=pipe._clock).conn

    # Migrate adds columns and preserves existing rows.
    migrate_table = ts.register_table(
        "migrate_table",
        schema=[FieldSpec("id", "str", nullable=False, pk=True)],
        on_schema_drift="migrate",
    )
    seed = WriteTable(migrate_table, db_path=path, clock=pipe._clock)
    seed.replace_rows([{"id": "M"}])
    seed.finalize("seed")
    seed.close()
    migrate_table._spec.append(FieldSpec("note", "str"))
    writer = WriteTable(migrate_table, db_path=path, clock=pipe._clock, log=pipe.log)
    writer.conn.execute("SELECT 1").fetchone()
    writer.conn.commit()
    writer.close()
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("SELECT id, note FROM migrate_table").fetchall() == [("M", None)]
        assert (
            conn.execute("SELECT COUNT(*) FROM batches WHERE kind = 'migration'").fetchone()[0] >= 1
        )
    finally:
        conn.close()

    # Recreate drops stale non-published data and the old shape on drift.
    recreate_table = ts.register_table(
        "recreate_table",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("old", "str"),
        ],
        on_schema_drift="recreate",
    )
    seed = WriteTable(recreate_table, db_path=path, clock=pipe._clock)
    seed.replace_rows([{"id": "OLD", "old": "value"}])
    seed.finalize("seed")
    seed.close()
    recreate_table._spec[:] = [FieldSpec("id", "str", nullable=False, pk=True)]
    writer = WriteTable(recreate_table, db_path=path, clock=pipe._clock, log=pipe.log)
    writer.replace_rows([{"id": "NEW"}])
    writer.finalize("rewrite")
    writer.close()
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("SELECT id FROM recreate_table").fetchall() == [("NEW",)]
        cols = [row[1] for row in conn.execute("PRAGMA table_info('recreate_table')")]
        assert cols == ["id"]
    finally:
        conn.close()

    # Published databases reject destructive recreate at registration.
    published_db = pipe.register_database(
        "published",
        db_id="published-db",
        publish_to_github=True,
        github_repo="owner/repo",
        github_token="tok",  # noqa: S106 - fake credential
    )
    pub_ts = published_db.register_tableset("pub")
    with pytest.raises(ValueError, match="published"):
        pub_ts.register_table(
            "pub_out",
            schema=[FieldSpec("id", "str", pk=True)],
            on_schema_drift="recreate",
        )


def test_start_of_year_symbolic_token_resolution_and_persistence(tmp_path):
    clock = ManualClock(datetime(2026, 7, 4, 12, tzinfo=UTC))
    field = ConfigField("period", "date", default="start_of_year")
    assert coerce_config_value(field, "start_of_year", clock=clock) == "2026-01-01"
    assert coerce_config_value(field, "start_of_year", resolve_today=False) == "start_of_year"

    pipe = _pipe(tmp_path)
    out = pipe.local_file("output/report.txt")
    step = Step(
        "write",
        {},
        {"report": out},
        lambda report, config: (report.write_text(str(config["period"])), None)[1],
        config={"period": ConfigField("period", "date", default="start_of_year")},
    )
    pipe.register_workflow(Workflow("wf", [step]))
    pipe.set_config({"period": "start_of_year"})
    assert pipe._store().raw_values()[("write", "period")] == "start_of_year"
    assert pipe.get_config("wf")["write"]["period"] == "2026-01-01"
    table = cli._config_show_table(pipe, "wf")
    assert "start_of_year" in table
    assert "2026-01-01" in table
    pipe.run_workflow("wf")
    assert out.resolve().read_text(encoding="utf-8") == "2026-01-01"

    pipe._clock = ManualClock(datetime(2027, 7, 4, 12, tzinfo=UTC))
    assert pipe.get_config("wf")["write"]["period"] == "2027-01-01"
