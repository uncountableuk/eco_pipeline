"""Quarantine dead-letter store (eco#8 Phase 0 harness).

Opt-in ``on_error='quarantine'``: offending rows land in ``raw_quarantine``
(audited, countable) with one ``QUARANTINE_ROW`` count while valid rows
proceed. The default ``'fail'`` raises instead. Quarantine is a triage
queue the AI inspects — never a silent drop.
"""

import json
import sqlite3

import pytest

from eco_pipeline.rawstore import RawLoad, RawStore, ensure_schema
from tests.fakes import DictSource, FakeLog, ManualClock

ID = lambda row: row["id"]  # noqa: E731


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def test_quarantine_mode_keeps_valid_rows_and_counts_bad(conn):
    log = FakeLog()
    store = RawStore(conn, clock=ManualClock(), log=log)
    rows = [{"id": "A", "v": 1}, {"id": None}, {"id": "B", "v": 2}, {"id": "  "}]
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v8",
                source=DictSource(rows),
                pk_rule=ID,
                member="live.zip",
                on_error="quarantine",
            )
        ]
    )
    assert report.inserted == 2
    quarantined = conn.execute(
        "SELECT source_pk, error_code FROM raw_quarantine ORDER BY quarantine_id"
    ).fetchall()
    assert len(quarantined) == 2
    assert all("pk" in code or "source_pk" in code for (_, code) in quarantined)
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (2,)
    warns = [c for c in log.calls if c[0] == "WARN" and c[1] == "QUARANTINE_ROW"]
    assert len(warns) == 1
    assert warns[0][3] is not None and warns[0][3].get("quarantined") == 2


def test_quarantine_payload_is_verbatim_offending_row(conn):
    store = RawStore(conn, clock=ManualClock(), log=FakeLog())
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v8",
                source=DictSource([{"id": "", "v": 9}]),
                pk_rule=ID,
                member="live.zip",
                on_error="quarantine",
            )
        ]
    )
    (payload,) = conn.execute("SELECT payload FROM raw_quarantine").fetchone()
    assert json.loads(payload) == {"id": "", "v": 9}


def test_quarantine_dedupes_across_runs():
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    log = FakeLog()
    store = RawStore(conn, clock=ManualClock(), log=log)
    sources = [
        RawLoad(
            table="surveys",
            version="v8",
            source=DictSource([{"id": "A"}, {"id": None}]),
            pk_rule=ID,
            member="live.zip",
            on_error="quarantine",
        )
    ]
    store.load(sources)
    store.load(sources)
    assert log.codes("WARN") == ["QUARANTINE_ROW", "QUARANTINE_ROW"]
    assert conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone() == (1,)
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (1,)


def test_fail_mode_raises_and_quarantines_nothing(conn):
    store = RawStore(conn, clock=ManualClock(), log=FakeLog())
    with pytest.raises(ValueError, match="source_pk"):
        store.load(
            [
                RawLoad(
                    table="surveys",
                    version="v8",
                    source=DictSource([{"id": "A"}, {"id": None}]),
                    pk_rule=ID,
                    member="live.zip",
                    on_error="fail",
                )
            ]
        )
    assert conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
