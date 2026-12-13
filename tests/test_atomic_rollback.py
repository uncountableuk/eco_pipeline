"""Atomic handoff + rebuild equivalence (eco#8 Phase 0 harness).

``doc/elt/raw-store.md``: failed runs write no batch row (the transaction
rolls back; ``RUN_FAILED`` in the JSONL is the durable record). Rebuild
verification is logical state equivalence (canonical sorted row hash),
never byte-exact files.
"""

import sqlite3

import pytest

from eco_pipeline.rawstore import RawLoad, RawStore, ensure_schema, logical_state_hash
from tests.fakes import DictSource, ManualClock

ID = lambda row: row["id"]  # noqa: E731


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def _boom(row):
    if row["id"] == "BOOM":
        raise RuntimeError("mid-transform pk failure")
    return row["id"]


def test_mid_load_failure_rolls_back_everything(conn):
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    store = RawStore(conn, clock=ManualClock())
    rows = [{"id": "A"}, {"id": "B"}, {"id": "BOOM"}, {"id": "C"}]
    with pytest.raises(RuntimeError, match="mid-transform"):
        store.load(
            [
                RawLoad(
                    table="surveys",
                    version="v1",
                    source=DictSource(rows),
                    pk_rule=_boom,
                    member="m.csv",
                )
            ]
        )
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM batches").fetchone() == (0,)
    assert conn.execute("SELECT COUNT(*) FROM versions").fetchone() == (0,)


def _lifecycle(store: RawStore) -> None:
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A", "v": 1}, {"id": "B", "v": 1}]),
                pk_rule=ID,
                member="v1.zip",
                frozen=True,
            )
        ]
    )
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v2",
                source=DictSource([{"id": "B", "v": 2}, {"id": "C", "v": 1}]),
                pk_rule=ID,
                member="v2.zip",
                frozen=False,
            )
        ]
    )
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v3",
                source=DictSource([{"id": "A", "v": 1}, {"id": "D", "v": 1}]),
                pk_rule=ID,
                member="v3.zip",
                frozen=False,
            )
        ]
    )


def test_rebuild_from_replay_is_hash_identical(conn):
    first = conn
    _lifecycle(RawStore(first, clock=ManualClock()))
    digest_one = logical_state_hash(first)

    second = conn
    replay_clock = ManualClock()
    replay_clock.tick(86400)  # wall-clock moves on; logical state must not
    _lifecycle(RawStore(second, clock=replay_clock))

    assert logical_state_hash(second) == digest_one


def test_logical_hash_ignores_ingest_metadata(conn):
    _lifecycle(RawStore(conn, clock=ManualClock()))
    digest = logical_state_hash(conn)
    conn.execute(
        "UPDATE raw SET ingested_at = '2030-01-01T00:00:00+00:00' WHERE version_id != 'v1'"
    )
    conn.execute(
        "UPDATE raw SET last_batch_id = (SELECT MIN(batch_id) FROM batches)"
        " WHERE version_id != 'v1'"
    )
    assert logical_state_hash(conn) == digest


def test_logical_hash_moves_with_state(conn):
    _lifecycle(RawStore(conn, clock=ManualClock()))
    digest = logical_state_hash(conn)
    store = RawStore(conn, clock=ManualClock())
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v3",
                source=DictSource([{"id": "E", "v": 1}]),
                pk_rule=ID,
                member="v3.zip",
            )
        ]
    )
    assert logical_state_hash(conn) != digest
