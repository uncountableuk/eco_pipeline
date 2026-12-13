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


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    ensure_schema(conn)
    return conn


def _boom(row):
    if row["id"] == "BOOM":
        raise RuntimeError("mid-transform pk failure")
    return row["id"]


def test_mid_load_failure_rolls_back_everything():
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


def test_rebuild_from_replay_is_hash_identical():
    first = _db()
    _lifecycle(RawStore(first, clock=ManualClock()))
    digest_one = logical_state_hash(first)

    second = _db()
    replay_clock = ManualClock()
    replay_clock.tick(86400)  # wall-clock moves on; logical state must not
    _lifecycle(RawStore(second, clock=replay_clock))

    assert logical_state_hash(second) == digest_one


def test_logical_hash_ignores_ingest_metadata():
    conn = _db()
    _lifecycle(RawStore(conn, clock=ManualClock()))
    digest = logical_state_hash(conn)
    conn.execute("UPDATE raw SET ingested_at = '2030-01-01T00:00:00+00:00'")
    conn.execute("UPDATE raw SET last_batch_id = 999")
    assert logical_state_hash(conn) == digest


def test_logical_hash_moves_with_state():
    conn = _db()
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
