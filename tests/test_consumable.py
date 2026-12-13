"""Consumable predicate truth table (eco#8 Phase 0 harness).

``doc/elt/pipeline.md``: holds iff every registered table's newest ok
``transform`` batch is at least its newest ``ingest`` batch. Failed runs
leave no batch row (nothing to count); media-only receipts
(``batch_tables`` empty) never satisfy the predicate. Batch rows here are
written as raw SQL to pin the *read-side* semantics; the writers are
pinned by their own phases.
"""

import sqlite3

import pytest

from eco_pipeline.rawstore import consumable, ensure_schema


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def _ingest(conn: sqlite3.Connection, table: str = "surveys") -> int:
    batch = conn.execute(
        "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES"
        " ('ingest', 1, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00')"
    ).lastrowid
    conn.execute("INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)", (batch, table))
    conn.commit()
    assert batch is not None
    return batch


def _transform(conn: sqlite3.Connection, table: str = "surveys") -> int:
    batch = conn.execute(
        "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES"
        " ('transform', 1, '2026-01-01T00:00:02+00:00', '2026-01-01T00:00:03+00:00')"
    ).lastrowid
    conn.execute("INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)", (batch, table))
    conn.commit()
    assert batch is not None
    return batch


def test_fresh_database_is_not_consumable(conn):
    assert consumable(conn, "surveys") is False


def test_ingest_without_transform_is_not_consumable(conn):
    _ingest(conn)
    assert consumable(conn, "surveys") is False


def test_transform_reconciling_ingest_is_consumable(conn):
    _ingest(conn)
    _transform(conn)
    assert consumable(conn, "surveys") is True


def test_newer_ingest_reopens_the_predicate(conn):
    _ingest(conn)
    _transform(conn)
    _ingest(conn)
    assert consumable(conn, "surveys") is False


def test_media_only_receipt_never_satisfies(conn):
    batch = conn.execute(
        "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES"
        " ('media', 1, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00')"
    ).lastrowid
    conn.commit()
    assert batch is not None
    assert conn.execute("SELECT COUNT(*) FROM batch_tables").fetchone() == (0,)
    assert consumable(conn, "surveys") is False


def test_predicate_is_per_table(conn):
    _ingest(conn, "surveys")
    _ingest(conn, "quadrats")
    _transform(conn, "surveys")
    assert consumable(conn, "surveys") is True
    assert consumable(conn, "quadrats") is False
