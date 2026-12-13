"""Freeze-trigger backstop (eco#8 Phase 0 harness).

The three triggers in ``schema.sql`` are the hard backstop behind the
Python loader: raw SQL against a frozen triple aborts with
``FROZEN_WRITE_REJECTED`` on INSERT, UPDATE and DELETE alike. Unfreeze
goes through ``versions`` + audit — never a bypass path.
"""

import sqlite3

import pytest

from eco_pipeline.rawstore import ensure_schema


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def _seed(conn: sqlite3.Connection, *, frozen: int) -> int:
    batch = conn.execute(
        "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES"
        " ('ingest', 1, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00')"
    ).lastrowid
    conn.execute(
        "INSERT INTO versions (table_id, version_id, frozen) VALUES ('surveys', 'v1', 0)",
    )
    conn.execute(
        "INSERT INTO raw (table_id, version_id, source_pk, payload, payload_hash,"
        " ingested_at, last_batch_id)"
        " VALUES ('surveys', 'v1', 'A', '{\"a\":1}', 'h', '2026-01-01T00:00:00+00:00', ?)",
        (batch,),
    )
    if frozen:
        conn.execute("UPDATE versions SET frozen = 1 WHERE table_id = 'surveys'")
    conn.commit()
    assert batch is not None
    return batch


@pytest.fixture
def live(conn):
    _seed(conn, frozen=0)
    return conn


@pytest.fixture
def frozen(conn):
    _seed(conn, frozen=1)
    return conn


def test_insert_into_frozen_version_aborts(frozen):
    with pytest.raises(Exception, match="FROZEN_WRITE_REJECTED"):
        frozen.execute(
            "INSERT INTO raw (table_id, version_id, source_pk, payload, payload_hash,"
            " ingested_at, last_batch_id)"
            " VALUES ('surveys', 'v1', 'B', '{}', 'h', '2026-01-02T00:00:00+00:00', 1)",
        )


def test_update_on_frozen_version_aborts(frozen):
    with pytest.raises(Exception, match="FROZEN_WRITE_REJECTED"):
        frozen.execute("UPDATE raw SET payload = '{}' WHERE source_pk = 'A'")


def test_delete_on_frozen_version_aborts(frozen):
    with pytest.raises(Exception, match="FROZEN_WRITE_REJECTED"):
        frozen.execute("DELETE FROM raw WHERE source_pk = 'A'")


def test_live_triple_stays_writable(live):
    live.execute(
        "INSERT INTO raw (table_id, version_id, source_pk, payload, payload_hash,"
        " ingested_at, last_batch_id)"
        " VALUES ('surveys', 'v1', 'B', '{}', 'h', '2026-01-02T00:00:00+00:00', 1)",
    )
    live.execute("UPDATE raw SET payload = '{}' WHERE source_pk = 'A'")
    live.execute("DELETE FROM raw WHERE source_pk = 'A'")
    assert live.execute("SELECT COUNT(*) FROM raw").fetchone() == (1,)


def test_versions_pk_covers_table_and_version(conn):
    conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('surveys', 'v1')")
    # Same version string under another table is a distinct row (per-table freeze).
    conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('quadrats', 'v1')")
    with pytest.raises(Exception, match=r"UNIQUE|PRIMARY"):
        conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('surveys', 'v1')")


def test_raw_business_key_is_table_version_source_pk(conn):
    batch = conn.execute(
        "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES"
        " ('ingest', 1, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00')"
    ).lastrowid
    conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('surveys', 'v1')")
    conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('surveys', 'v2')")
    row = ("surveys", "v1", "A", "{}", "h", "2026-01-01T00:00:00+00:00", batch)
    conn.execute(
        "INSERT INTO raw (table_id, version_id, source_pk, payload,"
        " payload_hash, ingested_at, last_batch_id) VALUES (?,?,?,?,?,?,?)",
        row,
    )
    with pytest.raises(Exception, match="UNIQUE"):
        conn.execute(
            "INSERT INTO raw (table_id, version_id, source_pk, payload,"
            " payload_hash, ingested_at, last_batch_id) VALUES (?,?,?,?,?,?,?)",
            row,
        )
    # Same source_pk under another version is a distinct staged row.
    row2 = ("surveys", "v2", "A", "{}", "h", "2026-01-01T00:00:00+00:00", batch)
    conn.execute(
        "INSERT INTO raw (table_id, version_id, source_pk, payload,"
        " payload_hash, ingested_at, last_batch_id) VALUES (?,?,?,?,?,?,?)",
        row2,
    )
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (2,)
