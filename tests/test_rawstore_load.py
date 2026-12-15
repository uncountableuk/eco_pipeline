"""Normative load rule (eco#8 Phase 0 harness).

Pins ``doc/elt/raw-store.md`` §Load rule against ``RawStore``: versions
row lifecycle, bindings upsert + frozen-drift guard, streaming single-pass
ingest, pk_rule edges, merge-policy matrix, hash gating, frozen-target
flips, and batch/batch_tables receipts. Failed runs write no batch row.
"""

import json
import sqlite3

import pytest

from eco_pipeline.rawstore import RawLoad, RawStore, canonical_json, ensure_schema
from tests.fakes import CountingSource, DictSource, ManualClock

ID = lambda row: row["id"]  # noqa: E731


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def _load(
    conn: sqlite3.Connection,
    rows: list,
    *,
    table: str = "surveys",
    version: str = "v1",
    clock: ManualClock | None = None,
    log=None,
    **kwargs,
):
    store = RawStore(conn, clock=clock or ManualClock(), log=log)
    params = {
        "table": table,
        "version": version,
        "source": DictSource(rows),
        "pk_rule": ID,
        "member": "survey.csv",
        **kwargs,
    }
    return store.load([RawLoad(**params)])


def _raw_rows(conn: sqlite3.Connection) -> list:
    return conn.execute(
        "SELECT table_id, version_id, source_pk, payload FROM raw ORDER BY source_pk"
    ).fetchall()


def _batches(conn: sqlite3.Connection) -> list:
    return conn.execute("SELECT batch_id, kind, ok, detail_json FROM batches").fetchall()


def test_first_load_inserts_all_rows(conn):
    report = _load(conn, [{"id": "A", "v": 1}, {"id": "B", "v": 2}])
    assert (report.inserted, report.updated) == (2, 0)
    assert report.kind == "ingest" and report.tables_affected == ["surveys"]
    assert isinstance(report.batch_id, int)
    assert len(_raw_rows(conn)) == 2


def test_payload_stored_canonical(conn):
    _load(conn, [{"b": 1, "a": 2, "id": "A"}])
    (payload,) = conn.execute("SELECT payload FROM raw").fetchone()
    assert payload == canonical_json({"b": 1, "a": 2, "id": "A"})


def test_versions_row_created_live_then_flipped_frozen(conn):
    _load(conn, [{"id": "A"}], version="v1", frozen=False)
    assert conn.execute(
        "SELECT frozen FROM versions WHERE table_id='surveys' AND version_id='v1'"
    ).fetchone() == (0,)
    _load(conn, [{"id": "A"}], version="v1", frozen=True)
    assert conn.execute(
        "SELECT frozen FROM versions WHERE table_id='surveys' AND version_id='v1'"
    ).fetchone() == (1,)


def test_frozen_load_rejects_and_counts_without_writing(conn):
    clock = ManualClock()
    _load(conn, [{"id": "A", "v": 1}], clock=clock, frozen=True)
    report = _load(conn, [{"id": "A", "v": 1}, {"id": "C", "v": 3}], clock=clock)
    assert (report.inserted, report.updated) == (0, 0)
    assert report.rejected_frozen == 2
    assert [r[2] for r in _raw_rows(conn)] == ["A"]


def test_identical_reingest_skips(conn):
    _load(conn, [{"id": "A", "v": 1}])
    report = _load(conn, [{"id": "A", "v": 1}])
    assert (report.inserted, report.updated) == (0, 0)
    assert report.skipped_identical == 1


def test_changed_payload_overwrites_and_refreshes(conn):
    clock = ManualClock()
    first = _load(conn, [{"id": "A", "v": 1}], clock=clock)
    clock.tick(3600)
    second = _load(conn, [{"id": "A", "v": 2}], clock=clock)
    assert (second.inserted, second.updated) == (0, 1)
    (payload, ingested_at, last_batch) = conn.execute(
        "SELECT payload, ingested_at, last_batch_id FROM raw"
    ).fetchone()
    assert json.loads(payload) == {"id": "A", "v": 2}
    assert ingested_at == clock.iso()
    assert last_batch == second.batch_id != first.batch_id
    (detail,) = conn.execute(
        "SELECT detail_json FROM batches WHERE batch_id = ?", (second.batch_id,)
    ).fetchone()
    assert "A" in detail  # overwritten PK recorded in the batch detail


def test_first_version_wins_skips_ballast(conn):
    _load(conn, [{"id": "A", "v": 1}], version="v1")
    report = _load(conn, [{"id": "A", "v": 1}, {"id": "B", "v": 2}], version="v2")
    assert (report.inserted, report.skipped_ballast) == (1, 1)
    assert [r[2] for r in _raw_rows(conn)] == ["A", "B"]
    # The ballast copy leaves no staged row under the later version.
    assert conn.execute(
        "SELECT COUNT(*) FROM raw WHERE version_id = 'v2' AND source_pk = 'A'"
    ).fetchone() == (0,)


def test_latest_version_wins_inserts_new_triple_without_crash(conn):
    _load(conn, [{"id": "A", "v": 1}], version="v1")
    report = _load(conn, [{"id": "A", "v": 9}], version="v2", merge_policy="latest_version_wins")
    assert report.inserted == 1
    assert conn.execute("SELECT COUNT(*) FROM raw WHERE source_pk = 'A'").fetchone() == (2,)


def test_append_only_widens_uniqueness(conn):
    clock = ManualClock()
    _load(conn, [{"id": "A", "v": 1}], clock=clock, merge_policy="append_only")
    clock.tick(60)
    _load(conn, [{"id": "A", "v": 2}], clock=clock, merge_policy="append_only")
    rows = conn.execute(
        "SELECT payload, ingested_at FROM raw WHERE source_pk = 'A' ORDER BY ingested_at"
    ).fetchall()
    assert [json.loads(p) for (p, _) in rows] == [{"id": "A", "v": 1}, {"id": "A", "v": 2}]
    assert rows[0][1] < rows[1][1]  # latest = max(ingested_at)


@pytest.mark.parametrize("bad", [None, "", "   "])
def test_null_empty_whitespace_pk_fails_with_no_batch_row(conn, bad):
    before = len(_batches(conn))
    with pytest.raises(ValueError, match="source_pk"):
        _load(conn, [{"id": bad}])
    assert len(_batches(conn)) == before
    assert _raw_rows(conn) == []


def test_dup_pk_in_member_fails_atomically(conn):
    with pytest.raises(ValueError, match=r"source_pk|duplicate"):
        _load(conn, [{"id": "A", "v": 1}, {"id": "A", "v": 2}])
    assert _raw_rows(conn) == []
    assert _batches(conn) == []


def test_bindings_drift_on_frozen_version_fails(conn):
    _load(conn, [{"id": "A"}], version="v1", frozen=True, merge_policy="first_version_wins")
    with pytest.raises(ValueError, match=r"frozen|drift"):
        _load(conn, [{"id": "A"}], version="v1", frozen=True, merge_policy="latest_version_wins")


def test_generator_source_consumed_single_pass(conn):
    rows = [{"id": f"R{i:04d}"} for i in range(3000)]
    source = CountingSource(iter(rows))
    store = RawStore(conn, clock=ManualClock())
    report = store.load(
        [RawLoad(table="surveys", version="v1", source=source, pk_rule=ID, member="big.csv")]
    )
    assert report.inserted == 3000
    assert source.pulls == 3000  # streamed once, never materialised


def test_hash_exclude_verbatim_but_unhashed(conn):
    _load(conn, [{"id": "A", "note": "v1"}], hash_exclude=["note"])
    (stored,) = conn.execute("SELECT hash_exclude_json FROM bindings").fetchone()
    assert json.loads(stored) == ["note"]  # verbatim, not normalised away
    report = _load(conn, [{"id": "A", "note": "v2"}], hash_exclude=["note"])
    assert (report.inserted, report.skipped_identical) == (0, 1)


def test_batch_and_batch_tables_receipts(conn):
    report = _load(conn, [{"id": "A"}], table="surveys", version="v1")
    batches = _batches(conn)
    assert len(batches) == 1
    (batch_id, kind, ok, _) = batches[0]
    assert (batch_id, kind, ok) == (report.batch_id, "ingest", 1)
    tables = conn.execute(
        "SELECT table_id FROM batch_tables WHERE batch_id = ?", (batch_id,)
    ).fetchall()
    assert tables == [("surveys",)]


def test_idle_reload_writes_no_batch_row(conn):
    first = _load(conn, [{"id": "A"}], table="surveys", version="v1")
    assert first.batch_id is not None
    before = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
    second = _load(conn, [{"id": "A"}], table="surveys", version="v1")
    assert second.batch_id is None
    assert conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0] == before


def test_ballast_ignores_later_versions_with_table_order(conn):
    # Out-of-order repair flow: v2 staged first, then v1 arrives.
    # first_version_wins keys on *registered* order, so v1 (earlier) wins.
    order = {"surveys": [("v1", ""), ("v2", "")]}
    store = RawStore(conn, clock=ManualClock())
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v2",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v2.csv",
            )
        ],
        table_order=order,
    )
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v1.csv",
            )
        ],
        table_order=order,
    )
    assert (report.inserted, report.skipped_ballast) == (1, 0)
    assert conn.execute("SELECT COUNT(*) FROM raw").fetchone() == (2,)


def test_ballast_still_skips_earlier_versions(conn):
    order = {"surveys": [("v1", ""), ("v2", "")]}
    store = RawStore(conn, clock=ManualClock())
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v1.csv",
            )
        ],
        table_order=order,
    )
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v2",
                source=DictSource([{"id": "A"}, {"id": "B"}]),
                pk_rule=ID,
                member="v2.csv",
            )
        ],
        table_order=order,
    )
    assert (report.inserted, report.skipped_ballast) == (1, 1)


def test_frozen_replay_skips_without_streaming(conn):
    from tests.fakes import FakeLog

    log = FakeLog()
    store = RawStore(conn, clock=ManualClock(), log=log)
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v1.csv",
                frozen=True,
            )
        ]
    )
    batches_before = len(_batches(conn))

    pulled = CountingSource(iter([{"id": "A"}]))
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=pulled,
                pk_rule=ID,
                member="v1.csv",
                frozen=True,
            )
        ]
    )
    assert pulled.pulls == 0  # zip never opened, no rows decoded
    assert (report.inserted, report.updated, report.skipped_identical) == (0, 0, 0)
    assert len(_batches(conn)) == batches_before  # pure skip writes no receipt
    assert log.codes("INFO") == ["HASH_IDENTICAL_SKIP"]


def test_frozen_replay_never_touches_live_fetch(conn):
    # Sign-off edge 2: a DB-frozen version must never hit the live API —
    # even with a zip_dir-style source whose load_records would fetch.
    # The short-circuit returns before load_records() (hence before any
    # ensure_fresh()/fetch_new()).
    from eco_pipeline.interfaces import FileSource

    class _ExplodingSource(FileSource):
        def load_records(self):  # pragma: no cover - must never run
            raise AssertionError("frozen replay must not stream rows")

    store = RawStore(conn, clock=ManualClock())
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v1.csv",
                frozen=True,
            )
        ]
    )
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=_ExplodingSource(None),
                pk_rule=ID,
                member="v1.csv",
                frozen=True,
            )
        ]
    )
    assert (report.inserted, report.updated, report.rejected_frozen) == (0, 0, 0)


def test_mistaken_unfrozen_scope_warns_frozen_write_rejected(conn):
    from tests.fakes import FakeLog

    log = FakeLog()
    store = RawStore(conn, clock=ManualClock(), log=log)
    store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "A"}]),
                pk_rule=ID,
                member="v1.csv",
                frozen=True,
            )
        ]
    )
    log.calls.clear()
    report = store.load(
        [
            RawLoad(
                table="surveys",
                version="v1",
                source=DictSource([{"id": "B"}]),
                pk_rule=ID,
                member="v1.csv",
                frozen=False,  # mistaken: version is already frozen
            )
        ]
    )
    assert report.rejected_frozen == 1
    assert log.codes("WARN") == ["FROZEN_WRITE_REJECTED"]


def test_branch_streams_are_independent(conn):
    store = RawStore(conn, clock=ManualClock())
    for branch in ("lcg", "lm"):
        report = store.load(
            [
                RawLoad(
                    table="quadrats",
                    version="v8",
                    branch=branch,
                    source=DictSource([{"id": "Q1"}]),
                    pk_rule=ID,
                    member=f"{branch}.csv",
                )
            ],
        )
        assert (report.inserted, report.skipped_ballast) == (1, 0)
    rows = conn.execute(
        "SELECT version_id, branch_id, source_pk FROM raw ORDER BY branch_id"
    ).fetchall()
    assert rows == [("v8", "lcg", "Q1"), ("v8", "lm", "Q1")]
    # Same source_pk resend on one branch dedupes; the other branch is untouched.
    report = store.load(
        [
            RawLoad(
                table="quadrats",
                version="v8",
                branch="lcg",
                source=DictSource([{"id": "Q1"}]),
                pk_rule=ID,
                member="lcg.csv",
            )
        ],
    )
    assert (report.inserted, report.skipped_identical) == (0, 1)


def test_branch_ballast_ignores_other_branch_versions(conn):
    order = {"quadrats": [("v1", "lcg"), ("v2", "lcg"), ("v1", "lm"), ("v2", "lm")]}
    store = RawStore(conn, clock=ManualClock())
    store.load(
        [
            RawLoad(
                table="quadrats",
                version="v2",
                branch="lcg",
                source=DictSource([{"id": "Q1"}]),
                pk_rule=ID,
                member="lcg.csv",
            )
        ],
        table_order=order,
    )
    # v1/lcg arrives out of order: v2/lcg must NOT ballast it (later version,
    # same branch) — but a v1/lm resend of the same pk is a separate stream.
    report = store.load(
        [
            RawLoad(
                table="quadrats",
                version="v1",
                branch="lcg",
                source=DictSource([{"id": "Q1"}]),
                pk_rule=ID,
                member="lcg.csv",
            )
        ],
        table_order=order,
    )
    assert (report.inserted, report.skipped_ballast) == (1, 0)
    report = store.load(
        [
            RawLoad(
                table="quadrats",
                version="v1",
                branch="lm",
                source=DictSource([{"id": "Q1"}]),
                pk_rule=ID,
                member="lm.csv",
            )
        ],
        table_order=order,
    )
    assert (report.inserted, report.skipped_ballast) == (1, 0)
