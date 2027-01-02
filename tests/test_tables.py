"""TableSet / Table / Pipeline wiring.

Pins the core loop through the public API: registration validation,
missing-version guard, transform validation/attribution, emit variant,
no-op receipt skipping, code-change updates, managed writes + validation,
views, schema evolution, dev routing, publish guard, ordering, decoder seam.
"""

import json
import sqlite3
import subprocess
import zipfile
from pathlib import Path
from typing import Any

import pytest

from eco_pipeline.config import (
    ConfigField,
    ConfigRegistrationError,
    SiteConfig,
    UnknownConfigKeyError,
)
from eco_pipeline.database import Database
from eco_pipeline.interfaces import FieldSpec, ZippedCSV
from eco_pipeline.local_adapter import LocalReleaseAdapter
from eco_pipeline.pipeline import Pipeline, _git_head, _LocalFactory
from eco_pipeline.runlog import RunLogError
from eco_pipeline.steps import Step
from eco_pipeline.tables import TableSet, _newest_zip_pks
from eco_pipeline.workflow import Workflow
from tests.fakes import (
    DictSource,
    FakeProvider,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
    ScriptedLiveAdapter,
)

ID_SPEC = [FieldSpec("id", "str", nullable=False, pk=True)]


def _pipe(tmp_path, **kwargs):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    runner = FakeSyncRunner()
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="tables",
        release_adapter_factory=factory,
        sync_runner=runner,
        clock=clock,
        **kwargs,
    )
    return pipe, factory, runner, clock


def _wired_table(tableset, name="items", spec=None, rows=None, version="v1", map_fn=None, **kwargs):
    spec = spec or list(ID_SPEC)
    table = tableset.register_table(name, schema=spec)

    def _default(rows):
        return [
            {
                **{k: v for k, v in r.items() if k != "__source_pk__"},
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    src = table.register_data_source(
        version=version,
        source=DictSource(rows if rows is not None else [{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=map_fn or _default,
        frozen=False,
        **kwargs,
    )
    table.data_source_load_order(src)
    return table


def _batches(tableset):
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            return conn.execute("SELECT kind FROM batches ORDER BY batch_id").fetchall()
        finally:
            conn.close()


def test_missing_version_fails_loudly(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset)
    tableset.load_all()
    with tableset.write_connection() as conn:
        conn.execute("INSERT INTO versions (table_id, version_id) VALUES ('items', 'v9')")
    with pytest.raises(ValueError, match="version"):
        tableset.load_all()


def test_validation_error_names_ordinal_and_spk(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _bad(rows):
        out = []
        for r in rows:
            row = {"id": r["id"], "__source_pk__": r["__source_pk__"]}
            if r["id"] == "B":
                del row["id"]
            out.append(row)
        return out

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True)],
        rows=[{"id": "A"}, {"id": "B"}],
        map_fn=_bad,
    )
    with pytest.raises(RunLogError, match=r"ordinal 1.*source_pk 'B'"):
        tableset.load_all()


def test_emit_variant_map_fn(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _emitting(rows, emit):
        emit("ACME_TEST_EMIT", "INFO", "saw rows", {"n": len(rows)})
        return [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(tableset, map_fn=_emitting)
    tableset.load_all()
    raw = pipe.log.path.read_text(encoding="utf-8")
    assert "ACME_TEST_EMIT" in raw


def test_noop_run_writes_no_batches(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset)
    tableset.load_all()
    assert _batches(tableset) == [("ingest",), ("transform",)]
    tableset.load_all()
    assert _batches(tableset) == [("ingest",), ("transform",)]
    assert tableset.is_consumable() is True


def test_code_change_without_ingest_updates_and_receipts(tmp_path):
    pipe, factory, _, clock = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _v1(rows):
        return [{"id": r["id"], "note": "old", "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("note", "str")],
        map_fn=_v1,
    )
    tableset.load_all()

    pipe2 = Pipeline(
        tmp_path / "data",
        run_label="tables2",
        release_adapter_factory=factory,
        clock=clock,
    )
    tableset2 = pipe2.register_tableset("ts", db_id="ts-db")

    def _v2(rows):
        return [{"id": r["id"], "note": "new", "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset2,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("note", "str")],
        map_fn=_v2,
    )
    tableset2.load_all()
    assert _batches(tableset2).count(("transform",)) == 2
    with tableset2.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT note FROM items").fetchall() == [("new",)]
        finally:
            conn.close()
    assert tableset2.is_consumable() is True


def test_managed_write_validation_and_receipt(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("obs", db_id="obs-db")
    # Sourced tables skip write_connection auto-DDL (the transform owns
    # them), so a loose hand-made DDL still reaches row validation.
    table = tableset.register_table(
        "counts",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("n", "int", nullable=False),
        ],
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "n": 1}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: rows,
        frozen=True,
    )
    with tableset.write_connection() as conn:
        conn.execute("CREATE TABLE counts (id TEXT PRIMARY KEY, n INTEGER)")
        conn.execute("INSERT INTO counts VALUES ('A', NULL)")
    with pytest.raises(ValueError, match="NULL"):
        tableset.record_managed_write("counts", inserted=1)
    assert tableset.is_consumable() is False


def test_unregistered_managed_table_skips_validation(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("obs", db_id="obs-db")
    with tableset.write_connection() as conn:
        conn.execute("CREATE TABLE ad_hoc (x TEXT)")
        conn.execute("INSERT INTO ad_hoc VALUES ('1')")
    receipt = tableset.record_managed_write("ad_hoc", inserted=1)
    assert receipt.kind == "transform" and receipt.batch_id is not None
    assert tableset.is_consumable() is True


def test_unrecorded_managed_write_breaks_predicate(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("obs", db_id="obs-db")
    with tableset.write_connection() as conn:
        conn.execute("CREATE TABLE ad_hoc (x TEXT)")
    assert tableset.is_consumable() is False


def test_view_recreated_around_builds(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset)
    tableset.register_view("v_items", "SELECT id FROM items")
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT * FROM v_items").fetchall() == [("A",)]
        finally:
            conn.close()


def test_json_and_logical_fk_types_supported(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    tableset.register_table("j", schema=[FieldSpec("doc", "json")])
    tableset.register_table("f", schema=[FieldSpec("ref", "str", fk=("j", "doc"))])
    with pytest.raises(ValueError, match=r"json columns cannot.*fk"):
        tableset.register_table("bad", schema=[FieldSpec("x", "json", fk=("j", "doc"))])
    with pytest.raises(ValueError, match="empty schema"):
        tableset.register_table("e", schema=[])


def test_datetime_normalises_to_utc(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _map(rows):
        return [{"id": r["id"], "at": r["at"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("at", "datetime")],
        rows=[{"id": "A", "at": "2026-05-17T12:00:00+01:00"}],
        map_fn=_map,
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT at FROM items").fetchall() == [
                ("2026-05-17T11:00:00+00:00",)
            ]
        finally:
            conn.close()


def test_naive_datetime_rejected(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _map(rows):
        return [{"id": r["id"], "at": r["at"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("at", "datetime")],
        rows=[{"id": "A", "at": "2026-05-17T12:00:00"}],
        map_fn=_map,
    )
    with pytest.raises(RunLogError, match="tz-aware"):
        tableset.load_all()


def test_duplicate_registrations_fail(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_tableset("ts", db_id="other-db")
    _wired_table(tableset)
    with pytest.raises(ValueError, match="already has table"):
        tableset.register_table("items", schema=list(ID_SPEC))
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_media_archive("a")
        pipe.register_media_archive("a")


def test_source_contract_validation(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table("items", schema=list(ID_SPEC))
    with pytest.raises(ValueError, match="version"):
        table.register_data_source(
            version="",
            source=DictSource([]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            frozen=False,
        )
    with pytest.raises(ValueError, match="merge_policy"):
        table.register_data_source(
            version="v1",
            source=DictSource([]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            merge_policy="sometimes",
            frozen=False,
        )
    src = table.register_data_source(
        version="v1",
        source=DictSource([]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rs: rs,
        frozen=False,
    )
    with pytest.raises(ValueError, match="already has version"):
        table.register_data_source(
            version="v1",
            source=DictSource([]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            frozen=False,
        )
    with pytest.raises(ValueError, match="every registered source"):
        table.data_source_load_order()
    table.data_source_load_order(src)


def test_dev_routing_and_guards(tmp_path):
    pipe, _, runner, _ = _pipe(tmp_path, dev_mode=True)
    with pytest.raises(ValueError, match="dev_remote_id"):
        pipe.register_cloud_folder(FakeProvider(runner, "r"), local_dir="gdrive", remote_id="r")
    with pytest.raises(ValueError, match="differ"):
        pipe.register_cloud_folder(
            FakeProvider(runner, "r"), local_dir="gdrive", remote_id="r", dev_remote_id="r"
        )
    folder = pipe.register_cloud_folder(
        FakeProvider(runner, "r"), local_dir="gdrive", remote_id="prod", dev_remote_id="dev"
    )
    assert folder.local_dir.name == "gdrive-dev"
    assert folder.remote_id == "dev"
    folder.pull()
    assert ("from", "dev", str(folder.local_dir), ()) in runner.calls


def test_local_dir_cannot_address_db(tmp_path):
    pipe, _, runner, _ = _pipe(tmp_path)
    with pytest.raises(ValueError, match=r"db/"):
        pipe.register_cloud_folder(FakeProvider(runner, "r"), local_dir="db", remote_id="r")
    with pytest.raises(ValueError, match=r"escapes|relative"):
        pipe.register_cloud_folder(FakeProvider(runner, "r"), local_dir="../out", remote_id="r")


def test_publish_guard_and_order_validation(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset)
    with pytest.raises(ValueError, match="not consumable"):
        pipe.publish_outputs()
    with pytest.raises(ValueError, match="unknown tableset"):
        pipe.set_tableset_order("nope")
    tableset.load_all()
    pipe.publish_outputs()


def test_publish_tableset_needs_repo_and_token(tmp_path):
    pipe = Pipeline(tmp_path / "data", run_label="pub", dev_mode=True)
    with pytest.raises(ValueError, match="github_repo"):
        pipe.register_tableset("ts", db_id="ts-pub", publish_to_github=True)


def test_db_id_charset_enforced(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    with pytest.raises(ValueError, match="db_id"):
        pipe.register_tableset("ts", db_id="Bad_Id")


def test_media_ref_allocates_pending_index_rows(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _map(rows):
        return [
            {"id": r["id"], "photo": r.get("photo"), "__source_pk__": r["__source_pk__"]}
            for r in rows
        ]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("photo", "media_ref")],
        rows=[{"id": "A", "photo": "plot.jpg"}, {"id": "B", "photo": " "}],
        map_fn=_map,
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            photos = dict(conn.execute("SELECT id, photo FROM items").fetchall())
            assert isinstance(photos["A"], int)
            assert photos["B"] is None
            index = conn.execute("SELECT name, status FROM media_index").fetchall()
            assert index == [("plot.jpg", "pending")]
        finally:
            conn.close()


def test_transform_quarantine_triages_bad_values(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _passthrough(rows):
        return [{"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("d", "date")],
        rows=[{"id": "A", "d": "2026-05-17"}, {"id": "B", "d": "not-a-date"}],
        map_fn=_passthrough,
        on_error="quarantine",
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
            quarantined = conn.execute(
                "SELECT source_pk, error_code, payload FROM raw_quarantine"
            ).fetchall()
            assert len(quarantined) == 1
            assert quarantined[0][0] == "B"
            assert quarantined[0][1] == "TRANSFORM_VALIDATION_FAILED"
            assert json.loads(quarantined[0][2])["d"] == "not-a-date"
        finally:
            conn.close()
    codes = [
        line
        for line in pipe.log.path.read_text(encoding="utf-8").splitlines()
        if "QUARANTINE_ROW" in line
    ]
    assert len(codes) == 1
    assert json.loads(codes[0])["data"]["quarantined"] == 1
    assert tableset.is_consumable() is True


def test_transform_fail_mode_still_fails_run(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _passthrough(rows):
        return [{"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]} for r in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("d", "date")],
        rows=[{"id": "A", "d": "2026-05-17"}, {"id": "B", "d": "not-a-date"}],
        map_fn=_passthrough,
    )
    with pytest.raises(RunLogError, match="TRANSFORM_VALIDATION_FAILED"):
        tableset.load_all()


def test_decoder_expands_non_record_members(tmp_path):
    from eco_pipeline.rawstore import RawLoad, RawStore
    from tests.fakes import ManualClock

    class _StrSource(DictSource):
        def __init__(self, items):
            super().__init__([], stream=False)
            self._items = items

        def load_records(self):
            yield from self._items

    conn = sqlite3.connect(":memory:")
    store = RawStore(conn, clock=ManualClock())
    report = store.load(
        [
            RawLoad(
                table="t",
                version="v1",
                source=_StrSource(['{"id": "A"}']),
                pk_rule=lambda r: r["id"],
                member="m.jsonl",
                decoder=lambda s: [json.loads(s)],
            )
        ]
    )
    assert report.inserted == 1


def test_transform_quarantine_attributes_by_spk_not_ordinal(tmp_path):
    # map_fn drops the first input row: the quarantined payload must be the
    # BAD row's (B), not whatever sits at the output ordinal.
    import json as _json

    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _filter_first(rows):
        out = []
        for i, r in enumerate(rows):
            if i == 0:
                continue
            out.append({"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]})
        return out

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("d", "date")],
        rows=[{"id": "DROP"}, {"id": "B", "d": "not-a-date"}, {"id": "C", "d": "2026-05-17"}],
        map_fn=_filter_first,
        on_error="quarantine",
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items ORDER BY id").fetchall() == [("C",)]
            (quarantined,) = conn.execute(
                "SELECT source_pk, payload FROM raw_quarantine"
            ).fetchall()
            assert quarantined[0] == "B"
            assert _json.loads(quarantined[1])["d"] == "not-a-date"
        finally:
            conn.close()


def test_latest_version_wins_transform_supersedes(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("v", "str")]
    )

    def _passthrough(rows):
        return [{"id": r["id"], "v": r["v"], "__source_pk__": r["__source_pk__"]} for r in rows]

    v1 = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "v": "old"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    v2 = table.register_data_source(
        version="v2",
        source=DictSource([{"id": "A", "v": "new"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        merge_policy="latest_version_wins",
        frozen=False,
    )
    table.data_source_load_order(v1, v2)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id, v FROM items").fetchall() == [("A", "new")]
        finally:
            conn.close()


def test_duplicate_target_pk_fails_loudly(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _fanout(rows):
        out = []
        for r in rows:
            out.append({"id": "SAME", "__source_pk__": r["__source_pk__"]})
            out.append({"id": "SAME", "__source_pk__": r["__source_pk__"]})
        return out

    _wired_table(tableset, rows=[{"id": "A"}], map_fn=_fanout)
    with pytest.raises(RunLogError, match="duplicate target primary key"):
        tableset.load_all()


def test_append_only_duplicate_target_pk_quarantines(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )

    def _passthrough(rows):
        return [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]

    v1 = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    v2 = table.register_data_source(
        version="v2",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        merge_policy="append_only",
        on_error="quarantine",
        frozen=False,
    )
    table.data_source_load_order(v1, v2)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("A",)]
            (quarantined,) = conn.execute(
                "SELECT source_pk, error_code FROM raw_quarantine"
            ).fetchall()
            assert quarantined[0] == "A"
            assert quarantined[1] == "TRANSFORM_VALIDATION_FAILED"
        finally:
            conn.close()


def test_transform_quarantine_spk_dropped_serialises_offender(tmp_path):
    # map_fn drops __source_pk__: output ordinals have no correspondence to
    # staged rows, so quarantine must serialise the offender (source_pk NULL)
    # rather than misattributing _staged[0].
    import json as _json

    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _drop_spk(rows):
        return [{"id": "not-an-int-but-str-ok", "d": "not-a-date"} for _ in rows]

    _wired_table(
        tableset,
        spec=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("d", "date")],
        rows=[{"id": "A", "d": "2026-05-17"}],
        map_fn=_drop_spk,
        on_error="quarantine",
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (0,)
            (quarantined,) = conn.execute(
                "SELECT source_pk, payload, error_detail FROM raw_quarantine"
            ).fetchall()
            assert quarantined[0] is None
            assert _json.loads(quarantined[1])["d"] == "not-a-date"
            assert "ordinal 0" in quarantined[2]
        finally:
            conn.close()


def test_pipeline_logs_default_to_prod_tree(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    assert pipe.log.path.parent == tmp_path / "data" / "logs"


def test_pipeline_logs_isolate_dev_runs(tmp_path):
    pipe = _pipe(tmp_path, dev_mode=True)[0]
    assert pipe.log.path.parent == tmp_path / "data" / "logs-dev"


def test_pipeline_logs_dir_rides_synced_tree(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path, logs_dir="gdrive/logs")
    assert pipe.log.path.parent == tmp_path / "data" / "gdrive" / "logs"


def test_pipeline_logs_dir_cannot_escape_data_root(tmp_path):
    import pytest as _pytest

    with _pytest.raises(ValueError, match="escapes the data root"):
        _pipe(tmp_path, logs_dir="../elsewhere")


def test_pipeline_threads_clock_into_runlog(tmp_path):
    pipe, _, _, clock = _pipe(tmp_path)
    clock.tick(7200)
    pipe.log.info("BALLAST_SKIP", stage="load")
    import json as _json

    (line,) = [_json.loads(line) for line in pipe.log.path.read_text(encoding="utf-8").splitlines()]
    assert line["ts"] == clock.iso()


def test_pipeline_accessors_look_up_registered_handles(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    archive = pipe.register_media_archive("arc")
    from tests.fakes import FakeProvider, FakeSyncRunner

    runner = FakeSyncRunner()
    pipe.register_cloud_folder(FakeProvider(runner, "r"), "gdrive", "prod", dev_remote_id="dev")
    assert pipe.tableset("ts") is tableset
    assert pipe.media_archive("arc") is archive
    assert pipe.cloud_folders[0].local_dir == tmp_path / "data" / "gdrive"
    assert pipe.cloud_folder("gdrive").local_dir == tmp_path / "data" / "gdrive"
    import pytest as _pytest

    with _pytest.raises(ValueError, match="unknown tableset"):
        pipe.tableset("nope")
    with _pytest.raises(ValueError, match="unknown media archive"):
        pipe.media_archive("nope")
    with _pytest.raises(ValueError, match="unknown cloud folder"):
        pipe.cloud_folder("nope")


def test_pipeline_accessors_are_dev_aware(tmp_path):
    from tests.fakes import FakeProvider, FakeSyncRunner

    pipe, _, _, _ = _pipe(tmp_path, dev_mode=True)
    pipe.register_tableset("ts", db_id="ts-db")
    pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "r"), "gdrive", "prod", dev_remote_id="dev"
    )
    assert pipe.cloud_folder("gdrive-dev").remote_id == "dev"
    assert pipe.tableset("ts").name == "ts"


def test_write_connection_auto_creates_managed_tables(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    tableset.register_table(
        "load_stats",
        schema=[
            FieldSpec("version", "str", nullable=False, pk=True),
            FieldSpec("n", "int"),
        ],
    )
    with tableset.write_connection() as conn:
        # No hand-written DDL: the spec creates the table.
        conn.execute("INSERT INTO load_stats VALUES ('v1', 3)")
    receipt = tableset.record_managed_write("load_stats", inserted=1)
    assert receipt.kind == "transform"
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT version, n FROM load_stats").fetchall() == [("v1", 3)]
        finally:
            conn.close()


def test_unrecorded_write_breaks_consumability_until_receipt(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset, rows=[{"id": "A"}])
    tableset.load_all()
    assert tableset.is_consumable() is True
    with tableset.write_connection() as conn:
        conn.execute("CREATE TABLE rogue (id TEXT)")
    assert tableset.is_consumable() is False
    tableset.record_managed_write("rogue", inserted=0)
    assert tableset.is_consumable() is True


def test_run_tables_binds_pipeline_clock_to_sources(tmp_path):
    from eco_pipeline.pipeline import Pipeline as _ConcretePipeline

    clock = ManualClock()
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = _ConcretePipeline(
        tmp_path / "data",
        run_label="clock",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=clock,
    )
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    source = DictSource([{"id": "A"}])
    _wired_table(tableset, rows=[{"id": "A"}])
    tableset.load_all()
    assert getattr(source, "_clock", None) is None  # unregistered double untouched
    for table in tableset._tables.values():
        for bound in table.ordered_sources():
            assert bound.source._clock is clock


def test_pipeline_logs_dir_reroutes_inside_synced_tree(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path, logs_dir="gdrive/logs")
    assert pipe.log.path.parent == tmp_path / "data" / "gdrive" / "logs"
    dev, _, _, _ = _pipe(tmp_path, dev_mode=True, logs_dir="gdrive/logs")
    assert dev.log.path.parent == tmp_path / "data" / "gdrive-dev" / "logs"


def test_rolled_back_write_keeps_consumability(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset, rows=[{"id": "A"}])
    tableset.load_all()
    assert tableset.is_consumable() is True
    with pytest.raises(RuntimeError, match="boom"), tableset.write_connection() as conn:
        conn.execute("CREATE TABLE rogue (id TEXT)")
        raise RuntimeError("boom")
    assert tableset.is_consumable() is True  # rollback changed nothing on disk


def _parent_child_tables(tableset, on_orphan="fail", **kwargs):
    parent = tableset.register_table(
        "parents", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    child = tableset.register_table(
        "children",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("parent_id", "str", fk=("parents", "id")),
        ],
    )

    def _id(rows):
        return [
            {k: v for k, v in r.items() if k != "__source_pk__"}
            | {"__source_pk__": r["__source_pk__"]}
            for r in rows
        ]

    p = parent.register_data_source(
        version="v1",
        source=DictSource([{"id": "P1"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: _id(rows),
        frozen=False,
    )
    c = child.register_data_source(
        version="v1",
        source=DictSource(kwargs.get("child_rows", [{"id": "C1", "parent_id": "P1"}])),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: _id(rows),
        on_orphan=on_orphan,
        frozen=False,
    )
    parent.data_source_load_order(p)
    child.data_source_load_order(c)
    return parent, child


def test_fk_registers_and_orders_parent_first(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    parent, child = _parent_child_tables(tableset)
    assert tableset._order_for_fk([child, parent]) == [parent, child]
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM children").fetchall() == [("C1",)]
        finally:
            conn.close()


def test_orphan_fail_is_default_and_loud(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _parent_child_tables(tableset, child_rows=[{"id": "C9", "parent_id": "GHOST"}])
    with pytest.raises(RunLogError, match="orphan"):
        tableset.load_all()


def test_orphan_quarantine_keeps_valid_rows(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _parent_child_tables(
        tableset,
        on_orphan="quarantine",
        child_rows=[
            {"id": "C1", "parent_id": "P1"},
            {"id": "C9", "parent_id": "GHOST"},
        ],
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM children").fetchall() == [("C1",)]
            (row,) = conn.execute("SELECT source_pk, error_detail FROM raw_quarantine").fetchall()
            assert row[0] == "C9" and "orphan" in row[1]
        finally:
            conn.close()


def test_orphan_drop_skips_with_summary(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _parent_child_tables(
        tableset,
        on_orphan="drop",
        child_rows=[
            {"id": "C1", "parent_id": "P1"},
            {"id": "C9", "parent_id": "GHOST"},
        ],
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM children").fetchall() == [("C1",)]
        finally:
            conn.close()
    codes = [
        line["code"]
        for line in (
            __import__("json").loads(line)
            for line in pipe.log.path.read_text(encoding="utf-8").splitlines()
        )
    ]
    assert "ORPHAN_ROW_DROPPED" in codes


def test_orphan_null_fk_passes_and_cycle_fails(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    a = tableset.register_table(
        "a",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("b_id", "str", nullable=True, fk=("b", "id")),
        ],
    )
    b = tableset.register_table(
        "b",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("a_id", "str", nullable=True, fk=("a", "id")),
        ],
    )
    with pytest.raises(ValueError, match="circular fk"):
        tableset._order_for_fk([a, b])


def test_orphan_unknown_parent_table_fails_fast(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(
        tableset,
        name="children",
        spec=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("parent_id", "str", fk=("missing", "id")),
        ],
        rows=[{"id": "C1", "parent_id": "P1"}],
    )
    with pytest.raises(ValueError, match="unknown parent table"):
        tableset.load_all()


def test_json_type_validates_and_canonicalises(tmp_path):
    from eco_pipeline.orchestrator import _validate_value, check_spec_supported

    field = FieldSpec("meta", "json")
    where = dict(table_id="t", version="v", ordinal=0, label="o")
    assert _validate_value(field, {"b": 1, "a": [1, 2]}, **where) == '{"a":[1,2],"b":1}'
    assert _validate_value(field, '{"x": 1}', **where) == '{"x":1}'
    assert _validate_value(field, 3, **where) == "3"
    assert _validate_value(field, None, **where) is None
    with pytest.raises(ValueError, match="wants JSON"):
        _validate_value(field, b"bytes", **where)
    with pytest.raises(ValueError, match="unparsable"):
        _validate_value(field, "{nope", **where)
    with pytest.raises(ValueError, match="json columns cannot"):
        check_spec_supported("t", [FieldSpec("j", "json", fk=("p", "id"))])


def test_migration_adds_columns_preserving_rows(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True)],
        evolve=True,
    )
    src = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows],
        frozen=False,
    )
    table.data_source_load_order(src)
    tableset.load_all()
    table._spec.append(FieldSpec("note", "str"))
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id, note FROM items").fetchall() == [("A", None)]
            kinds = [
                r[0] for r in conn.execute("SELECT kind FROM batches ORDER BY batch_id").fetchall()
            ]
            assert "migration" in kinds and "transform" in kinds
        finally:
            conn.close()
    codes = [
        line["code"]
        for line in (
            __import__("json").loads(line)
            for line in pipe.log.path.read_text(encoding="utf-8").splitlines()
        )
    ]
    assert "SCHEMA_MIGRATION" in codes


def test_migration_refuses_without_opt_in_and_on_drop(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    src = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows],
        frozen=False,
    )
    table.data_source_load_order(src)
    tableset.load_all()
    table._spec.append(FieldSpec("note", "str"))
    with pytest.raises(ValueError, match="schema drift"):
        tableset.load_all()
    # Same drift with opt-in: the note column lands, then removing it refuses.
    table._evolve = True
    tableset.load_all()
    table._spec.pop()
    with pytest.raises(ValueError, match="refuses to drop"):
        tableset.load_all()


def test_scoped_transform_upserts_without_deleting(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )

    def _passthrough(rows):
        return [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]

    v1 = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    v2 = table.register_data_source(
        version="v2",
        source=DictSource([{"id": "B"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    table.data_source_load_order(v1, v2)
    tableset.load_all()  # full replace: A, B
    report = table.transform_scoped("v1", pks=["A"])
    assert report.batch_id is not None and report.kind == "transform"
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items ORDER BY id").fetchall() == [
                ("A",),
                ("B",),
            ]
            detail = conn.execute(
                "SELECT detail_json FROM batches WHERE batch_id = ?", (report.batch_id,)
            ).fetchone()[0]
            assert __import__("json").loads(detail)["scoped"] is True
        finally:
            conn.close()


def test_scoped_transform_matches_full_run_options(tmp_path):
    """Scoped transforms migrate on drift and rebuild views like full loads."""
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True)],
        evolve=True,
    )
    src = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows],
        frozen=False,
    )
    table.data_source_load_order(src)
    tableset.register_view("v_items", "SELECT id FROM items")
    tableset.load_all()
    table._spec.append(FieldSpec("note", "str"))
    table.transform_scoped("v1", pks=["A"])
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id, note FROM items").fetchall() == [("A", None)]
            assert conn.execute("SELECT id FROM v_items").fetchall() == [("A",)]
        finally:
            conn.close()


def test_scoped_transform_rejects_unknown_version_and_pks(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    v1 = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows],
        frozen=False,
    )
    table.data_source_load_order(v1)
    with pytest.raises(ValueError, match="unknown version"):
        table.transform_scoped("v9")
    with pytest.raises(ValueError, match="not staged"):
        table.transform_scoped("v1", pks=["GHOST"])


def test_branches_share_a_version_and_transform_independently(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )

    def _passthrough(rows):
        return [{"id": r["id"], "__source_pk__": r["__source_pk__"]} for r in rows]

    lcg = table.register_data_source(
        version="v8",
        branch="lcg",
        source=DictSource([{"id": "Q1"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    lm = table.register_data_source(
        version="v8",
        branch="lm",
        source=DictSource([{"id": "Q2"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=False,
    )
    table.data_source_load_order(lcg, lm)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items ORDER BY id").fetchall() == [
                ("Q1",),
                ("Q2",),
            ]
            assert conn.execute(
                "SELECT DISTINCT version_id, branch_id FROM raw ORDER BY branch_id"
            ).fetchall() == [("v8", "lcg"), ("v8", "lm")]
        finally:
            conn.close()


def test_branch_quarantine_does_not_cross_branches(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items",
        schema=[FieldSpec("id", "str", nullable=False, pk=True), FieldSpec("d", "date")],
    )

    def _passthrough(rows):
        return [{"id": r["id"], "d": r["d"], "__source_pk__": r["__source_pk__"]} for r in rows]

    lcg = table.register_data_source(
        version="v8",
        branch="lcg",
        source=DictSource([{"id": "Q1", "d": "not-a-date"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        on_error="quarantine",
        frozen=False,
    )
    lm = table.register_data_source(
        version="v8",
        branch="lm",
        source=DictSource([{"id": "Q2", "d": "2026-05-17"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        on_error="quarantine",
        frozen=False,
    )
    table.data_source_load_order(lcg, lm)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT id FROM items").fetchall() == [("Q2",)]
            (quarantined,) = conn.execute(
                "SELECT version_id, branch_id, source_pk FROM raw_quarantine"
            ).fetchall()
            assert quarantined == ("v8", "lcg", "Q1")
        finally:
            conn.close()


def test_duplicate_version_branch_rejected(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    table.register_data_source(
        version="v8",
        branch="lcg",
        source=DictSource([{"id": "Q1"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: rows,
        frozen=False,
    )
    with pytest.raises(ValueError, match="already has version"):
        table.register_data_source(
            version="v8",
            branch="lcg",
            source=DictSource([{"id": "Q2"}]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rows: rows,
            frozen=False,
        )


def test_unreceipted_write_is_durable_across_instances(tmp_path):
    from eco_pipeline.pipeline import Pipeline as _ConcretePipeline

    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    kwargs = dict(
        run_label="durable",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    pipe1 = _ConcretePipeline(tmp_path / "data", **kwargs)
    tableset1 = pipe1.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset1, rows=[{"id": "A"}])
    tableset1.load_all()
    assert tableset1.is_consumable() is True
    with tableset1.write_connection() as conn:
        conn.execute("INSERT INTO items (id) VALUES ('B')")
    assert tableset1.is_consumable() is False
    # A second process (fresh objects, same DB) sees the same verdict.
    pipe2 = _ConcretePipeline(tmp_path / "data", **kwargs)
    tableset2 = pipe2.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset2, rows=[{"id": "A"}])
    assert tableset2.is_consumable() is False
    tableset2.record_managed_write("items", inserted=1)
    assert tableset2.is_consumable() is True
    # A third process sees the cleared marker too; the stale first
    # instance keeps its own in-memory verdict (it did the raw write).
    pipe3 = _ConcretePipeline(tmp_path / "data", **kwargs)
    tableset3 = pipe3.register_tableset("ts", db_id="ts-db")
    _wired_table(tableset3, rows=[{"id": "A"}])
    assert tableset3.is_consumable() is True


def test_frozen_unparseable_values_pass_through_verbatim(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("pct", "float"),
            FieldSpec("day", "date"),
        ],
    )

    def _passthrough(rows):
        return [
            {
                "id": r["id"],
                "pct": r["pct"],
                "day": r["day"],
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    v1 = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "pct": "20-30%", "day": "someday"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=True,
    )
    table.data_source_load_order(v1)
    tableset.load_all()  # frozen history must load, never fail the run
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT pct, day FROM items").fetchall() == [("20-30%", "someday")]
        finally:
            conn.close()


def test_frozen_valid_values_normalise_like_live(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("at", "datetime"),
            FieldSpec("meta", "json"),
        ],
    )

    def _passthrough(rows):
        return [
            {
                "id": r["id"],
                "at": r["at"],
                "meta": r["meta"],
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    v1 = table.register_data_source(
        version="v1",
        source=DictSource(
            [{"id": "A", "at": "2026-05-17T00:00:00.000Z", "meta": '{"b": 1, "a": 2}'}]
        ),
        pk_rule=lambda r: r["id"],
        map_fn=_passthrough,
        frozen=True,
    )
    table.data_source_load_order(v1)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            assert conn.execute("SELECT at, meta FROM items").fetchall() == [
                ("2026-05-17T00:00:00+00:00", '{"a":2,"b":1}')
            ]
        finally:
            conn.close()


def test_live_unparseable_values_still_quarantine_or_fail(tmp_path):
    for on_error, raises in (("quarantine", False), ("fail", True)):
        pipe, _, _, _ = _pipe(tmp_path)
        tableset = pipe.register_tableset("ts", db_id="ts-db")
        table = tableset.register_table(
            "items",
            schema=[
                FieldSpec("id", "str", nullable=False, pk=True),
                FieldSpec("pct", "float"),
            ],
        )

        def _passthrough(rows):
            return [
                {"id": r["id"], "pct": r["pct"], "__source_pk__": r["__source_pk__"]} for r in rows
            ]

        v1 = table.register_data_source(
            version="v8",
            source=DictSource([{"id": "A", "pct": "20-30%"}]),
            pk_rule=lambda r: r["id"],
            map_fn=_passthrough,
            on_error=on_error,
            frozen=False,
        )
        table.data_source_load_order(v1)
        if raises:
            with pytest.raises(RunLogError, match="wants finite float"):
                tableset.load_all()
        else:
            tableset.load_all()
            with tableset.open_db() as db_path:
                conn = sqlite3.connect(db_path)
                try:
                    assert conn.execute("SELECT COUNT(*) FROM items").fetchone() == (0,)
                    (row,) = conn.execute("SELECT source_pk FROM raw_quarantine").fetchall()
                    assert row[0] == "A"
                finally:
                    conn.close()


def test_media_ref_blank_names_stay_null_on_frozen(tmp_path):
    """Frozen blanks must not mint phantom index rows (staging found one).

    Frozen history rides through validation verbatim, so ''/whitespace photo
    cells used to reach allocation as strings and mint a '' index row that
    400s on every backfill forever. Live sources never hit this (validation
    nulls blanks first — see test_media_ref_allocates_pending_index_rows).
    """
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")

    def _map(rows):
        return [
            {"id": r["id"], "photo": r.get("photo"), "__source_pk__": r["__source_pk__"]}
            for r in rows
        ]

    from tests.fakes import DictSource

    table = tableset.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
    )
    table.register_data_source(
        version="v1",
        source=DictSource(
            [
                {"id": "A", "photo": "plot.jpg"},
                {"id": "B", "photo": ""},
                {"id": "C", "photo": "   "},
            ]
        ),
        pk_rule=lambda r: r["id"],
        map_fn=_map,
        frozen=True,
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            photos = dict(conn.execute("SELECT id, photo FROM items").fetchall())
            assert isinstance(photos["A"], int)
            assert photos["B"] is None
            assert photos["C"] is None
            index = conn.execute("SELECT name, status FROM media_index").fetchall()
            assert index == [("plot.jpg", "pending")]
        finally:
            conn.close()


def test_media_captured_at_comes_from_declared_date_field(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "shots",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("taken", "date"),
            FieldSpec("photo", "media_ref"),
        ],
        media_date_field="taken",
    )
    src = table.register_data_source(
        version="v1",
        source=DictSource(
            [
                {"id": "A", "taken": "2026-05-18", "photo": "a.jpg", "__source_pk__": "A"},
                {"id": "B", "taken": "", "photo": "b.jpg", "__source_pk__": "B"},
            ]
        ),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rows: [
            {k: v for k, v in r.items() if k != "__source_pk__"}
            | {"__source_pk__": r["__source_pk__"]}
            for r in rows
        ],
        frozen=True,
    )
    table.data_source_load_order(src)
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            got = dict(conn.execute("SELECT name, captured_at FROM media_index").fetchall())
        finally:
            conn.close()
    assert got.get("a.jpg") == "2026-05-18"
    assert got.get("b.jpg") is None


def test_media_without_date_field_leaves_captured_null(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wired_table(
        tableset,
        spec=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
        rows=[{"id": "A", "photo": "a.jpg", "__source_pk__": "A"}],
    )
    tableset.load_all()
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            got = dict(conn.execute("SELECT name, captured_at FROM media_index").fetchall())
        finally:
            conn.close()
    assert got == {"a.jpg": None}


def test_media_index_gains_captured_at_on_old_databases(tmp_path):
    from eco_pipeline.rawstore import ensure_schema

    path = tmp_path / "old.sqlite"
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE media_index (media_id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        conn.execute("INSERT INTO media_index (name) VALUES ('kept.jpg')")
        conn.commit()
        ensure_schema(conn)
        cols = {r[1] for r in conn.execute('PRAGMA table_info("media_index")').fetchall()}
        assert "captured_at" in cols
        assert conn.execute("SELECT captured_at FROM media_index").fetchall() == [(None,)]
    finally:
        conn.close()


def _git(repo: Path, *args: str) -> None:
    proc = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        ["git", *args],  # noqa: S607 - test-local git binary
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def _temp_git_repo(tmp_path: Path, *, dirty: bool = False) -> Path:
    repo = tmp_path / ("dirty-repo" if dirty else "clean-repo")
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "note.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    if dirty:
        (repo / "note.txt").write_text("dirty\n", encoding="utf-8")
    return repo


def test_pipeline_registration_lifecycle_and_config_edges(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="SiteConfig instance"):
        _pipe(tmp_path)[0].register_site_config(object())  # type: ignore[arg-type]
    assert _git_head(None) is None
    assert _git_head(tmp_path / "missing-repo") is None

    pipe, _factory, _, _ = _pipe(tmp_path)
    with pytest.raises(ValueError, match="unknown database"):
        pipe.database("nope")
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_database("records", db_id="primary")
        pipe.register_database("records", db_id="primary")
    with pytest.raises(ValueError, match="invalid archive_id"):
        pipe.register_media_archive("Bad_Id")

    local = _LocalFactory(tmp_path / "data", dev_mode=True)
    (tmp_path / "data" / "db" / ".dev_sandbox").mkdir(parents=True)
    (tmp_path / "data" / "db" / ".dev_sandbox" / "x.dev.sqlite").write_bytes(b"")
    assert local.exists("x") is True

    # dirty-tree clean guards on registration paths without injected factory

    clean_repo = _temp_git_repo(tmp_path)
    no_factory = Pipeline(tmp_path / "data2", run_label="clean", clock=ManualClock())
    no_factory.register_site_config(SiteConfig(org_name="X", client_repo="a/b"))

    def fake_build_handle(self, db_id, **kwargs):
        return LocalReleaseAdapter(tmp_path / "data2" / "db" / f"{db_id}.sqlite", db_id=db_id)

    def fake_factory_for(self, **kwargs):
        return lambda db_id: LocalReleaseAdapter(
            tmp_path / "data2" / "db" / f"{db_id}.sqlite", db_id=db_id
        )

    monkeypatch.setattr(Pipeline, "_build_handle", fake_build_handle)
    monkeypatch.setattr(Pipeline, "_factory_for", fake_factory_for)
    legacy = no_factory.register_tableset(
        "legacy",
        db_id="legacy-db",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    assert legacy.name == "legacy"
    no_factory.register_database(
        "dirty_db",
        db_id="dirty-db",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    no_factory.register_media_archive(
        "clean-media",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=clean_repo,
    )
    dirty_repo = _temp_git_repo(tmp_path, dirty=True)
    # Declarative registration stays lazy/read-only; clean-tree checks run on
    # write/publish paths instead (covered by workflow/path tests).
    dirty_db = no_factory.register_database(
        "dirty_ok",
        db_id="dirty-ok",
        publish_to_github=True,
        github_token="tok",  # noqa: S106 - fake credential
        code_repo_path=dirty_repo,
    )
    assert dirty_db.name == "dirty_ok"

    # binder seam + set order + run_all paths
    class _BindProvider(FakeProvider):
        def bind_runner(self, runner: Any = None) -> Any:
            self.bound = runner
            return runner

    provider = _BindProvider(FakeSyncRunner(), "unused")
    pipe.register_cloud_folder(provider, "gdrive", "prod", dev_remote_id="dev")
    assert provider.bound is pipe._sync_runner

    db = pipe.register_database("records2", db_id="records2")
    ts1 = db.register_tableset("first")
    ts2 = db.register_tableset("second")
    pipe.set_tableset_order("first", "second")
    assert [ts.name for ts in pipe._ordered_tablesets()] == ["first", "second"]
    with pytest.raises(ValueError, match="every registered tableset exactly once"):
        pipe.set_tableset_order("first")

    # run_all with unknown tableset still performs exit sync
    with pytest.raises(ValueError, match="unknown tableset"):
        pipe.run_all(tablesets=["missing"])
    # run_all loads a simple tableset successfully
    ts1_table = ts1.register_table("t", schema=[FieldSpec("id", "str", pk=True)])
    ts1_table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    pipe.run_all(tablesets=["first"])
    assert pipe.tableset("first") is ts1 and pipe.tableset("second") is ts2

    # step/workflow registration errors
    step_a = Step("a", {}, {}, lambda: None)
    pipe.register_step(step_a)
    assert pipe.steps["a"] is step_a
    with pytest.raises(ConfigRegistrationError, match="already registered"):
        pipe.register_step(Step("a", {}, {}, lambda: None))
    with pytest.raises(ValueError, match="Workflow instance"):
        pipe.register_workflow(object())
    pipe.register_workflow(Workflow("wf", [step_a]))
    with pytest.raises(ConfigRegistrationError, match="already registered"):
        pipe.register_workflow(Workflow("wf", [step_a]))
    with pytest.raises(ValueError, match="unknown workflow"):
        pipe.workflow("nope")

    # config errors on pipeline API
    with pytest.raises(UnknownConfigKeyError, match="invalid config key"):
        pipe.set_config({"": "x"})
    required_step = Step(
        "req",
        {},
        {},
        lambda config: None,
        config={"needed": ConfigField("needed", "str", required=True)},
    )
    pipe.register_step(required_step)
    with pytest.raises(ValueError, match="required config"):
        pipe.set_config({"needed": ""})
    pipe.set_config({})  # empty update no-op
    with pytest.raises(UnknownConfigKeyError, match="unknown step"):
        pipe.reset_config("nope.any")
    with pytest.raises(UnknownConfigKeyError, match="unknown config key"):
        pipe.reset_config("missing")
    pipe._store().set_value("ghost", "old_key", 1, updated_at="t")
    pipe.reset_config("old_key")
    assert pipe._store().raw_values() == {}

    # prune_remote_dir unsafe keep/path filters
    folder = pipe.cloud_folder("gdrive")
    with pytest.raises(ValueError, match="unsafe keep entry"):
        pipe.prune_remote_dir(folder, "output/x", ["a/../b"])
    pipe._sync_runner.remote_files = {"output/x": ["../evil", "keep.csv"]}
    deleted = pipe.prune_remote_dir(folder, "output/x", ["keep.csv"])
    assert deleted == []

    # Database.publish falls back to save() when no publish()
    events: list[str] = []

    class _SaveAdapter:
        def save(self):
            events.append("save")

    save_db = Database(
        "save",
        "save",
        _SaveAdapter(),
        clock=ManualClock(),
        log=pipe.log,
    )
    save_db.publish()
    assert events == ["save"]


def test_tables_edges_stage_transform_views_and_validation(tmp_path):
    pipe, _, _, _ = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("d", "date"),
        ],
    )
    val = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "d": "bad-date"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "d": row["d"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        on_error="quarantine",
        frozen=False,
    )
    ts.register_view("v_items", "SELECT id FROM items")
    with pytest.raises(ValueError, match="needs a string branch"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            branch=1,  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="FileSource"):
        table.register_data_source(
            version="v2",
            source=object(),  # type: ignore[arg-type]
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            frozen=False,
        )
    with pytest.raises(ValueError, match="callable pk_rule"):
        table.register_data_source(
            version="v2", source=DictSource([]), pk_rule=1, map_fn=lambda rows: [], frozen=False
        )
    with pytest.raises(ValueError, match="callable map_fn"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=1,
            frozen=False,
        )
    with pytest.raises(ValueError, match="unknown on_error"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            on_error="bad",  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="unknown on_orphan"):
        table.register_data_source(
            version="v2",
            source=DictSource([]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [],
            on_orphan="bad",  # type: ignore[arg-type]
            frozen=False,
        )
    with pytest.raises(ValueError, match="load order takes DataSources"):
        table.data_source_load_order(object())  # type: ignore[arg-type]
    assert val.version == "v1" and val.branch == "" and val.is_frozen() is False
    assert val.source.load_records() is not None

    # direct stage_raw / transform_staged / no-op / frozen filter
    report = ts.stage_raw()
    assert report.kind == "ingest"
    assert ts.stage_raw(frozen_only=True).batch_id is None
    from eco_pipeline.rawstore import ensure_schema

    memory = sqlite3.connect(":memory:")
    try:
        ensure_schema(memory)
        assert ts._latest_unreconciled_ingest(memory, "items") is None
    finally:
        memory.close()
    transformed = ts.transform_staged()
    assert transformed is not None
    # second transform is a no-op without a new ingest
    assert ts.transform_staged().batch_id is None
    # table.load_all_data_sources and schema alias
    ts2 = db.register_tableset("second")
    table2 = ts2.register_table("other", schema=[FieldSpec("id", "str", pk=True)])
    src2 = table2.register_data_source(
        version="v1",
        source=DictSource([{"id": "B"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=False,
    )
    table2.load_all_data_sources()
    table2.data_source_load_order(src2)

    # managed write validation edge errors
    managed_ts = db.register_tableset("managed")
    managed = managed_ts.register_table(
        "managed",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("n", "int"),
        ],
    )
    managed.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "n": 1}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: rows,
        frozen=False,
    )
    with managed_ts.write_connection() as conn:
        conn.execute("DROP TABLE IF EXISTS managed")
        conn.execute("CREATE TABLE managed (id TEXT, n INTEGER)")
        conn.execute("INSERT INTO managed VALUES (NULL, 1)")
    with pytest.raises(ValueError, match="NULL"):
        managed_ts.record_managed_write("managed", inserted=1)
    with managed_ts.write_connection() as conn:
        conn.execute("DELETE FROM managed")
        conn.execute("INSERT INTO managed VALUES ('A', 1)")
        conn.execute("INSERT INTO managed VALUES ('A', 2)")
    with pytest.raises(ValueError, match="duplicate primary key"):
        managed_ts.record_managed_write("managed", inserted=2)
    with pytest.raises(ValueError, match="non-negative int"):
        managed_ts.record_managed_write("managed", inserted=-1)
    assert managed.name == "managed"

    # write_connection __exit__ outside context error
    writer_conn = TableSet._WriteConnection(managed_ts)
    with pytest.raises(RuntimeError, match="outside its context"):
        writer_conn.__exit__(None, None, None)


def test_newest_zip_pk_errors_and_staged_records_source(tmp_path):
    missing = tmp_path / "missing.zip"
    with pytest.raises(ValueError, match="zip not found"):
        _newest_zip_pks(missing, "x.csv", lambda row: row["id"])
    good = tmp_path / "good.zip"
    with zipfile.ZipFile(good, "w") as archive:
        archive.writestr("data.csv", "id\nA\n")
    with pytest.raises(ValueError, match="not in zip"):
        _newest_zip_pks(good, "other.csv", lambda row: row["id"])
    with pytest.raises(ValueError, match="pk_rule failed"):
        _newest_zip_pks(good, "data.csv", lambda row: (_ for _ in ()).throw(RuntimeError("bad")))

    # network-free staged source reading ZippedCSV dated dirs / error branches
    from eco_pipeline.tables import _StagedRecordsSource

    folder = tmp_path / "drive"
    dated = folder / "pulls"
    dated.mkdir(parents=True)
    zip_path = dated / "2026-01-01.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("data.csv", "id\nA\n")
    live = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="data.csv",
        fetch_rule="one_per_day",
    )
    rows = list(_StagedRecordsSource(live).load_records())
    assert rows == [{"id": "A"}]
    no_csv = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="",
        fetch_rule="one_per_day",
    )
    with pytest.raises(ValueError, match="needs csv_file"):
        list(_StagedRecordsSource(no_csv).load_records())
    empty_dir = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(folder / "empty"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="data.csv",
        fetch_rule="one_per_day",
    )
    with pytest.raises(FileNotFoundError, match="no staged zip"):
        list(_StagedRecordsSource(empty_dir).load_records())
    wrong_member = ZippedCSV(
        None,
        zip_file=None,
        zip_dir=str(tmp_path / "drive" / "pulls"),
        zip_api_src=ScriptedLiveAdapter(),
        csv_file="missing.csv",
        fetch_rule="one_per_day",
    )
    with pytest.raises(ValueError, match="not in zip"):
        list(_StagedRecordsSource(wrong_member).load_records())
