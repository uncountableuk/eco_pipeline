"""Slice 1 canary (eco#8 Phase 0 harness).

``doc/elt/testing.md`` §CI gates: a tiny synthetic project — two tablesets
(input + local-only output), one media archive, one fake remote — driven
exclusively through the public ``Pipeline`` API, covering managed writes
via ``write_connection`` + ``record_managed_write`` receipts and
``__source_pk__``-dropping mappings (errors attributed by ordinal).
"""

import sqlite3

import pytest

from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from tests.fakes import (
    DictSource,
    FakeProvider,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
    ScriptedMediaAdapter,
)


def _project(tmp_path):
    data_root = tmp_path / "data"
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    runner = FakeSyncRunner()
    clock = ManualClock()
    pipe = Pipeline(
        data_root,
        run_label="canary",
        secrets_to_redact=("canary-secret",),
        release_adapter_factory=factory,
        sync_runner=runner,
        clock=clock,
    )
    archive = pipe.register_media_archive(
        "canary-media",
        publish_to_github=False,
        source_adapter=ScriptedMediaAdapter(blobs={"plot.jpg": b"bytes"}),
        default_placeholder="missing.jpg",
    )
    surveys = pipe.register_tableset(
        "survey_data",
        db_id="canary-survey-data",
        publish_to_github=False,
        media_archive=archive,
    )
    outputs = pipe.register_tableset("observations", db_id="canary-observations")
    pipe.register_cloud_folder(
        FakeProvider(runner, "remote-root"),
        local_dir="gdrive",
        remote_id="remote-root",
        dev_remote_id="remote-dev",
    )
    pipe.set_tableset_order("survey_data", "observations")
    return pipe, surveys, outputs, factory, runner


def _survey_table(surveys):
    table = surveys.register_table(
        "surveys",
        schema=[
            FieldSpec("survey_id", "str", nullable=False, pk=True),
            FieldSpec("note", "str"),
            FieldSpec("photo", "media_ref"),
        ],
    )

    def _map(rows):
        return [
            {
                "survey_id": r["id"],
                "note": r.get("note", ""),
                "photo": r.get("photo"),
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    src = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "note": "meadow", "photo": "plot.jpg"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_map,
        frozen=True,
    )
    table.data_source_load_order(src)
    return table


def test_canary_end_to_end(tmp_path):
    pipe, surveys, outputs, factory, runner = _project(tmp_path)
    _survey_table(surveys)
    counts = outputs.register_table(
        "counts", schema=[FieldSpec("survey_id", "str", nullable=False, pk=True)]
    )
    assert counts is not None

    pipe.sync_cloud_folders()
    surveys.load_all()
    with outputs.write_connection() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS counts (survey_id TEXT PRIMARY KEY)")
        conn.execute("INSERT INTO counts (survey_id) VALUES ('A')")
    receipt = outputs.record_managed_write("counts", inserted=1)
    assert receipt.kind == "transform"

    with surveys.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "surveys" in names
        assert conn.execute("SELECT survey_id, note FROM surveys").fetchall() == [("A", "meadow")]
        (photo,) = conn.execute("SELECT photo FROM surveys").fetchone()
        assert isinstance(photo, int)
        assert conn.execute("SELECT name, status FROM media_index").fetchall() == [
            ("plot.jpg", "pending")
        ]
        conn.close()

    pipe.publish_outputs()
    assert pipe.is_consumable() is True
    assert surveys.is_consumable() is True
    assert outputs.is_consumable() is True
    assert factory.events == [] or all(e[0] == "write_released" for e in factory.events)
    assert any(call[0] == "from" for call in runner.calls)


def test_source_pk_dropping_mapping_attributes_ordinal(tmp_path):
    _pipe, surveys, _, _, _ = _project(tmp_path)
    table = surveys.register_table(
        "broken",
        schema=[FieldSpec("survey_id", "str", nullable=False, pk=True)],
    )

    def _drop(rows):
        # Legitimate fan-out shape, but the second row violates nullability.
        return [{"survey_id": r["id"]} if i == 0 else {} for i, r in enumerate(rows)]

    src = table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}, {"id": "B"}]),
        pk_rule=lambda r: r["id"],
        map_fn=_drop,
        frozen=False,
    )
    table.data_source_load_order(src)
    with pytest.raises(Exception, match=r"ordinal 1|row 1|#1"):
        surveys.load_all()
