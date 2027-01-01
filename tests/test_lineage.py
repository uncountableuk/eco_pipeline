"""Built-in step DAG lineage and initial 0-row transform receipts."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from eco_pipeline.folders import GoogleDrive
from eco_pipeline.interfaces import FieldSpec, ZippedCSV
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.steps import (
    Step,
    fetch_live_source,
    load_standard_tables,
    stage_raw,
)
from eco_pipeline.workflow import (
    MissingPrerequisiteError,
    Workflow,
    external_inputs,
)
from tests.fakes import (
    DictSource,
    FakeProvider,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)


def _pipe(tmp_path: Path) -> Pipeline:
    return Pipeline(
        tmp_path / "data",
        run_label="lineage",
        release_adapter_factory=FakeReleaseAdapterFactory(tmp_path / "releases"),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )


def test_stage_raw_inputs_are_derived_deduplicated_and_ordered(tmp_path):
    pipe = _pipe(tmp_path)
    folder = pipe.register_cloud_folder(
        FakeProvider(FakeSyncRunner(), "unused"), "gdrive", "prod", dev_remote_id="dev"
    )
    file_asset = folder.file("inputs/pkg.zip")
    folder_asset = folder.subdir("pulls")
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table_a = ts.register_table("a", schema=[FieldSpec("id", "str", pk=True)])
    table_b = ts.register_table("b", schema=[FieldSpec("id", "str", pk=True)])
    for table in (table_a, table_b):
        table.register_data_source(
            version="v1",
            source=ZippedCSV(folder, "inputs/pkg.zip", csv_file="a.csv", fetch_rule="never"),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: rows,
            frozen=True,
        )

    step = stage_raw("stage", tables=[table_a, table_b])
    local_inputs = list(step.inputs.values())
    assert len(local_inputs) == 1
    assert local_inputs[0].asset_id == file_asset.asset_id
    assert list(step.inputs) == ["source_0"]

    dir_table = ts.register_table("c", schema=[FieldSpec("id", "str", pk=True)])
    dir_table.register_data_source(
        version="v1",
        source=ZippedCSV(folder, None, zip_dir="pulls", csv_file="a.csv", fetch_rule="never"),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: rows,
        frozen=True,
    )
    dir_step = stage_raw("stage_dir", tables=[dir_table])
    assert next(iter(dir_step.inputs.values())).asset_id == folder_asset.asset_id

    plain = ts.register_table("plain", schema=[FieldSpec("id", "str", pk=True)])
    plain.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: rows,
        frozen=True,
    )
    assert stage_raw("stage_plain", tables=[plain]).inputs == {}


def test_stage_raw_prerequisite_detects_missing_source_and_complete_dag_describes(
    tmp_path,
):
    pipe = _pipe(tmp_path)
    driver = GoogleDrive({"GOOGLE_DRIVE_CLIENT_ID": "cid"}, runner=FakeSyncRunner())
    folder = pipe.register_cloud_folder(driver, "gdrive", "prod", dev_remote_id="dev")
    target = folder.file("inputs/live.zip")
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("items", schema=[FieldSpec("id", "str", nullable=False, pk=True)])
    table.register_data_source(
        version="v1",
        source=ZippedCSV(folder, "inputs/live.zip", csv_file="items.csv", fetch_rule="never"),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "__source_pk__": row["__source_pk__"]} for row in rows
        ],
        frozen=True,
    )
    report = pipe.local_file("output/report.txt")

    class _Api:
        asset_id = "api:live"
        kind = "api"
        label = "Live API"

        def fetch_live(self, dest: Path, *, refresh: bool = False) -> Path:
            return dest

    stage_step = stage_raw("stage", tables=[table])
    load_step = load_standard_tables(
        "load", database=db, tables=["items"], staged=[stage_step.outputs["raw"]]
    )
    fetch_step = fetch_live_source("fetch", api=_Api(), target=target)
    downstream = Step(
        "report",
        {"items": table},
        {"report": report},
        lambda items, report: None,
    )
    workflow = pipe.register_workflow(
        Workflow("full", [fetch_step, stage_step, load_step, downstream])
    )

    external = external_inputs(workflow)
    assert [(step.name, name) for step, name, _asset in external] == [("fetch", "api")]
    assert next(iter(stage_step.inputs.values())).asset_id == target.asset_id
    assert list(load_step.inputs.values()) == [stage_step.outputs["raw"]]
    output_ids = {asset.asset_id for asset in load_step.outputs.values()}
    assert table.asset_id in output_ids
    assert ts.asset_id in output_ids
    assert table in load_step.outputs.values()

    described = workflow.describe()
    for marker in ("fetch", "stage", "load", "report"):
        assert f"step_{marker}" in described
    assert target.asset_id in described
    assert table.asset_id in described
    assert "-->" in described
    # Without the live fetch producer, the same local source asset is an
    # external prerequisite and fails before the first step.
    pipe.register_workflow(Workflow("stage_only", [stage_step]))
    with pytest.raises(MissingPrerequisiteError, match="missing file"):
        pipe.run_workflow("stage_only")


def test_initial_zero_row_table_gets_one_transform_receipt_then_noops(tmp_path):
    pipe = _pipe(tmp_path)
    db = pipe.register_database("records", db_id="primary")
    ts = db.register_tableset("field")
    table = ts.register_table("empty_out", schema=[FieldSpec("id", "str", nullable=False, pk=True)])
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [],
        frozen=True,
    )
    ts.load_all()
    with ts.open_db() as path:
        conn = sqlite3.connect(path)
        try:
            rows = conn.execute("SELECT kind FROM batches ORDER BY batch_id").fetchall()
            assert ("transform",) in rows
            first_count = len(rows)
            assert conn.execute("SELECT COUNT(*) FROM empty_out").fetchone() == (0,)
        finally:
            conn.close()
    ts.load_all()
    with ts.open_db() as path:
        conn = sqlite3.connect(path)
        try:
            assert len(conn.execute("SELECT kind FROM batches").fetchall()) == first_count
        finally:
            conn.close()
