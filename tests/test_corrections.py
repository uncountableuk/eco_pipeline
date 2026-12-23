"""Audited frozen corrections: validation, patch/drop, audit, receipts."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from typing import Any

import pytest

from eco_pipeline import (
    CorrectionSet,
    CorrectionTargetMissingError,
    DropRecord,
    FieldSpec,
    PatchRecord,
    Pipeline,
)
from eco_pipeline.interfaces import FileSource
from tests.fakes import (
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)


class _MutableSource(FileSource):
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        super().__init__(None)
        self.rows = rows

    def load_records(self) -> Iterable[dict[str, Any]]:
        yield from (dict(row) for row in self.rows)


def _pipe(tmp_path, *, root="data", factory=None, clock=None):
    release_factory = factory or FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = Pipeline(
        tmp_path / root,
        run_label="corrections",
        release_adapter_factory=release_factory,
        sync_runner=FakeSyncRunner(),
        clock=clock or ManualClock(),
    )
    return pipe, release_factory


def _wire(
    tableset,
    *,
    rows: list[dict[str, Any]],
    frozen: bool = True,
    corrections: CorrectionSet | None = None,
    map_fn=None,
    spec=None,
):
    table = tableset.register_table(
        "items",
        schema=spec
        or [
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("name", "str"),
        ],
    )
    source = _MutableSource(rows)
    table.register_data_source(
        version="v1",
        source=source,
        pk_rule=lambda r: r["id"],
        map_fn=map_fn
        or (
            lambda rs: [
                {
                    "id": r["id"],
                    "name": r.get("name"),
                    "__source_pk__": r["__source_pk__"],
                }
                for r in rs
            ]
        ),
        corrections=corrections,
        frozen=frozen,
    )
    return table, source


def _log_lines(pipe) -> list[dict[str, Any]]:
    return [json.loads(line) for line in pipe.log.path.read_text(encoding="utf-8").splitlines()]


def _rows(tableset, sql: str):
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()


def _latest_detail(tableset, kind: str):
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            row = conn.execute(
                "SELECT detail_json FROM batches WHERE kind = ? ORDER BY batch_id DESC LIMIT 1",
                (kind,),
            ).fetchone()
            return json.loads(row[0]) if row else None
        finally:
            conn.close()


def test_correction_set_api_and_validation():
    patch = PatchRecord("A", {"name": "fixed"}, "typo")
    drop = DropRecord("B", "duplicate")
    corrections = CorrectionSet([patch, drop])
    assert len(corrections) == 2
    assert bool(corrections) is True
    assert list(corrections) == [patch, drop]
    assert corrections.items == (patch, drop)
    assert corrections == CorrectionSet([patch, drop])
    assert not CorrectionSet()
    with pytest.raises(ValueError, match="source_pk"):
        PatchRecord("", {"name": "x"}, "reason")
    with pytest.raises(ValueError, match="reason"):
        PatchRecord("A", {"name": "x"}, "  ")
    with pytest.raises(ValueError, match="source_pk"):
        DropRecord("", "reason")
    with pytest.raises(ValueError, match="reason"):
        DropRecord("A", "")
    with pytest.raises(ValueError, match="patches must be a mapping"):
        PatchRecord("A", ["not", "mapping"], "reason")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="PatchRecord or DropRecord"):
        CorrectionSet([{"source_pk": "A"}])  # type: ignore[list-item]


def test_register_rejects_nonempty_corrections_on_live_source(tmp_path):
    pipe, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table = tableset.register_table(
        "items", schema=[FieldSpec("id", "str", nullable=False, pk=True)]
    )
    with pytest.raises(ValueError, match="corrected upstream at source"):
        table.register_data_source(
            version="v1",
            source=_MutableSource([{"id": "A"}]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            corrections=CorrectionSet([PatchRecord("A", {"id": "X"}, "why")]),
            frozen=False,
        )
    with pytest.raises(ValueError, match="CorrectionSet"):
        table.register_data_source(
            version="v1",
            source=_MutableSource([{"id": "A"}]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            corrections=["bad"],  # type: ignore[arg-type]
            frozen=True,
        )
    with pytest.raises(ValueError, match="allow_empty"):
        table.register_data_source(
            version="v1",
            source=_MutableSource([{"id": "A"}]),
            pk_rule=lambda r: r["id"],
            map_fn=lambda rs: rs,
            allow_empty="yes",  # type: ignore[arg-type]
            frozen=False,
        )
    # Empty CorrectionSet on a live source is allowed (no-op).
    table.register_data_source(
        version="v1",
        source=_MutableSource([{"id": "A"}]),
        pk_rule=lambda r: r["id"],
        map_fn=lambda rs: rs,
        corrections=CorrectionSet(),
        frozen=False,
    )


def test_patch_and_drop_applied_before_map_fn_with_audit_and_receipt(tmp_path):
    pipe, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    seen: list[dict[str, Any]] = []

    def _map(rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
        seen.extend(dict(row) for row in rows)
        return [
            {"id": r["id"], "name": r["name"], "__source_pk__": r["__source_pk__"]} for r in rows
        ]

    corrections = CorrectionSet(
        [
            PatchRecord("A", {"name": "new"}, "fix typo"),
            DropRecord("B", "duplicate record"),
        ]
    )
    _wire(
        tableset,
        rows=[{"id": "A", "name": "old"}, {"id": "B", "name": "keep"}],
        corrections=corrections,
        map_fn=_map,
    )
    tableset.load_all()
    assert seen == [{"id": "A", "name": "new", "__source_pk__": "A"}]
    assert _rows(tableset, "SELECT id, name FROM items") == [("A", "new")]
    # Raw stays verbatim/frozen: both rows and old A payload untouched.
    raw = _rows(tableset, "SELECT source_pk, payload FROM raw ORDER BY source_pk")
    assert [(pk, json.loads(payload)) for pk, payload in raw] == [
        ("A", {"id": "A", "name": "old"}),
        ("B", {"id": "B", "name": "keep"}),
    ]
    corrections_logged = [
        line for line in _log_lines(pipe) if line["code"] == "RECORD_CORRECTION_APPLIED"
    ]
    assert len(corrections_logged) == 2
    by_action = {line["data"]["action"]: line for line in corrections_logged}
    assert by_action["patch"]["data"] == {
        "table": "items",
        "version": "v1",
        "source_pk": "A",
        "action": "patch",
        "reason": "fix typo",
    }
    assert by_action["drop"]["data"] == {
        "table": "items",
        "version": "v1",
        "source_pk": "B",
        "action": "drop",
        "reason": "duplicate record",
    }
    assert _latest_detail(tableset, "transform")["corrections"] == 2


def test_missing_correction_target_raises(tmp_path):
    pipe, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wire(
        tableset,
        rows=[{"id": "A", "name": "old"}],
        corrections=CorrectionSet([DropRecord("GHOST", "gone")]),
    )
    with pytest.raises(CorrectionTargetMissingError, match="GHOST") as excinfo:
        tableset.load_all()
    assert excinfo.value.missing == ("GHOST",)
    assert excinfo.value.table_id == "items"
    assert excinfo.value.version == "v1"


def test_patch_unknown_key_rejected_unless_allow_new_keys(tmp_path):
    pipe, _ = _pipe(tmp_path, root="reject")
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wire(
        tableset,
        rows=[{"id": "A", "name": "old"}],
        corrections=CorrectionSet([PatchRecord("A", {"extra": "x"}, "add key")]),
    )
    with pytest.raises(ValueError, match=r"unknown raw keys.*extra"):
        tableset.load_all()

    pipe2, _ = _pipe(tmp_path, root="allow")
    tableset2 = pipe2.register_tableset("ts", db_id="ts-db")

    def _map_with_extra(rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [
            {
                "id": r["id"],
                "name": r.get("extra", r.get("name")),
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    _wire(
        tableset2,
        rows=[{"id": "A", "name": "old"}],
        corrections=CorrectionSet(
            [PatchRecord("A", {"extra": "added"}, "add key", allow_new_keys=True)]
        ),
        map_fn=_map_with_extra,
    )
    tableset2.load_all()
    assert _rows(tableset2, "SELECT id, name FROM items") == [("A", "added")]
    assert _latest_detail(tableset2, "transform")["corrections"] == 1


def test_scoped_transform_applies_corrections(tmp_path):
    pipe, _ = _pipe(tmp_path)
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    table, _source = _wire(
        tableset,
        rows=[{"id": "A", "name": "old"}, {"id": "B", "name": "keep"}],
        corrections=CorrectionSet([PatchRecord("A", {"name": "fixed"}, "fix A")]),
    )
    report = table.transform_scoped("v1", pks=["A"])
    assert report.batch_id is not None
    assert _rows(tableset, "SELECT id, name FROM items ORDER BY id") == [("A", "fixed")]
    assert _latest_detail(tableset, "transform")["corrections"] == 1
    raw = _rows(tableset, "SELECT source_pk, payload FROM raw ORDER BY source_pk")
    assert json.loads(raw[0][1]) == {"id": "A", "name": "old"}


def test_changed_correction_set_updates_without_new_ingest_batch(tmp_path):
    pipe, factory = _pipe(tmp_path, root="p1")
    tableset = pipe.register_tableset("ts", db_id="ts-db")
    _wire(
        tableset,
        rows=[{"id": "A", "name": "old"}],
        corrections=CorrectionSet([PatchRecord("A", {"name": "v1"}, "first fix")]),
    )
    tableset.load_all()
    assert _rows(tableset, "SELECT id, name FROM items") == [("A", "v1")]

    pipe2, _ = _pipe(tmp_path, root="p1", factory=factory)
    tableset2 = pipe2.register_tableset("ts", db_id="ts-db")
    _wire(
        tableset2,
        rows=[{"id": "A", "name": "old"}],
        corrections=CorrectionSet([PatchRecord("A", {"name": "v2"}, "second fix")]),
    )
    tableset2.load_all()
    assert _rows(tableset2, "SELECT id, name FROM items") == [("A", "v2")]
    assert _rows(tableset2, "SELECT COUNT(*) FROM batches WHERE kind = 'ingest'") == [(1,)]
    assert _rows(tableset2, "SELECT COUNT(*) FROM batches WHERE kind = 'transform'") == [(2,)]
    assert _latest_detail(tableset2, "transform")["corrections"] == 1
    raw = _rows(tableset2, "SELECT payload FROM raw")
    assert [json.loads(payload) for (payload,) in raw] == [{"id": "A", "name": "old"}]
    assert tableset2.is_consumable() is True
