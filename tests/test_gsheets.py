"""Stdlib Google Sheets adapters (offline HTTP doubles only)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import pytest

from eco_pipeline.gsheets import BundledJSON, GoogleSheetsWorkbook, range_a1
from tests.fakes import FakeLog, ManualClock


class _Response:
    def __init__(self, status: int = 200, payload: dict[str, Any] | None = None) -> None:
        self.status = status
        self._body = json.dumps(payload or {}).encode("utf-8")
        self.closed = False

    def read(self) -> bytes:
        return self._body

    def close(self) -> None:
        self.closed = True


class _Opener:
    def __init__(self, responses: list[_Response] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[tuple[Any, float]] = []

    def __call__(self, request: Any, timeout: float = 30.0) -> _Response:
        self.calls.append((request, timeout))
        if self.responses:
            return self.responses.pop(0)
        return _Response(payload={"valueRanges": []})


class _Auth:
    def __init__(self, token: str = "sheets-access-token-value") -> None:  # noqa: S107 - fixture
        self.token = token
        self.calls = 0

    def access_token(self) -> str:
        self.calls += 1
        return self.token


def _batch_payload(values: list[list[list[str]]]) -> dict[str, Any]:
    return {
        "valueRanges": [
            {"range": f"r{i}", "majorDimension": "ROWS", "values": rows}
            for i, rows in enumerate(values)
        ]
    }


def _workbook(**kwargs: Any) -> tuple[GoogleSheetsWorkbook, _Opener]:
    opener = kwargs.pop("opener", _Opener([_Response(payload=_batch_payload([[]]))]))
    defaults: dict[str, Any] = {
        "auth": _Auth(),
        "spreadsheet_id": "sheet-id-1",
        "tabs": ["Reference Species", "Site Registry"],
        "opener": opener,
        "clock": ManualClock(datetime(2026, 12, 23, 10, 0, tzinfo=UTC)),
    }
    defaults.update(kwargs)
    return GoogleSheetsWorkbook(**defaults), opener


def test_batch_get_url_quotes_spaces_and_apostrophes_and_repeats_ranges():
    wb, _ = _workbook(tabs=["Reference Species", "Surveyor's Notes"])
    url = wb._batch_get_url()
    parsed = urlparse(url)
    assert parsed.scheme == "https" and parsed.netloc == "sheets.googleapis.com"
    assert parsed.path == "/v4/spreadsheets/sheet-id-1/values:batchGet"
    query = parse_qs(parsed.query, strict_parsing=True)
    assert query["ranges"] == ["'Reference Species'!A:Z", "'Surveyor''s Notes'!A:Z"]
    assert query["valueRenderOption"] == ["FORMATTED_VALUE"]
    assert "%27Reference%20Species%27%21A%3AZ" in parsed.query
    assert "%27Surveyor%27%27s%20Notes%27%21A%3AZ" in parsed.query
    assert unquote(parsed.query).count("ranges=") == 2


def test_workbook_fetch_is_one_round_trip_and_writes_deterministic_envelope(tmp_path):
    log = FakeLog()
    opener = _Opener(
        [
            _Response(
                payload=_batch_payload(
                    [
                        [["Species", "Latin"], ["Grass A", "Latin A"]],
                        [["Site name", "Region"], ["Meadow", "North"]],
                    ]
                )
            )
        ]
    )
    wb, _ = _workbook(
        tabs=["Reference Species", "Site Registry"],
        opener=opener,
        log=log,
    )
    dest = tmp_path / "inputs" / "ref_data.json"
    written = wb.fetch(dest)
    assert written == dest
    assert len(opener.calls) == 1
    request, _ = opener.calls[0]
    assert request.get_method() == "GET"
    assert request.get_header("Authorization") == "Bearer sheets-access-token-value"
    envelope = json.loads(dest.read_text(encoding="utf-8"))
    assert envelope["spreadsheet_id"] == "sheet-id-1"
    assert envelope["fetched_at"] == "2026-12-23T10:00:00+00:00"
    assert list(envelope["tabs"]) == ["Reference Species", "Site Registry"]
    assert envelope["tabs"]["Reference Species"] == [
        ["Species", "Latin"],
        ["Grass A", "Latin A"],
    ]
    assert envelope["tabs"]["Site Registry"] == [["Site name", "Region"], ["Meadow", "North"]]
    assert dest.read_text(encoding="utf-8").endswith("\n")
    assert log.codes() == ["GSHEETS_WORKBOOK_FETCHED"]


def test_workbook_aliases_and_errors(tmp_path):
    payload = _batch_payload([[["h"], ["v"]]])
    wb, _ = _workbook(tabs=["Only"], opener=_Opener([_Response(payload=payload)]))
    assert wb.fetch_ref_data(tmp_path / "a.json").exists()
    wb2, _ = _workbook(tabs=["Only"], opener=_Opener([_Response(payload=payload)]))
    assert wb2.get_live_sheets_ref_data(tmp_path / "b.json").exists()
    bad, _ = _workbook(opener=_Opener([_Response(status=500)]))
    with pytest.raises(RuntimeError, match="HTTP 500"):
        bad.fetch(tmp_path / "c.json")
    missing, _ = _workbook(opener=_Opener([_Response(payload={"spreadsheetId": "x"})]))
    with pytest.raises(RuntimeError, match="valueRanges"):
        missing.fetch(tmp_path / "d.json")
    with pytest.raises(ValueError, match="spreadsheet_id"):
        GoogleSheetsWorkbook(_Auth(), "", ["A"])
    with pytest.raises(ValueError, match="at least one"):
        GoogleSheetsWorkbook(_Auth(), "id", [])
    with pytest.raises(RuntimeError, match="auth object"):
        GoogleSheetsWorkbook(object(), "id", ["A"], opener=_Opener()).fetch_envelope()


def test_range_a1_helper():
    assert range_a1("Ref", "A1") == "'Ref'!A1"
    assert range_a1("Surveyor's Notes", "A:Z") == "'Surveyor''s Notes'!A:Z"


def _envelope(tmp_path, tabs: dict[str, list[list[Any]]]) -> Any:
    path = tmp_path / "ref_data.json"
    path.write_text(
        json.dumps({"spreadsheet_id": "id", "fetched_at": "now", "tabs": tabs}),
        encoding="utf-8",
    )
    return path


def test_bundled_json_header_row_zero_and_two(tmp_path):
    rows = [
        ["Species", "Latin", "Trailing "],
        ["Grass A", "Latin A", "Y"],
        ["Herb B", "Latin B", ""],
    ]
    path = _envelope(tmp_path, {"T": rows})
    records = list(BundledJSON(file=path, tab="T", header_row=0).load_records())
    assert records == [
        {"Species": "Grass A", "Latin": "Latin A", "Trailing ": "Y"},
        {"Species": "Herb B", "Latin": "Latin B", "Trailing ": ""},
    ]
    with_title = [["TITLE"], ["note"], *rows]
    path2 = _envelope(tmp_path, {"T": with_title})
    records2 = list(BundledJSON(file=path2, tab="T", header_row=2).load_records())
    assert records2 == records


def test_bundled_json_normalizes_padding_blank_rows_trailing_empty_headers(tmp_path):
    rows = [
        ["Species", "Latin", "", ""],
        ["Grass A"],
        ["", "   ", ""],
        ["Herb B", "line1\nline2", "extra", "ignored", "overflow"],
        [],
    ]
    path = _envelope(tmp_path, {"Notes": rows})
    records = list(BundledJSON(path, "Notes").load_records())
    assert records == [
        {"Species": "Grass A", "Latin": ""},
        {"Species": "Herb B", "Latin": "line1\nline2"},
    ]


def test_bundled_json_missing_tab_header_and_bad_envelope(tmp_path):
    path = _envelope(tmp_path, {"T": [["h"], ["v"]]})
    with pytest.raises(ValueError, match="missing"):
        list(BundledJSON(path, "Other").load_records())
    with pytest.raises(ValueError, match="header_row"):
        list(BundledJSON(path, "T", header_row=5).load_records())
    bad = tmp_path / "bad.json"
    bad.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        list(BundledJSON(bad, "T").load_records())
    with pytest.raises(ValueError, match="0-based"):
        BundledJSON(path, "T", header_row=-1)
