"""Stdlib Google Sheets adapters (offline HTTP doubles only)."""

from __future__ import annotations

import io
import json
import urllib.error
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import pytest

from eco_pipeline.gsheets import (
    BundledJSON,
    GoogleSheetsWorkbook,
    GoogleSheetTab,
    _column_letter,
    range_a1,
)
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
    assert query["ranges"] == ["'Reference Species'", "'Surveyor''s Notes'"]
    assert query["valueRenderOption"] == ["FORMATTED_VALUE"]
    assert "%27Reference%20Species%27" in parsed.query
    assert "%27Surveyor%27%27s%20Notes%27" in parsed.query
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
    assert range_a1("Ref") == "'Ref'"
    assert range_a1("Surveyor's Notes", "A:Z") == "'Surveyor''s Notes'!A:Z"


def test_workbook_default_full_tab_and_explicit_cell_range():
    full, _ = _workbook(tabs=["Wide", "Second"])
    query = parse_qs(urlparse(full._batch_get_url()).query, strict_parsing=True)
    assert query["ranges"] == ["'Wide'", "'Second'"]
    bounded, _ = _workbook(tabs=["Wide"], cell_range="A:ZZ")
    query = parse_qs(urlparse(bounded._batch_get_url()).query, strict_parsing=True)
    assert query["ranges"] == ["'Wide'!A:ZZ"]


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


def _metadata(sheet_id: int = 42, title: str = "Report") -> _Response:
    return _Response(
        payload={
            "sheets": [
                {
                    "properties": {
                        "sheetId": sheet_id,
                        "title": title,
                        "gridProperties": {"rowCount": 100, "columnCount": 39},
                    }
                }
            ]
        }
    )


def _tab(**kwargs: Any) -> tuple[Any, _Opener]:
    from eco_pipeline.gsheets import GoogleSheetTab

    opener = kwargs.pop(
        "opener",
        _Opener([_metadata(), _Response(payload={}), _Response(payload={})]),
    )
    sleeps: list[float] = kwargs.pop("sleeps", [])
    defaults: dict[str, Any] = {
        "auth": _Auth(),
        "spreadsheet_id": "prod-sheet",
        "tab_name": "Report",
        "opener": opener,
        "sleep": sleeps.append if sleeps is not None else None,
    }
    defaults.update(kwargs)
    return GoogleSheetTab(**defaults), opener


def test_google_sheet_tab_write_rows_payloads_and_log(tmp_path):
    log = FakeLog()
    tab, opener = _tab(log=log)
    result = tab.write_rows(["Species", "Latin"], [["Grass A", "Latin A"], ["Herb B", "Latin B"]])
    assert result["published"] is True
    assert result["rows"] == 2 and result["columns"] == 2
    assert result["row_count"] == 3 and result["column_count"] == 2
    assert len(opener.calls) == 3

    meta_req, _ = opener.calls[0]
    assert meta_req.get_method() == "GET"
    assert meta_req.full_url == (
        "https://sheets.googleapis.com/v4/spreadsheets/prod-sheet"
        "?fields=sheets.properties(sheetId,title,gridProperties)"
    )

    values_req, _ = opener.calls[1]
    assert values_req.get_method() == "PUT"
    assert values_req.full_url == (
        "https://sheets.googleapis.com/v4/spreadsheets/prod-sheet/values/"
        "%27Report%27%21A1?valueInputOption=USER_ENTERED"
    )
    assert values_req.get_header("Authorization") == "Bearer sheets-access-token-value"
    assert values_req.get_header("Content-type") == "application/json; charset=utf-8"
    assert json.loads(values_req.data.decode("utf-8")) == {
        "majorDimension": "ROWS",
        "values": [["Species", "Latin"], ["Grass A", "Latin A"], ["Herb B", "Latin B"]],
    }

    resize_req, _ = opener.calls[2]
    assert resize_req.get_method() == "POST"
    assert resize_req.full_url == (
        "https://sheets.googleapis.com/v4/spreadsheets/prod-sheet:batchUpdate"
    )
    assert json.loads(resize_req.data.decode("utf-8")) == {
        "requests": [
            {
                "updateSheetProperties": {
                    "properties": {
                        "sheetId": 42,
                        "gridProperties": {"rowCount": 3, "columnCount": 2},
                    },
                    "fields": "gridProperties.rowCount,gridProperties.columnCount",
                }
            }
        ]
    }
    assert log.codes() == ["GSHEETS_TAB_PUBLISHED"]


def test_google_sheet_tab_caches_sheet_id_and_supports_raw(tmp_path):
    tab, opener = _tab(value_input_option="RAW")
    tab.write_rows(["H"], [["a"]])
    tab.write_rows(["H"], [["b"]])
    assert len(opener.calls) == 5  # one metadata GET + two writes per call
    values_url = opener.calls[3][0].full_url
    assert "valueInputOption=RAW" in values_url


def test_google_sheet_tab_missing_tab_fails_loudly():
    opener = _Opener(
        [
            _Response(
                payload={
                    "sheets": [
                        {"properties": {"sheetId": 1, "title": "Other"}},
                        {"properties": {"sheetId": 2, "title": "Second"}},
                    ]
                }
            )
        ]
    )
    tab, _ = _tab(opener=opener)
    with pytest.raises(
        RuntimeError, match=r"tab 'Report' not found.*available: \['Other', 'Second'\]"
    ):
        tab.write_rows(["H"], [["v"]])
    assert len(opener.calls) == 1


def test_google_sheet_tab_quotes_tab_range_and_empty_rows_blank_first():
    opener = _Opener(
        [_metadata(title="Surveyor's Notes"), _Response(payload={}), _Response(payload={})]
    )
    tab, _ = _tab(tab_name="Surveyor's Notes", opener=opener)
    result = tab.write_rows(["Only"], [])
    assert result["row_count"] == 2 and result["column_count"] == 1
    assert len(opener.calls) == 4
    blank_req = opener.calls[1][0]
    assert blank_req.get_method() == "PUT"
    assert blank_req.full_url == (
        "https://sheets.googleapis.com/v4/spreadsheets/prod-sheet/values/"
        "%27Surveyor%27%27s%20Notes%27%21A2%3AA2?valueInputOption=USER_ENTERED"
    )
    assert json.loads(blank_req.data.decode("utf-8"))["values"] == [[""]]
    main_req = opener.calls[2][0]
    assert "%27Surveyor%27%27s%20Notes%27%21A1" in main_req.full_url
    assert json.loads(main_req.data.decode("utf-8"))["values"] == [["Only"]]
    assert opener.calls[3][0].get_method() == "POST"


def test_google_sheet_tab_shrinks_wide_columns_and_uses_last_col():
    headers = [f"c{i}" for i in range(18)]
    opener = _Opener(
        [
            _metadata(),
            _Response(payload={}),
            _Response(payload={}),
            _Response(payload={}),
        ]
    )
    tab, _ = _tab(opener=opener)
    tab.write_rows(headers, [])
    blank_url = opener.calls[1][0].full_url
    assert "%21A2%3AR2" in blank_url
    resize = json.loads(opener.calls[3][0].data.decode("utf-8"))
    props = resize["requests"][0]["updateSheetProperties"]["properties"]
    assert props["gridProperties"] == {"rowCount": 2, "columnCount": 18}
    assert resize["requests"][0]["updateSheetProperties"]["fields"] == (
        "gridProperties.rowCount,gridProperties.columnCount"
    )


def test_google_sheet_tab_retries_429_and_5xx_with_bounded_backoff():
    sleeps: list[float] = []
    opener = _Opener(
        [
            _Response(status=429),
            _metadata(),
            _Response(status=503),
            _Response(payload={}),
            _Response(payload={}),
        ]
    )
    tab, _ = _tab(opener=opener, sleeps=sleeps, backoff_base=1.0, backoff_max=2.0)
    result = tab.write_rows(["H"], [["v"]])
    assert result["published"] is True
    assert sleeps == [1.0, 1.0]
    assert len(opener.calls) == 5


def test_google_sheet_tab_retry_exhausted_and_nonretryable():
    sleeps: list[float] = []
    opener = _Opener([_Response(status=429) for _ in range(5)])
    tab, _ = _tab(opener=opener, sleeps=sleeps, max_attempts=4, backoff_base=3.0, backoff_max=4.0)
    with pytest.raises(RuntimeError, match="HTTP 429"):
        tab.write_rows(["H"], [])
    assert len(opener.calls) == 4
    assert sleeps == [3.0, 4.0, 4.0]

    opener2 = _Opener([_Response(status=404)])
    tab2, _ = _tab(opener=opener2, sleeps=[])
    with pytest.raises(RuntimeError, match="HTTP 404"):
        tab2.write_rows(["H"], [])
    assert len(opener2.calls) == 1


def test_google_sheet_tab_dev_preview_never_touches_production(tmp_path):
    log = FakeLog()
    opener = _Opener([])
    tab, _ = _tab(log=log, opener=opener, dev_mode=True, drive_dir=tmp_path / "drive")
    result = tab.write_rows(["Species", "Note"], [["Grass", "line1\nline2"]])
    assert result["published"] is False and result["dev_mode"] is True
    assert opener.calls == []
    preview = tmp_path / "drive-dev" / "output" / "_sheets_preview" / "Report.csv"
    assert Path(result["preview_path"]) == preview
    assert preview.exists()
    text = preview.read_text(encoding="utf-8")
    assert "Species,Note" in text and "Grass" in text and "line1\nline2" in text
    assert log.codes() == ["SHEET_PUBLISH_SKIPPED_DEV"]
    assert "prod-sheet" not in preview.read_text(encoding="utf-8")


def test_google_sheet_tab_dev_preview_with_explicit_paths(tmp_path):
    tab, opener = _tab(
        dev_mode=True,
        dev_preview_dir=tmp_path / "preview",
    )
    result = tab.write_rows(["H"], [])
    assert opener.calls == []
    assert Path(result["preview_path"]) == tmp_path / "preview" / "Report.csv"
    assert (tmp_path / "preview" / "Report.csv").exists()

    tab2, _ = _tab(dev_mode=True, dev_drive_dir=tmp_path / "devdrive")
    result2 = tab2.write_rows(["H"], [["v"]])
    assert Path(result2["preview_path"]) == (
        tmp_path / "devdrive" / "output" / "_sheets_preview" / "Report.csv"
    )


def test_google_sheet_tab_dev_spreadsheet_id_routes_http_to_dev():
    log = FakeLog()
    opener = _Opener([_metadata(sheet_id=7), _Response(payload={}), _Response(payload={})])
    tab, _ = _tab(
        log=log,
        opener=opener,
        dev_mode=True,
        dev_spreadsheet_id="dev-sheet",
    )
    result = tab.write_rows(["H"], [["v"]])
    assert result["published"] is True and result["spreadsheet_id"] == "dev-sheet"
    urls = [request.full_url for request, _ in opener.calls]
    assert all("prod-sheet" not in url for url in urls)
    assert all("dev-sheet" in url for url in urls)
    assert log.codes() == ["GSHEETS_TAB_PUBLISHED"]


def test_google_sheet_tab_asset_spec_surface_and_validation(tmp_path):
    from eco_pipeline.gsheets import GoogleSheetTab

    tab, _ = _tab()
    assert tab.kind == "gsheet"
    assert tab.asset_id == "gsheet:prod-sheet/Report"
    assert tab.label == "Google Sheet: Report"
    md = tab.describe_markdown()
    assert "prod-sheet" in md and "USER_ENTERED" in md
    dev = GoogleSheetTab(
        auth=_Auth(),
        spreadsheet_id="prod",
        tab_name="Report",
        dev_mode=True,
        dev_preview_dir=tmp_path / "preview",
    )
    assert "preview" in dev.describe_markdown()
    with pytest.raises(ValueError, match="tab_name"):
        GoogleSheetTab(_Auth(), "prod", "")
    with pytest.raises(ValueError, match="spreadsheet_id"):
        GoogleSheetTab(_Auth(), "", "Report")
    with pytest.raises(ValueError, match="value_input_option"):
        GoogleSheetTab(_Auth(), "prod", "Report", value_input_option="BAD")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_attempts"):
        GoogleSheetTab(_Auth(), "prod", "Report", max_attempts=0)
    with pytest.raises(RuntimeError, match="auth object"):
        GoogleSheetTab(object(), "prod", "Report", opener=_Opener()).write_rows(["H"], [])


def test_google_sheet_tab_mapping_rows_and_aliases(tmp_path):
    opener = _Opener([_metadata(), _Response(payload={}), _Response(payload={})])
    tab, _ = _tab(opener=opener)
    tab.write(["A", "B"], [{"A": "x", "B": "y"}])
    payload = json.loads(opener.calls[1][0].data.decode("utf-8"))
    assert payload["values"] == [["A", "B"], ["x", "y"]]


class _HybridOpener:
    def __init__(self, items: list[Any]) -> None:
        self.items = list(items)
        self.calls: list[tuple[Any, float]] = []

    def __call__(self, request: Any, timeout: float = 30.0) -> Any:
        self.calls.append((request, timeout))
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class _RaisingOpener:
    def __init__(self, exc: BaseException) -> None:
        self._exc = exc
        self.calls: list[tuple[Any, float]] = []

    def __call__(self, request: Any, timeout: float = 30.0) -> Any:
        self.calls.append((request, timeout))
        raise self._exc


class _GetTokenAuth:
    def __init__(self, token: str = "fallback-token-value") -> None:  # noqa: S107 - fixture
        self.token = token

    def get_access_token(self) -> str:
        return self.token


def test_column_letter_helper_edges():
    assert _column_letter(0) == "A"
    assert _column_letter(1) == "A"
    assert _column_letter(26) == "Z"
    assert _column_letter(27) == "AA"


def test_workbook_binding_bearer_fallback_and_no_clock():
    payload = _batch_payload([[["h"], ["v"]]])
    log = FakeLog()
    wb = GoogleSheetsWorkbook(
        _GetTokenAuth(), "id", "Tab", opener=_Opener([_Response(payload=payload)])
    )
    assert wb.bind_log(log) is wb
    clock = ManualClock(datetime(2026, 12, 23, 10, 0, tzinfo=UTC))
    assert wb.bind_clock(clock) is wb
    env = wb.fetch_envelope()
    assert env["fetched_at"] == "2026-12-23T10:00:00+00:00"
    assert log.codes() == ["GSHEETS_WORKBOOK_FETCHED"]

    wb2 = GoogleSheetsWorkbook(
        _GetTokenAuth(), "id", "Tab", opener=_Opener([_Response(payload=payload)])
    )
    env2 = wb2.fetch_envelope()
    assert datetime.fromisoformat(env2["fetched_at"]).tzinfo is not None


def test_workbook_http_errors_and_row_shape_normalization(tmp_path):
    http_error = urllib.error.HTTPError(
        "https://sheets.googleapis.com/x", 403, "Forbidden", {}, io.BytesIO(b"denied")
    )
    with pytest.raises(RuntimeError, match="HTTP 403: denied"):
        _workbook(opener=_RaisingOpener(http_error))[0].fetch_envelope()
    with pytest.raises(RuntimeError, match="offline"):
        _workbook(opener=_RaisingOpener(urllib.error.URLError("offline")))[0].fetch_envelope()
    with pytest.raises(RuntimeError, match="slow"):
        _workbook(opener=_RaisingOpener(TimeoutError("slow")))[0].fetch_envelope()

    payload = {
        "valueRanges": [
            {"values": "not-a-list"},
            {"values": [{"a": 1, "b": 2}, "scalar"]},
        ]
    }
    wb, _ = _workbook(tabs=["A", "B"], opener=_Opener([_Response(payload=payload)]))
    env = wb.fetch_envelope()
    assert env["tabs"]["A"] == []
    assert env["tabs"]["B"] == [[1, 2], ["scalar"]]

    target_dir = tmp_path / "outdir"
    target_dir.mkdir()
    wb2, _ = _workbook(
        tabs=["A"],
        opener=_Opener([_Response(payload=_batch_payload([[["h"], ["v"]]]))]),
    )
    written = wb2.fetch(target_dir)
    assert written == target_dir / "ref_data.json"
    assert written.exists()


def test_bundled_json_relative_folder_and_envelope_shape_errors(tmp_path):
    _envelope(tmp_path, {"T": [["h"], ["v"]]})
    folder = SimpleNamespace(local_dir=tmp_path)
    assert list(BundledJSON("ref_data.json", "T", folder=folder).load_records()) == [{"h": "v"}]

    bad_tabs = tmp_path / "bad_tabs.json"
    bad_tabs.write_text(json.dumps({"tabs": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="no tabs object"):
        list(BundledJSON(bad_tabs, "T").load_records())

    bad_rows = tmp_path / "bad_rows.json"
    bad_rows.write_text(json.dumps({"tabs": {"T": "not-a-list"}}), encoding="utf-8")
    with pytest.raises(ValueError, match="list of rows"):
        list(BundledJSON(bad_rows, "T").load_records())

    bad_header = tmp_path / "bad_header.json"
    bad_header.write_text(json.dumps({"tabs": {"T": ["not-a-list"]}}), encoding="utf-8")
    with pytest.raises(ValueError, match="header row must be a list"):
        list(BundledJSON(bad_header, "T").load_records())

    mixed_rows = _envelope(tmp_path, {"T": [["h"], "skip-me", ["v"]]})
    assert list(BundledJSON(mixed_rows, "T").load_records()) == [{"h": "v"}]


def test_tab_binding_describe_bearer_and_preview_fallback(tmp_path):
    tab = GoogleSheetTab(
        _GetTokenAuth(),
        "prod",
        "Report",
        dev_mode=True,
        dev_spreadsheet_id="dev-sheet",
        dev_preview_dir=tmp_path / "preview",
    )
    md = tab.describe_markdown()
    assert "Dev spreadsheet" in md and "dev-sheet" in md
    log = FakeLog()
    assert tab.bind_log(log) is tab
    assert tab.bind_clock(ManualClock()) is tab
    tab._backoff_base = 0
    tab._backoff(0, 429)  # no sleep when delay <= 0

    fallback = GoogleSheetTab(_Auth(), "prod", "Report", dev_mode=True)
    assert fallback._preview_path() == (
        Path("drive-dev") / "output" / "_sheets_preview" / "Report.csv"
    )

    opener = _Opener([_metadata(), _Response(payload={}), _Response(payload={})])
    live_tab, _ = _tab(auth=_GetTokenAuth(), opener=opener)
    assert live_tab.write_rows(["H"], [["v"]])["published"] is True
    assert opener.calls[0][0].get_header("Authorization") == "Bearer fallback-token-value"


def test_tab_send_json_http_error_retry_and_failures():
    sleeps: list[float] = []
    http_error = urllib.error.HTTPError(
        "https://sheets.googleapis.com/x", 503, "Unavailable", {}, io.BytesIO(b"try-again")
    )
    opener = _HybridOpener([http_error, _metadata(), _Response(payload={}), _Response(payload={})])
    tab, _ = _tab(opener=opener, sleeps=sleeps)
    assert tab.write_rows(["H"], [["v"]])["published"] is True
    assert sleeps == [0.5]

    terminal = urllib.error.HTTPError(
        "https://sheets.googleapis.com/x", 400, "Bad", {}, io.BytesIO(b"nope")
    )
    tab2, _ = _tab(opener=_HybridOpener([terminal]))
    with pytest.raises(RuntimeError, match="HTTP 400: nope"):
        tab2.write_rows(["H"], [])

    tab3, _ = _tab(opener=_HybridOpener([urllib.error.URLError("offline")]))
    with pytest.raises(RuntimeError, match="offline"):
        tab3.write_rows(["H"], [])

    tab4, _ = _tab(opener=_HybridOpener([TimeoutError("slow")]))
    with pytest.raises(RuntimeError, match="slow"):
        tab4.write_rows(["H"], [])

    tab5, _ = _tab(opener=_Opener([]))
    tab5._max_attempts = 0
    with pytest.raises(RuntimeError, match="after 0 attempts"):
        tab5.write_rows(["H"], [])


def test_tab_metadata_shape_and_sheet_id_errors():
    tab, _ = _tab(opener=_Opener([_Response(payload={})]))
    with pytest.raises(RuntimeError, match="no sheets list"):
        tab.write_rows(["H"], [])

    opener = _Opener(
        [
            _Response(
                payload={
                    "sheets": [
                        {"properties": None},
                        "garbage",
                        {"properties": {"title": "Report", "sheetId": 9}},
                    ]
                }
            ),
            _Response(payload={}),
            _Response(payload={}),
        ]
    )
    tab2, _ = _tab(opener=opener)
    assert tab2.write_rows(["H"], [["v"]])["sheet_id"] == 9

    tab3, _ = _tab(
        opener=_Opener(
            [_Response(payload={"sheets": [{"properties": {"title": "Report", "sheetId": "bad"}}]})]
        )
    )
    with pytest.raises(RuntimeError, match="no integer sheetId"):
        tab3.write_rows(["H"], [["v"]])


def test_bundled_json_accepts_local_file_asset_and_fspath(tmp_path):
    import os

    from eco_pipeline.folders import LocalFile

    asset = LocalFile("inputs/ref_data.json", data_root=tmp_path)
    path = asset.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "spreadsheet_id": "id",
                "fetched_at": "now",
                "tabs": {"T": [["id", "name"], ["A", "Alpha"]]},
            }
        ),
        encoding="utf-8",
    )
    source = BundledJSON(file=asset, tab="T")
    assert list(source.load_records()) == [{"id": "A", "name": "Alpha"}]
    assert os.fspath(asset) == str(path)
    assert Path(asset) == path
