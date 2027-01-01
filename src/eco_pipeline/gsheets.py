"""Stdlib Google Sheets v4 adapters (read reference tabs, publish tabs).

Inbound: :class:`GoogleSheetsWorkbook` fetches configured tabs in one
``values:batchGet`` round-trip and writes a deterministic UTF-8
``ref_data.json`` envelope; :class:`BundledJSON` replays one tab from that
envelope as ``dict[str, str]`` rows for ``RawStore``.

Outbound: :class:`GoogleSheetTab` performs non-destructive in-place
``values:update`` writes from ``A1`` followed by a grid resize, with a
local dev preview when no dev spreadsheet is configured.
"""

from __future__ import annotations

import csv
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from eco_pipeline.folders import LocalFile
from eco_pipeline.google_auth import _close, _read_body, _read_json, _status_code
from eco_pipeline.interfaces import Clock, FileSource

SHEETS_BASE_URL = "https://sheets.googleapis.com"
DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_ATTEMPTS = 4
DEFAULT_BACKOFF_BASE = 0.5
DEFAULT_BACKOFF_MAX = 8.0


def range_a1(tab: str, a1: str | None = None) -> str:
    """Quote a tab name for A1 addressing; no ``a1`` requests the whole tab."""
    escaped = tab.replace("'", "''")
    if a1 is None:
        return f"'{escaped}'"
    return f"'{escaped}'!{a1}"


def _column_letter(index: int) -> str:
    """1-based column number -> spreadsheet letter(s) (1 -> A, 27 -> AA)."""
    if index < 1:
        index = 1
    letters: list[str] = []
    while index:
        index, remainder = divmod(index - 1, 26)
        letters.append(chr(ord("A") + remainder))
    return "".join(reversed(letters))


def _normalize_row(row: Sequence[Any]) -> list[str]:
    return ["" if cell is None else str(cell) for cell in row]


class GoogleSheetsWorkbook:
    """Configured inbound workbook: one ``values:batchGet`` per fetch."""

    def __init__(
        self,
        auth: Any,
        spreadsheet_id: str,
        tabs: Sequence[str],
        *,
        log: Any = None,
        clock: Clock | None = None,
        opener: Callable[..., Any] | None = None,
        base_url: str = SHEETS_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT,
        cell_range: str | None = None,
    ) -> None:
        if not isinstance(spreadsheet_id, str) or not spreadsheet_id:
            raise ValueError("GoogleSheetsWorkbook needs a non-empty spreadsheet_id")
        tab_list = [tabs] if isinstance(tabs, str) else [str(tab) for tab in tabs]
        if not tab_list or any(not tab for tab in tab_list):
            raise ValueError("GoogleSheetsWorkbook needs at least one non-empty tab name")
        self.auth = auth
        self.spreadsheet_id = spreadsheet_id
        self.tabs = tab_list
        self._log = log
        self._clock = clock
        self._opener = opener
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self.cell_range = cell_range

    @property
    def asset_id(self) -> str:
        return f"api:gsheets/{self.spreadsheet_id}"

    @property
    def kind(self) -> str:
        return "api"

    @property
    def label(self) -> str:
        return f"Google Sheets workbook: {self.spreadsheet_id}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        return "\n".join(
            [
                f"### {self.label}",
                "",
                f"- **Asset ID:** `{self.asset_id}`",
                f"- **Kind:** `{self.kind}`",
                f"- **Spreadsheet:** `{self.spreadsheet_id}`",
                f"- **Tabs:** {', '.join(f'`{tab}`' for tab in self.tabs)}",
            ]
        )

    def bind_log(self, log: Any) -> GoogleSheetsWorkbook:
        """Attach the run log after construction."""
        self._log = log
        return self

    def bind_clock(self, clock: Clock | None) -> GoogleSheetsWorkbook:
        """Attach the run clock after construction."""
        self._clock = clock
        return self

    def _now(self) -> datetime:
        if self._clock is not None:
            return self._clock.utcnow()
        return datetime.now(UTC)

    def _bearer(self) -> str:
        getter = getattr(self.auth, "access_token", None)
        if callable(getter):
            return str(getter())
        getter = getattr(self.auth, "get_access_token", None)
        if callable(getter):
            return str(getter())
        raise RuntimeError("GoogleSheetsWorkbook needs an auth object with access_token()")

    def _batch_get_url(self) -> str:
        ranges = [range_a1(tab, self.cell_range) for tab in self.tabs]
        query = urllib.parse.urlencode(
            [("ranges", value) for value in ranges] + [("valueRenderOption", "FORMATTED_VALUE")],
            quote_via=urllib.parse.quote,
            safe="",
        )
        return f"{self._base_url}/v4/spreadsheets/{self.spreadsheet_id}/values:batchGet?{query}"

    def _get_json(self, url: str) -> dict[str, Any]:
        request = urllib.request.Request(  # noqa: S310 - fixed Google Sheets HTTPS endpoint
            url,
            headers={"Authorization": f"Bearer {self._bearer()}"},
            method="GET",
        )
        opener = self._opener or urllib.request.urlopen
        try:
            response = opener(request, timeout=self._timeout)
        except urllib.error.HTTPError as exc:
            try:
                detail = _read_body(exc).decode("utf-8", errors="replace")[:300]
            finally:
                _close(exc)
            raise RuntimeError(f"Sheets batchGet failed: HTTP {exc.code}: {detail}") from None
        except (urllib.error.URLError, TimeoutError) as exc:
            raise RuntimeError(f"Sheets batchGet failed: {exc}") from None
        try:
            status = _status_code(response)
            if status != 200:
                detail = _read_body(response).decode("utf-8", errors="replace")[:300]
                raise RuntimeError(f"Sheets batchGet failed: HTTP {status}: {detail}")
            return _read_json(response)
        finally:
            _close(response)

    def fetch_envelope(self) -> dict[str, Any]:
        """Fetch all configured tabs and build the ``ref_data.json`` envelope."""
        payload = self._get_json(self._batch_get_url())
        value_ranges = payload.get("valueRanges")
        if not isinstance(value_ranges, list):
            raise RuntimeError("Sheets batchGet response has no valueRanges list")
        tabs: dict[str, list[list[Any]]] = {}
        row_counts: dict[str, int] = {}
        for index, tab in enumerate(self.tabs):
            entry = value_ranges[index] if index < len(value_ranges) else {}
            raw_rows = entry.get("values", []) if isinstance(entry, Mapping) else []
            if not isinstance(raw_rows, list):
                raw_rows = []
            rows: list[list[Any]] = []
            for raw_row in raw_rows:
                if isinstance(raw_row, list):
                    rows.append(list(raw_row))
                elif isinstance(raw_row, Mapping):
                    rows.append(list(raw_row.values()))
                else:
                    rows.append([raw_row])
            tabs[tab] = rows
            row_counts[tab] = len(rows)
        envelope = {
            "spreadsheet_id": self.spreadsheet_id,
            "fetched_at": self._now().isoformat(),
            "tabs": tabs,
        }
        if self._log is not None:
            self._log.info(
                "GSHEETS_WORKBOOK_FETCHED",
                f"google sheets workbook fetched ({len(self.tabs)} tabs)",
                {
                    "spreadsheet_id": self.spreadsheet_id,
                    "tabs": list(self.tabs),
                    "rows": row_counts,
                },
            )
        return envelope

    def fetch(self, dest_path: str | Path) -> Path:
        """Fetch configured tabs and atomically write the UTF-8 JSON envelope."""
        target = Path(dest_path)
        if target.is_dir():
            target = target / "ref_data.json"
        envelope = self.fetch_envelope()
        target.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(envelope, ensure_ascii=False, indent=2) + "\n"
        tmp = target.with_name(target.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, target)
        return target

    def fetch_ref_data(self, dest_path: str | Path) -> Path:
        """Alias for :meth:`fetch`."""
        return self.fetch(dest_path)

    def get_live_sheets_ref_data(self, dest_path: str | Path) -> Path:
        """Alias for :meth:`fetch` used by live-pull steps."""
        return self.fetch(dest_path)


class BundledJSON(FileSource):
    """FileSource replaying one tab from a ``ref_data.json`` envelope."""

    def __init__(
        self,
        file: str | Path | LocalFile,
        tab: str,
        header_row: int = 0,
        *,
        folder: Any = None,
    ) -> None:
        super().__init__(folder)
        if header_row < 0:
            raise ValueError("header_row must be a 0-based non-negative index")
        if isinstance(file, LocalFile):
            self._file_asset: LocalFile | None = file
            self.file = Path(file.rel_path)
        else:
            self._file_asset = None
            self.file = Path(file)
        self.tab = tab
        self.header_row = header_row

    @property
    def file_asset(self) -> LocalFile | None:
        """Public reference to the ``LocalFile`` asset backing this source."""
        return self._file_asset

    def _path(self) -> Path:
        if self._file_asset is not None:
            return self._file_asset.resolve()
        if self.file.is_absolute() or self.folder is None:
            return self.file
        return self._base_dir() / self.file

    def load_records(self) -> Iterable[dict[str, Any]]:
        """Yield ``dict[str, str]`` rows for the configured tab."""
        path = self._path()
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, Mapping):
            raise ValueError(f"{path}: ref_data envelope must be a JSON object")
        tabs = payload.get("tabs")
        if not isinstance(tabs, Mapping):
            raise ValueError(f"{path}: ref_data envelope has no tabs object")
        if self.tab not in tabs:
            available = list(tabs.keys())
            raise ValueError(f"{path}: tab {self.tab!r} missing (available: {available})")
        rows = tabs[self.tab]
        if not isinstance(rows, list):
            raise ValueError(f"{path}: tab {self.tab!r} must be a list of rows")
        if self.header_row >= len(rows):
            raise ValueError(
                f"{path}: tab {self.tab!r} has no row {self.header_row} for header_row"
            )
        header_raw = rows[self.header_row]
        if not isinstance(header_raw, list):
            raise ValueError(f"{path}: tab {self.tab!r} header row must be a list")
        header = _normalize_row(header_raw)
        while header and header[-1] == "":
            header.pop()
        width = len(header)
        for raw_row in rows[self.header_row + 1 :]:
            if not isinstance(raw_row, list):
                continue
            cells = _normalize_row(raw_row)
            if all(not cell.strip() for cell in cells):
                continue
            if len(cells) < width:
                cells.extend([""] * (width - len(cells)))
            elif len(cells) > width:
                cells = cells[:width]
            yield dict(zip(header, cells, strict=True))


class GoogleSheetTab:
    """Outbound ``AssetSpec``-shaped writer for one Google Sheets tab."""

    kind = "gsheet"

    def __init__(
        self,
        auth: Any,
        spreadsheet_id: str,
        tab_name: str = "",
        *,
        tab: str | None = None,
        dev_spreadsheet_id: str | None = None,
        dev_mode: bool = False,
        drive_dir: str | Path | None = None,
        dev_drive_dir: str | Path | None = None,
        dev_preview_dir: str | Path | None = None,
        preview_dir: str | Path | None = None,
        value_input_option: Literal["USER_ENTERED", "RAW"] = "USER_ENTERED",
        log: Any = None,
        clock: Clock | None = None,
        opener: Callable[..., Any] | None = None,
        base_url: str = SHEETS_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        backoff_max: float = DEFAULT_BACKOFF_MAX,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        resolved_tab = tab_name or (tab or "")
        if not resolved_tab:
            raise ValueError("GoogleSheetTab needs a non-empty tab_name")
        if not isinstance(spreadsheet_id, str) or not spreadsheet_id:
            raise ValueError("GoogleSheetTab needs a non-empty spreadsheet_id")
        if value_input_option not in ("USER_ENTERED", "RAW"):
            raise ValueError(
                f"value_input_option must be 'USER_ENTERED' or 'RAW', got {value_input_option!r}"
            )
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.auth = auth
        self.spreadsheet_id = spreadsheet_id
        self.tab_name = resolved_tab
        self.dev_spreadsheet_id = dev_spreadsheet_id
        self.dev_mode = bool(dev_mode)
        self.drive_dir = Path(drive_dir) if drive_dir is not None else None
        self.dev_drive_dir = Path(dev_drive_dir) if dev_drive_dir is not None else None
        explicit_preview = dev_preview_dir if dev_preview_dir is not None else preview_dir
        self._explicit_preview = explicit_preview is not None
        self._preview_dir = Path(explicit_preview) if explicit_preview is not None else None
        self._runtime_preview_root: Path | None = None
        self.value_input_option = value_input_option
        self._log = log
        self._clock = clock
        self._opener = opener
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base
        self._backoff_max = backoff_max
        self._sleep = sleep
        self._sheet_ids: dict[tuple[str, str], int] = {}

    # -- AssetSpec surface ----------------------------------------------

    @property
    def asset_id(self) -> str:
        """Globally unique deterministic asset ID."""
        return f"gsheet:{self.spreadsheet_id}/{self.tab_name}"

    @property
    def label(self) -> str:
        """Concise human-readable label."""
        return f"Google Sheet: {self.tab_name}"

    def describe_markdown(self, dev_mode: bool = False) -> str:
        """Cold-reader Markdown summary of the sheet target."""
        effective_dev = self.dev_mode or dev_mode
        lines = [
            f"### {self.label}",
            "",
            f"- **Asset ID:** `{self.asset_id}`",
            f"- **Kind:** `{self.kind}`",
            f"- **Spreadsheet:** `{self.spreadsheet_id}`",
            f"- **Tab:** `{self.tab_name}`",
            f"- **Value input option:** `{self.value_input_option}`",
        ]
        if self.dev_spreadsheet_id:
            lines.append(f"- **Dev spreadsheet:** `{self.dev_spreadsheet_id}`")
        if effective_dev and not self.dev_spreadsheet_id:
            lines.append(f"- **Dev preview:** `{self._preview_path()}`")
        return "\n".join(lines)

    # -- binding ---------------------------------------------------------

    def bind_log(self, log: Any) -> GoogleSheetTab:
        """Attach the run log after construction."""
        self._log = log
        return self

    def bind_clock(self, clock: Clock | None) -> GoogleSheetTab:
        """Attach the run clock after construction."""
        self._clock = clock
        return self

    def bind_runtime(
        self,
        *,
        dev_mode: bool | None = None,
        preview_root: str | Path | None = None,
    ) -> GoogleSheetTab:
        """Bind effective workflow dev mode and an absolute preview root."""
        if dev_mode is not None:
            self.dev_mode = bool(dev_mode)
        if preview_root is not None and not self._explicit_preview:
            self._runtime_preview_root = Path(preview_root)
        return self

    # -- HTTP / retry ----------------------------------------------------

    def _bearer(self) -> str:
        getter = getattr(self.auth, "access_token", None)
        if callable(getter):
            return str(getter())
        getter = getattr(self.auth, "get_access_token", None)
        if callable(getter):
            return str(getter())
        raise RuntimeError("GoogleSheetTab needs an auth object with access_token()")

    @staticmethod
    def _retryable(status: int) -> bool:
        return status == 429 or 500 <= status <= 599

    def _backoff(self, attempt: int, status: int) -> None:
        delay = min(self._backoff_base * (2**attempt), self._backoff_max)
        if delay <= 0:
            return
        sleeper = self._sleep or time.sleep
        sleeper(delay)

    def _send_json(
        self, method: str, url: str, payload: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        data = None
        headers = {"Authorization": f"Bearer {self._bearer()}"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        opener = self._opener or urllib.request.urlopen
        for attempt in range(self._max_attempts):
            request = urllib.request.Request(  # noqa: S310 - fixed Google Sheets HTTPS endpoint
                url, data=data, headers=headers, method=method
            )
            try:
                response = opener(request, timeout=self._timeout)
            except urllib.error.HTTPError as exc:
                status = exc.code
                try:
                    detail = _read_body(exc).decode("utf-8", errors="replace")[:300]
                finally:
                    _close(exc)
                if self._retryable(status) and attempt < self._max_attempts - 1:
                    self._backoff(attempt, status)
                    continue
                raise RuntimeError(
                    f"Sheets {method} request failed: HTTP {status}: {detail}"
                ) from None
            except (urllib.error.URLError, TimeoutError) as exc:
                raise RuntimeError(f"Sheets {method} request failed: {exc}") from None
            try:
                status = _status_code(response)
                if status == 200:
                    return _read_json(response)
                detail = _read_body(response).decode("utf-8", errors="replace")[:300]
                if self._retryable(status) and attempt < self._max_attempts - 1:
                    self._backoff(attempt, status)
                    continue
                raise RuntimeError(f"Sheets {method} request failed: HTTP {status}: {detail}")
            finally:
                _close(response)
        raise RuntimeError(f"Sheets {method} request failed after {self._max_attempts} attempts")

    def _effective_spreadsheet_id(self) -> str | None:
        if self.dev_mode:
            return self.dev_spreadsheet_id or None
        return self.spreadsheet_id

    def _metadata_url(self, spreadsheet_id: str) -> str:
        return (
            f"{self._base_url}/v4/spreadsheets/{spreadsheet_id}"
            "?fields=sheets.properties(sheetId,title,gridProperties)"
        )

    def _sheet_id(self, spreadsheet_id: str) -> int:
        key = (spreadsheet_id, self.tab_name)
        cached = self._sheet_ids.get(key)
        if cached is not None:
            return cached
        payload = self._send_json("GET", self._metadata_url(spreadsheet_id))
        sheets = payload.get("sheets")
        if not isinstance(sheets, list):
            raise RuntimeError("Sheets metadata response has no sheets list")
        titles: list[Any] = []
        for sheet in sheets:
            props = sheet.get("properties") if isinstance(sheet, Mapping) else None
            if not isinstance(props, Mapping):
                continue
            title = props.get("title")
            titles.append(title)
            if title == self.tab_name:
                sheet_id = props.get("sheetId")
                if isinstance(sheet_id, bool) or not isinstance(sheet_id, int):
                    raise RuntimeError(
                        f"Sheets tab {self.tab_name!r} metadata has no integer sheetId"
                    )
                self._sheet_ids[key] = sheet_id
                return sheet_id
        raise RuntimeError(
            f"Sheets tab {self.tab_name!r} not found in spreadsheet {spreadsheet_id!r}"
            f" (available: {titles})"
        )

    # -- preview CSV -----------------------------------------------------

    def _preview_path(self) -> Path:
        if self._preview_dir is not None:
            return self._preview_dir / f"{self.tab_name}.csv"
        if self.dev_drive_dir is not None:
            base = self.dev_drive_dir
        elif self.drive_dir is not None:
            base = self.drive_dir
            if self.dev_mode and not base.name.endswith("-dev"):
                base = base.parent / f"{base.name}-dev"
        elif self._runtime_preview_root is not None:
            base = self._runtime_preview_root
        else:
            base = Path("drive-dev")
        return base / "output" / "_sheets_preview" / f"{self.tab_name}.csv"

    def _write_preview(self, headers: list[Any], rows: list[list[Any]]) -> dict[str, Any]:
        path = self._preview_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["" if cell is None else str(cell) for cell in headers])
            for row in rows:
                writer.writerow(["" if cell is None else str(cell) for cell in row])
        os.replace(tmp, path)
        if self._log is not None:
            self._log.info(
                "SHEET_PUBLISH_SKIPPED_DEV",
                f"sheet publish skipped in dev mode ({self.tab_name}: preview written)",
                {
                    "tab_name": self.tab_name,
                    "spreadsheet_id": self.spreadsheet_id,
                    "preview_path": str(path),
                    "rows": len(rows),
                    "columns": len(headers),
                },
            )
        return {
            "published": False,
            "dev_mode": True,
            "spreadsheet_id": self.spreadsheet_id,
            "tab_name": self.tab_name,
            "rows": len(rows),
            "columns": len(headers),
            "preview_path": str(path),
        }

    # -- outbound write --------------------------------------------------

    def _values_url(self, spreadsheet_id: str, tab: str, a1: str) -> str:
        encoded = urllib.parse.quote(range_a1(tab, a1), safe="")
        return f"{self._base_url}/v4/spreadsheets/{spreadsheet_id}/values/{encoded}"

    def write_rows(self, headers: Sequence[Any], rows: Iterable[Any]) -> dict[str, Any]:
        """Non-destructively overwrite the tab from A1, then resize both axes."""
        header_list = ["" if cell is None else cell for cell in headers]
        row_list: list[list[Any]] = []
        for row in rows:
            if isinstance(row, Mapping):
                row_list.append([row.get(header, "") for header in header_list])
                continue
            cells = ["" if cell is None else cell for cell in row]
            row_list.append(cells)
        effective = self._effective_spreadsheet_id()
        if effective is None:
            return self._write_preview(header_list, row_list)

        sheet_id = self._sheet_id(effective)
        row_count = max(2, len(row_list) + 1)
        column_count = max(1, len(header_list))
        last_col = _column_letter(column_count)

        if not row_list:
            blank_url = (
                self._values_url(effective, self.tab_name, f"A2:{last_col}2")
                + f"?valueInputOption={urllib.parse.quote(self.value_input_option)}"
            )
            self._send_json(
                "PUT",
                blank_url,
                {"majorDimension": "ROWS", "values": [["" for _ in range(column_count)]]},
            )

        values_url = (
            self._values_url(effective, self.tab_name, "A1")
            + f"?valueInputOption={urllib.parse.quote(self.value_input_option)}"
        )
        self._send_json(
            "PUT",
            values_url,
            {"majorDimension": "ROWS", "values": [header_list, *row_list]},
        )

        resize_url = f"{self._base_url}/v4/spreadsheets/{effective}:batchUpdate"
        resize_payload = {
            "requests": [
                {
                    "updateSheetProperties": {
                        "properties": {
                            "sheetId": sheet_id,
                            "gridProperties": {
                                "rowCount": row_count,
                                "columnCount": column_count,
                            },
                        },
                        "fields": "gridProperties.rowCount,gridProperties.columnCount",
                    }
                }
            ]
        }
        self._send_json("POST", resize_url, resize_payload)
        if self._log is not None:
            self._log.info(
                "GSHEETS_TAB_PUBLISHED",
                f"google sheet tab published ({self.tab_name}: {len(row_list)} rows)",
                {
                    "tab_name": self.tab_name,
                    "spreadsheet_id": effective,
                    "sheet_id": sheet_id,
                    "rows": len(row_list),
                    "columns": len(header_list),
                    "row_count": row_count,
                    "column_count": column_count,
                    "value_input_option": self.value_input_option,
                    "dev_mode": self.dev_mode,
                },
            )
        return {
            "published": True,
            "dev_mode": self.dev_mode,
            "spreadsheet_id": effective,
            "tab_name": self.tab_name,
            "sheet_id": sheet_id,
            "rows": len(row_list),
            "columns": len(header_list),
            "row_count": row_count,
            "column_count": column_count,
            "value_input_option": self.value_input_option,
        }

    write = write_rows


__all__ = [
    "DEFAULT_BACKOFF_BASE",
    "DEFAULT_BACKOFF_MAX",
    "DEFAULT_MAX_ATTEMPTS",
    "DEFAULT_TIMEOUT",
    "SHEETS_BASE_URL",
    "BundledJSON",
    "GoogleSheetTab",
    "GoogleSheetsWorkbook",
    "range_a1",
]
