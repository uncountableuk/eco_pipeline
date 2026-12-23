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

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from eco_pipeline.google_auth import _close, _read_body, _read_json, _status_code
from eco_pipeline.interfaces import Clock, FileSource

SHEETS_BASE_URL = "https://sheets.googleapis.com"
DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_ATTEMPTS = 4
DEFAULT_BACKOFF_BASE = 0.5
DEFAULT_BACKOFF_MAX = 8.0


def range_a1(tab: str, a1: str = "A:Z") -> str:
    """Quote a tab name for an A1 range (internal apostrophes doubled)."""
    escaped = tab.replace("'", "''")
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
        ranges = [range_a1(tab, "A:Z") for tab in self.tabs]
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
        file: str | Path,
        tab: str,
        header_row: int = 0,
        *,
        folder: Any = None,
    ) -> None:
        super().__init__(folder)
        if header_row < 0:
            raise ValueError("header_row must be a 0-based non-negative index")
        self.file = Path(file)
        self.tab = tab
        self.header_row = header_row

    def _path(self) -> Path:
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


__all__ = [
    "DEFAULT_BACKOFF_BASE",
    "DEFAULT_BACKOFF_MAX",
    "DEFAULT_MAX_ATTEMPTS",
    "DEFAULT_TIMEOUT",
    "SHEETS_BASE_URL",
    "BundledJSON",
    "GoogleSheetsWorkbook",
    "range_a1",
]
