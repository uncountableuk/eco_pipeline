"""Read-only dashboard context passed to custom tab renderers/handlers."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

from eco_pipeline.config import SiteConfig
from eco_pipeline.dashboard.blocks import DownloadItem
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.gsheets import GoogleSheetTab

_DOWNLOAD_LIST_CAP = 200


def _module_sqlite_uri(path: Path, *, mode: str = "ro") -> str:
    return f"file:{quote(str(path), safe='/:')}?mode={mode}"


def _collect_pipeline_assets(pipeline: Any, *, outputs_only: bool) -> dict[str, Any]:
    found: dict[str, Any] = {}

    def add(asset: Any) -> None:
        asset_id = getattr(asset, "asset_id", None)
        if asset_id is None:
            return
        found.setdefault(str(asset_id), asset)

    for workflow in pipeline.workflows.values():
        for step in workflow.steps:
            if not outputs_only:
                for asset in step.inputs.values():
                    add(asset)
            for asset in step.outputs.values():
                add(asset)
    for step in pipeline.steps.values():
        if not outputs_only:
            for asset in step.inputs.values():
                add(asset)
        for asset in step.outputs.values():
            add(asset)
    return found


def iter_pipeline_assets(pipeline: Any) -> dict[str, Any]:
    """Collect every asset referenced by registered workflows/steps by ``asset_id``."""
    return _collect_pipeline_assets(pipeline, outputs_only=False)


def iter_pipeline_output_assets(pipeline: Any) -> dict[str, Any]:
    """Collect step output assets only (auto-listed downloads scope)."""
    return _collect_pipeline_assets(pipeline, outputs_only=True)


def sheet_preview_path(pipeline: Any, tab: Any, *, dev_mode: bool) -> Path:
    """Resolve the dev preview CSV path for a GoogleSheetTab output."""
    preview_dir = getattr(tab, "_preview_dir", None)
    if preview_dir is not None:
        return Path(preview_dir) / f"{tab.tab_name}.csv"
    dev_drive_dir = getattr(tab, "dev_drive_dir", None)
    drive_dir = getattr(tab, "drive_dir", None)
    if dev_mode and dev_drive_dir is not None:
        base = Path(dev_drive_dir)
    elif drive_dir is not None:
        base = Path(drive_dir)
        if dev_mode and not base.name.endswith("-dev"):
            base = base.parent / f"{base.name}-dev"
    elif getattr(tab, "_runtime_preview_root", None) is not None:
        base = Path(tab._runtime_preview_root)
    else:
        folders = getattr(pipeline, "cloud_folders", [])
        if folders:
            base = Path(folders[0].local_dir)
        else:
            base = Path(getattr(pipeline, "data_root", ".")) / (
                "drive-dev" if dev_mode else "drive"
            )
    return base / "output" / "_sheets_preview" / f"{tab.tab_name}.csv"


class DashboardContext:
    """Read-only active-mode view passed to tab renderers/providers/handlers."""

    def __init__(
        self,
        pipeline: Any,
        *,
        dev_mode: bool,
        query: Mapping[str, Sequence[str]] | None = None,
        query_string: str = "",
    ) -> None:
        self._pipeline = pipeline
        self._dev_mode = bool(dev_mode)
        self._query = {
            str(key): tuple(str(value) for value in values) for key, values in (query or {}).items()
        }
        self._query_string = query_string

    @property
    def pipeline(self) -> Any:
        return self._pipeline

    @property
    def query(self) -> dict[str, tuple[str, ...]]:
        """Read-only URL query parameters for the active request."""
        return {key: tuple(values) for key, values in self._query.items()}

    @property
    def query_string(self) -> str:
        """Raw URL query string (forwarded to custom-tab image URLs)."""
        return self._query_string

    def query_param(self, name: str, default: str | None = None) -> str | None:
        """Last submitted value for one URL query parameter (or default)."""
        values = self._query.get(name)
        if not values:
            return default
        return values[-1]

    @property
    def dev_mode(self) -> bool:
        return self._dev_mode

    @property
    def site_config(self) -> SiteConfig:
        return cast(SiteConfig, self._pipeline.site_config)

    def database_path(self, db_name: str) -> Path:
        """Active-mode path for a registered Database (prod or ``.dev_sandbox``)."""
        database = self._pipeline.database(db_name)
        handle = database.handle
        active = getattr(handle, "active_db_path", None)
        if callable(active):
            active = active()
        if active is not None and not self._dev_mode:
            return Path(active)
        db_path = getattr(handle, "db_path", None)
        if db_path is None:
            db_path = self._pipeline.data_root / "db" / f"{database.db_id}.sqlite"
        base = Path(db_path)
        if self._dev_mode:
            return base.parent / ".dev_sandbox" / f"{database.db_id}.dev.sqlite"
        return base

    def open_database_ro(self, db_name: str) -> sqlite3.Connection:
        """Read-only (``?mode=ro``) connection to a registered Database."""
        path = self.database_path(db_name)
        conn = sqlite3.connect(_module_sqlite_uri(path, mode="ro"), uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    def list_downloads(self, asset_id: str) -> list[DownloadItem]:
        """Traversal-safe download entries for registered output/local assets."""
        assets = iter_pipeline_assets(self._pipeline)
        asset = assets.get(asset_id)
        if isinstance(asset, GoogleSheetTab):
            if not self._dev_mode:
                return []
            preview = sheet_preview_path(self._pipeline, asset, dev_mode=True)
            if not preview.is_file():
                return []
            return [
                DownloadItem(
                    asset_id=asset_id,
                    rel_path=preview.name,
                    label=f"{asset.tab_name} preview CSV",
                    description="Dev Google Sheet preview",
                )
            ]
        if not isinstance(asset, (LocalFile, LocalDir)):
            return []
        resolved = asset.resolve(dev_mode=self._dev_mode)
        if isinstance(asset, LocalFile):
            if not resolved.is_file():
                return []
            return [
                DownloadItem(
                    asset_id=asset_id,
                    rel_path=resolved.name,
                    label=asset.label,
                    description="File download",
                )
            ]
        if not resolved.is_dir():
            return []
        items: list[DownloadItem] = []
        for path in sorted(_walk_files(resolved)):
            rel = path.relative_to(resolved).as_posix()
            items.append(
                DownloadItem(
                    asset_id=asset_id,
                    rel_path=rel,
                    label=rel,
                    description="Directory file download",
                )
            )
            if len(items) >= _DOWNLOAD_LIST_CAP:
                break
        return items


def _walk_files(root: Path) -> Iterator[Path]:
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        if path.name == ".keep_manifest.json":
            continue
        if path.name.startswith(".") and path.name.endswith(".tmp"):
            continue
        yield path


__all__ = [
    "DashboardContext",
    "iter_pipeline_assets",
    "iter_pipeline_output_assets",
    "sheet_preview_path",
]
