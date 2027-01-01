"""Read-only dashboard context passed to custom tab renderers/handlers."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

from eco_pipeline.config import SiteConfig
from eco_pipeline.dashboard.blocks import DownloadItem
from eco_pipeline.folders import LocalDir, LocalFile


def _module_sqlite_uri(path: Path, *, mode: str = "ro") -> str:
    return f"file:{quote(str(path), safe='/:')}?mode={mode}"


def iter_pipeline_assets(pipeline: Any) -> dict[str, Any]:
    """Collect every asset referenced by registered workflows/steps by ``asset_id``."""
    found: dict[str, Any] = {}

    def add(asset: Any) -> None:
        asset_id = getattr(asset, "asset_id", None)
        if asset_id is None:
            return
        found.setdefault(str(asset_id), asset)

    for workflow in pipeline.workflows.values():
        for step in workflow.steps:
            for asset in step.inputs.values():
                add(asset)
            for asset in step.outputs.values():
                add(asset)
    for step in pipeline.steps.values():
        for asset in step.inputs.values():
            add(asset)
        for asset in step.outputs.values():
            add(asset)
    return found


class DashboardContext:
    """Read-only active-mode view passed to tab renderers/providers/handlers."""

    def __init__(self, pipeline: Any, *, dev_mode: bool) -> None:
        self._pipeline = pipeline
        self._dev_mode = bool(dev_mode)

    @property
    def pipeline(self) -> Any:
        return self._pipeline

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
        """Traversal-safe download entries for a registered LocalFile/LocalDir asset."""
        assets = iter_pipeline_assets(self._pipeline)
        asset = assets.get(asset_id)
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
        return items


def _walk_files(root: Path) -> Iterator[Path]:
    for path in sorted(root.rglob("*")):
        if path.is_file():
            yield path


__all__ = ["DashboardContext", "iter_pipeline_assets"]
