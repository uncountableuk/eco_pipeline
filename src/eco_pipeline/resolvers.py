"""Built-in public asset resolvers (handle resolution, prerequisites, databases)."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from contextlib import nullcontext, suppress
from pathlib import Path
from typing import Any

from eco_pipeline.database import (
    MediaReader,
    MediaWriter,
    RawSlice,
    RawSliceHandle,
    ReadTable,
    SheetTabSink,
    SystemTable,
    WriteTable,
)
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.interfaces import AssetResolutionContext, AssetResolver
from eco_pipeline.tables import Table, TableSet


def normalize_database(value: Any) -> Any:
    """Return the physical Database handle if ``value`` exposes one."""
    if value is None:
        return None
    if hasattr(value, "write_path") and hasattr(value, "publish"):
        return value
    database = getattr(value, "database", None)
    if database is not None and hasattr(database, "write_path"):
        return database
    return None


def find_archive_tableset(pipeline: Any, archive: Any) -> Any:
    """Find the registered TableSet linked to a media archive through public APIs."""
    tablesets = getattr(pipeline, "tablesets", None)
    if not isinstance(tablesets, dict):
        tablesets = {}
    for tableset in tablesets.values():
        if getattr(tableset, "media_archive", None) is archive:
            return tableset
    database = getattr(archive, "archive_database", None) or getattr(
        archive, "_archive_database", None
    )
    if database is not None:
        candidate_sets = getattr(database, "tablesets", None)
        if isinstance(candidate_sets, dict):
            for candidate in candidate_sets.values():
                if getattr(candidate, "media_archive", None) is archive:
                    return candidate
    return None


def find_archive_service(pipeline: Any, archive: Any) -> tuple[Any, Any]:
    """Return ``(tableset, media_service)`` for an archive or fail loudly."""
    tableset = find_archive_tableset(pipeline, archive)
    if tableset is None:
        raise RuntimeError(f"media archive {archive!r} is not linked to a TableSet")
    return tableset, tableset.media


def _resolve_path_helper(
    database: Any,
    sessions: dict[int, Any] | Any,
    read_resources: list[Any],
) -> Path:
    db = normalize_database(database)
    if db is not None and id(db) in sessions:
        path = sessions[id(db)].path
        if path is not None:
            return Path(path)
    if db is not None:
        ctx = db.read_path()
        path = Path(ctx.__enter__())
        read_resources.append(ctx)
        return path
    path = getattr(database, "active_db_path", None)
    if callable(path):
        resolved = path()
        if resolved is not None:
            return Path(resolved)
    raise RuntimeError("cannot resolve database read path for step asset")


def resolve_database_path(
    database: Any,
    sessions: dict[int, Any] | Any,
    read_resources: list[Any],
) -> Path:
    """Public helper shared by built-in resolvers and the runner compatibility shim."""
    return _resolve_path_helper(database, sessions, read_resources)


def _step_path(context: AssetResolutionContext, database: Any) -> Path:
    return resolve_database_path(database, context.sessions, context.read_resources)


class LocalFileResolver:
    def __init__(self, pipeline: Any) -> None:
        self._pipeline = pipeline

    def handles(self, asset: Any) -> bool:
        return isinstance(asset, LocalFile)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        path = asset.resolve(dev_mode=context.dev_mode)
        if context.is_output and not asset.read_only:
            path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def missing_reason(self, asset: Any) -> str | None:
        path = asset.resolve(dev_mode=self._pipeline.dev_mode)
        if not path.is_file():
            return f"missing file {asset.asset_id} at {path}"
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        return ()


class LocalDirResolver:
    def __init__(self, pipeline: Any) -> None:
        self._pipeline = pipeline

    def handles(self, asset: Any) -> bool:
        return isinstance(asset, LocalDir)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        path = asset.resolve(dev_mode=context.dev_mode)
        if context.is_output and not asset.read_only:
            path.mkdir(parents=True, exist_ok=True)
        return path

    def missing_reason(self, asset: Any) -> str | None:
        path = asset.resolve(dev_mode=self._pipeline.dev_mode)
        if not path.is_dir():
            return f"missing directory {asset.asset_id} at {path}"
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        return ()


class SystemTableResolver:
    def handles(self, asset: Any) -> bool:
        return isinstance(asset, SystemTable)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        db = normalize_database(asset.database)
        path = _step_path(context, db or asset.database)
        if context.is_output:
            writer = WriteTable(
                asset,
                conn=(
                    context.sessions[id(db)].conn
                    if db is not None and id(db) in context.sessions
                    else None
                ),
                db_path=path,
                clock=context.clock,
                log=context.log,
                code_commit=getattr(db, "code_commit", None) if db is not None else None,
            )
            context.write_tables.append(writer)
            return writer
        return ReadTable(asset, db_path=path)

    def missing_reason(self, asset: Any) -> str | None:
        database = normalize_database(asset.database)
        if database is None:
            return f"system table {asset.asset_id} has no database"
        try:
            with database.read_path() as db_path:
                path = Path(db_path)
                if not path.exists():
                    return f"system table {asset.asset_id}: database file not found"
                conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                try:
                    exists = conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                        (asset.name,),
                    ).fetchone()
                finally:
                    conn.close()
                if exists is None:
                    return f"system table {asset.asset_id} is not initialized"
        except Exception as exc:
            return f"system table {asset.asset_id} is not consumable: {exc}"
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        database = normalize_database(asset.database)
        return (database,) if database is not None else ()


class RawSliceResolver:
    def handles(self, asset: Any) -> bool:
        return isinstance(asset, RawSlice)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        db = normalize_database(asset.database)
        write_path: Any = None
        connection: sqlite3.Connection | None = None
        if db is not None and id(db) in context.sessions:
            session = context.sessions[id(db)]
            session_path = session.path
            if session_path is not None:
                write_path = lambda p=session_path: nullcontext(p)  # noqa: E731
            connection = session.conn
        return RawSliceHandle(asset, write_path=write_path, connection=connection)

    def missing_reason(self, asset: Any) -> str | None:
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        found: list[Any] = []
        db = normalize_database(asset.database)
        if db is not None:
            found.append(db)
        for table in asset.tables:
            table_db = normalize_database(getattr(table, "database", None))
            if table_db is not None:
                found.append(table_db)
        return tuple(found)


class MediaArchiveResolver:
    def __init__(self, pipeline: Any) -> None:
        self._pipeline = pipeline

    def handles(self, asset: Any) -> bool:
        return (
            getattr(asset, "archive_id", None) is not None
            and getattr(asset, "kind", None) == "media"
        )

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        _, service = find_archive_service(context.pipeline, asset)
        if context.is_output:
            database = normalize_database(
                getattr(asset, "archive_database", None)
                or getattr(asset, "_archive_database", None)
            )
            if database is None:
                tableset = find_archive_tableset(context.pipeline, asset)
                database = normalize_database(getattr(tableset, "database", None))
            write_path: Any = None
            connection: sqlite3.Connection | None = None
            if database is not None and id(database) in context.sessions:
                session = context.sessions[id(database)]
                connection = session.conn
                session_path = session.path
                if session_path is not None:
                    write_path = lambda p=session_path: nullcontext(p)  # noqa: E731
            return MediaWriter(
                service,
                write_path=write_path,
                connection=connection,
                deferred_shard_sessions=context.deferred_shards,
                archive=asset,
            )
        return MediaReader(service, archive=asset)

    def missing_reason(self, asset: Any) -> str | None:
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        found: list[Any] = []
        tableset = find_archive_tableset(self._pipeline, asset)
        if tableset is not None:
            database = normalize_database(getattr(tableset, "database", None))
            if database is not None:
                found.append(database)
        archive_db = normalize_database(
            getattr(asset, "archive_database", None) or getattr(asset, "_archive_database", None)
        )
        if archive_db is not None:
            found.append(archive_db)
        return tuple(found)


class TableSetResolver:
    def handles(self, asset: Any) -> bool:
        return isinstance(asset, TableSet)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        db = normalize_database(getattr(asset, "database", None) or asset)
        path = _step_path(context, db or asset)
        mapping: dict[str, Any] = {}
        if context.is_output:
            db_session = context.sessions.get(id(db)) if db is not None else None
            for table_name, table in asset.tables.items():
                writer = WriteTable(
                    table,
                    conn=db_session.conn if db_session is not None else None,
                    db_path=path,
                    clock=context.clock,
                    log=context.log,
                    code_commit=(
                        getattr(table.database, "code_commit", None)
                        if table.database is not None
                        else None
                    ),
                )
                mapping[table_name] = writer
                context.write_tables.append(writer)
        else:
            for table_name, table in asset.tables.items():
                mapping[table_name] = ReadTable(table, db_path=path)
            for view_name in asset.views:
                mapping[view_name] = ReadTable(view_name, db_path=path)
        return mapping

    def missing_reason(self, asset: Any) -> str | None:
        try:
            if not asset.is_consumable():
                return f"tableset {getattr(asset, 'asset_id', asset)} is not consumable"
        except Exception as exc:
            return f"tableset {getattr(asset, 'asset_id', asset)} is not consumable: {exc}"
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        found: list[Any] = []
        db = normalize_database(getattr(asset, "database", None))
        if db is not None:
            found.append(db)
        for table in asset.tables.values():
            table_db = normalize_database(getattr(table, "database", None))
            if table_db is not None:
                found.append(table_db)
        return tuple(found)


class TableResolver:
    def handles(self, asset: Any) -> bool:
        return isinstance(asset, Table)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        db = normalize_database(getattr(asset, "database", None))
        path = _step_path(context, db or asset.tableset)
        if context.is_output:
            writer = WriteTable(
                asset,
                conn=(
                    context.sessions[id(db)].conn
                    if db is not None and id(db) in context.sessions
                    else None
                ),
                db_path=path,
                clock=context.clock,
                log=context.log,
                code_commit=getattr(db, "code_commit", None) if db is not None else None,
            )
            context.write_tables.append(writer)
            return writer
        return ReadTable(asset, db_path=path)

    def missing_reason(self, asset: Any) -> str | None:
        tableset = asset.tableset
        try:
            if not tableset.is_consumable():
                return f"table {asset.asset_id} is not consumable"
        except Exception as exc:
            return f"table {asset.asset_id} is not consumable: {exc}"
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        db = normalize_database(getattr(asset, "database", None))
        if db is not None:
            return (db,)
        tableset_db = normalize_database(getattr(asset.tableset, "database", None))
        return (tableset_db,) if tableset_db is not None else ()


class SheetTabResolver:
    def handles(self, asset: Any) -> bool:
        return callable(getattr(asset, "write_rows", None)) and hasattr(asset, "tab_name")

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        for method_name, value in (
            ("bind_log", context.log),
            ("bind_clock", context.clock),
        ):
            method = getattr(asset, method_name, None)
            if callable(method):
                method(value)
        bind_runtime = getattr(asset, "bind_runtime", None)
        if callable(bind_runtime) and context.is_output:
            effective_dev = bool(getattr(asset, "dev_mode", False) or context.dev_mode)
            folders = getattr(context.pipeline, "cloud_folders", [])
            preview_root = (
                Path(folders[0].local_dir)
                if folders
                else Path(getattr(context.pipeline, "data_root", "."))
                / ("drive-dev" if effective_dev else "drive")
            )
            bind_runtime(dev_mode=effective_dev, preview_root=preview_root)
        return SheetTabSink(asset)

    def missing_reason(self, asset: Any) -> str | None:
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        return ()


class SourceClientResolver:
    """Fallback for transparent source clients (binds log/clock and returns client)."""

    def handles(self, asset: Any) -> bool:
        return True

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        client = getattr(asset, "client", asset)
        for method_name, value in (
            ("bind_log", context.log),
            ("bind_clock", context.clock),
        ):
            method = getattr(client, method_name, None)
            if callable(method):
                with suppress(Exception):
                    method(value)
        return client

    def missing_reason(self, asset: Any) -> str | None:
        return None

    def touched_databases(self, asset: Any) -> Sequence[Any]:
        return ()


def default_asset_resolvers(pipeline: Any) -> list[AssetResolver]:
    """Built-in resolver chain, most-specific first with source-client fallback."""
    return [
        LocalFileResolver(pipeline),
        LocalDirResolver(pipeline),
        SystemTableResolver(),
        RawSliceResolver(),
        MediaArchiveResolver(pipeline),
        TableSetResolver(),
        TableResolver(),
        SheetTabResolver(),
        SourceClientResolver(),
    ]


__all__ = [
    "default_asset_resolvers",
    "find_archive_service",
    "find_archive_tableset",
    "normalize_database",
    "resolve_database_path",
]
