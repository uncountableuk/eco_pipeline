"""Composable Workflow declarations and the six-phase WorkflowRunner."""

from __future__ import annotations

import inspect
import json
import re
import shutil
import sqlite3
import time
import traceback
from collections.abc import Mapping, Sequence
from contextlib import nullcontext, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from eco_pipeline.config import (
    ConfigField,
    MissingRequiredConfigError,
    StepConfig,
    ensure_config_field_compatible,
)
from eco_pipeline.database import (
    MediaReader,
    MediaWriter,
    RawSlice,
    RawSliceHandle,
    ReadTable,
    SheetTabSink,
    WriteTable,
)
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.lock import PipelineLock
from eco_pipeline.steps import Step, StepMetrics

_STEP_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


class WorkflowError(RuntimeError):
    """Base error for workflow declaration and execution failures."""


class MissingPrerequisiteError(WorkflowError):
    """Raised before Step 1 when external prerequisites are missing."""

    def __init__(self, missing: Sequence[str]) -> None:
        self.missing = list(missing)
        super().__init__("missing workflow prerequisite(s): " + ", ".join(self.missing))


class QuarantineNotEmptyError(WorkflowError):
    """Raised by ``strict_quarantine`` runs when quarantine rows exist."""

    def __init__(self, counts: Mapping[str, int]) -> None:
        self.counts = dict(counts)
        detail = ", ".join(f"{name}={count}" for name, count in sorted(self.counts.items()))
        super().__init__(f"quarantine is not empty: {detail}")


@dataclass(frozen=True, init=False)
class Workflow:
    """Named, statically flattened sequence of Steps."""

    name: str
    steps: tuple[Step, ...]
    description: str

    def __init__(
        self,
        name: str,
        steps: Sequence[Step | Workflow],
        *,
        description: str = "",
    ) -> None:
        if not isinstance(name, str) or not _STEP_NAME_RE.match(name):
            raise ValueError(f"invalid workflow name {name!r}: use ^[a-z0-9][a-z0-9_-]*$")
        flat: list[Step] = []
        for item in steps:
            if isinstance(item, Workflow):
                flat.extend(item.steps)
            elif isinstance(item, Step):
                flat.append(item)
            else:
                raise TypeError(f"workflow {name!r} steps must be Step or Workflow objects")
        names = [step.name for step in flat]
        duplicates = sorted({step_name for step_name in names if names.count(step_name) > 1})
        if duplicates:
            raise ValueError(f"workflow {name!r} has duplicate step names: {duplicates}")
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "steps", tuple(flat))
        object.__setattr__(self, "description", description)
        object.__setattr__(self, "_pipeline", None)

    @property
    def pipeline(self) -> Any:
        """Owning Pipeline after registration (or None when standalone)."""
        return getattr(self, "_pipeline", None)

    def config_schema(self) -> dict[str, tuple[ConfigField, tuple[str, ...]]]:
        """Aggregate unique ConfigFields across flattened steps."""
        fields: dict[str, ConfigField] = {}
        owners: dict[str, list[str]] = {}
        for step in self.steps:
            for key, field_spec in step.config.items():
                existing = fields.get(key)
                if existing is not None:
                    ensure_config_field_compatible(existing, field_spec)
                    owners[key].append(step.name)
                else:
                    fields[key] = field_spec
                    owners[key] = [step.name]
        return {key: (fields[key], tuple(owners[key])) for key in fields}

    def describe(self, dev_mode: bool = False) -> str:
        """Deterministic Markdown + Mermaid topology description."""
        from eco_pipeline.describe import describe_workflow

        pipeline = self.pipeline
        effective_dev = dev_mode if pipeline is None else pipeline.dev_mode
        return describe_workflow(self, pipeline=pipeline, dev_mode=effective_dev)


def _asset_key(asset: Any) -> str:
    value = getattr(asset, "asset_id", None)
    return str(value) if value is not None else f"object:{id(asset)}"


def external_inputs(workflow: Workflow) -> list[tuple[Step, str, Any]]:
    """Compute (union of Inputs(Step_i)) minus prior-step Outputs."""
    produced: set[str] = set()
    external: list[tuple[Step, str, Any]] = []
    for step in workflow.steps:
        for name, asset in step.inputs.items():
            if _asset_key(asset) not in produced:
                external.append((step, name, asset))
        for asset in step.outputs.values():
            produced.add(_asset_key(asset))
    return external


def _normalize_database(value: Any) -> Any:
    if value is None:
        return None
    if hasattr(value, "write_path") and hasattr(value, "publish"):
        return value
    database = getattr(value, "database", None)
    if database is not None and hasattr(database, "write_path"):
        return database
    return None


def _find_archive_tableset(pipeline: Any, archive: Any) -> Any:
    for tableset in getattr(pipeline, "_tablesets", {}).values():
        if getattr(tableset, "_media_archive", None) is archive:
            return tableset
    return None


def _collect_touched_databases(
    pipeline: Any, workflow: Workflow, *, outputs_only: bool = False
) -> list[Any]:
    found: dict[int, Any] = {}
    order: list[int] = []

    def add(candidate: Any) -> None:
        db = _normalize_database(candidate)
        if db is None:
            return
        key = id(db)
        if key not in found:
            found[key] = db
            order.append(key)

    def visit(asset: Any) -> None:
        if hasattr(asset, "_tables"):
            visit_tableset = asset
            add(getattr(visit_tableset, "database", None) or visit_tableset)
            for table in getattr(visit_tableset, "_tables", {}).values():
                add(getattr(table, "database", None))
            return
        if hasattr(asset, "_tableset") and hasattr(asset, "spec"):
            add(getattr(asset, "database", None) or getattr(asset._tableset, "database", None))
            return
        if isinstance(asset, RawSlice):
            add(asset.database)
            for table in asset.tables:
                add(getattr(table, "database", None))
            return
        archive_id = getattr(asset, "archive_id", None)
        if archive_id is not None:
            tableset = _find_archive_tableset(pipeline, asset)
            if tableset is not None:
                add(getattr(tableset, "database", None))
            add(getattr(asset, "_archive_database", None))

    for step in workflow.steps:
        if not outputs_only:
            for asset in step.inputs.values():
                visit(asset)
        for asset in step.outputs.values():
            visit(asset)
    return [found[key] for key in order]


def _validate_keep_manifest(out_dir: Path) -> list[str]:
    manifest_path = out_dir / ".keep_manifest.json"
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError(f"keep manifest {manifest_path} must be a JSON object")
    if payload.get("version") != 1:
        raise ValueError(f"keep manifest {manifest_path} must declare version 1")
    raw_paths = payload.get("paths")
    if not isinstance(raw_paths, list) or any(not isinstance(item, str) for item in raw_paths):
        raise ValueError(f"keep manifest {manifest_path} paths must be a list of strings")
    root = out_dir.resolve()
    validated: list[str] = []
    for rel in raw_paths:
        if not rel or "\\" in rel or rel.startswith("/"):
            raise ValueError(f"keep manifest {manifest_path}: unsafe path {rel!r}")
        parts = rel.split("/")
        if any(part in ("", ".", "..") for part in parts):
            raise ValueError(f"keep manifest {manifest_path}: unsafe path {rel!r}")
        target = (out_dir / rel).resolve()
        try:
            target.relative_to(root)
        except ValueError:
            raise ValueError(
                f"keep manifest {manifest_path}: path {rel!r} escapes output root"
            ) from None
        validated.append(rel)
    return validated


def _write_summary(path: str | Path, summary: Mapping[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Workflow run summary",
        "",
        f"- **Workflow:** `{summary.get('workflow', '')}`",
        f"- **Mode:** `{summary.get('mode', 'prod')}`",
        f"- **Status:** `{summary.get('status', 'unknown')}`",
        f"- **Duration:** `{float(summary.get('duration_s', 0.0)):.3f}s`",
    ]
    if summary.get("error"):
        lines.append(f"- **Error:** {summary['error']}")
    lines.extend(
        [
            "",
            "## Steps",
            "",
            "| # | Step | Status | Metrics |",
            "| --- | --- | --- | --- |",
        ]
    )
    for item in summary.get("steps", []):
        metrics = item.get("metrics") or {}
        metric_text = ", ".join(f"{key}={value}" for key, value in sorted(metrics.items())) or "-"
        lines.append(
            f"| {item.get('index', '')} | {item.get('name', '')} |"
            f" {item.get('status', '')} | {metric_text} |"
        )
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _emit_raw(log: Any, level: str, code: str, message: str, data: dict[str, Any]) -> None:
    if level == "ERROR":
        error_method = getattr(log, "error", None)
        if callable(error_method):
            try:
                error_method(code, message, data, raise_error=False)
            except TypeError:
                if hasattr(log, "calls"):
                    log.calls.append(("ERROR", code, message, data))
                else:
                    with suppress(Exception):
                        error_method(code, message, data)
            return
        record_error = getattr(log, "record_error", None)
        if callable(record_error):
            record_error(code, message, data)
            return
        if hasattr(log, "calls"):
            log.calls.append(("ERROR", code, message, data))
        return
    method = "info" if level == "INFO" else "warn"
    writer = getattr(log, method, None)
    if callable(writer):
        writer(code, message, data)


def _emit_failure(log: Any, code: str, message: str, data: dict[str, Any]) -> None:
    _emit_raw(log, "ERROR", code, message, data)


class _DbSession:
    def __init__(self, database: Any) -> None:
        self.database = database
        self._ctx: Any = None
        self.path: Path | None = None
        self.conn: sqlite3.Connection | None = None
        self.backup: Path | None = None
        self.existed_before = False

    def enter(self) -> None:
        self._ctx = self.database.write_path(defer_publish=True)
        self.path = Path(self._ctx.__enter__())
        self.existed_before = self.path.exists()
        self.backup = Path(str(self.path) + ".wf-bak")
        if self.existed_before:
            self.backup.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(self.path, self.backup)
        else:
            self.backup.unlink(missing_ok=True)
        self.conn = sqlite3.connect(str(self.path))
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA busy_timeout = 5000")

    def commit(self) -> None:
        if self.conn is not None:
            self.conn.commit()

    def rollback(self) -> None:
        if self.conn is not None:
            self.conn.rollback()

    def exit_deferred(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None
        if self._ctx is not None:
            self._ctx.__exit__(None, None, None)
            self._ctx = None

    def restore_backup(self) -> None:
        if self.path is not None:
            for suffix in ("-wal", "-shm", "-journal"):
                Path(str(self.path) + suffix).unlink(missing_ok=True)
            if self.backup is not None and self.backup.exists():
                shutil.copy2(self.backup, self.path)
            elif not self.existed_before:
                self.path.unlink(missing_ok=True)
        if self.backup is not None:
            self.backup.unlink(missing_ok=True)

    def unlink_backup(self) -> None:
        if self.backup is not None:
            self.backup.unlink(missing_ok=True)


class WorkflowRunner:
    """Six-phase workflow executor bound to one Pipeline and Workflow."""

    def __init__(self, pipeline: Any, workflow: Workflow) -> None:
        self.pipeline = pipeline
        self.workflow = workflow
        self.log = pipeline.log
        self._deferred_shards: list[tuple[Any, Any]] = []

    # -- phase helpers ---------------------------------------------------

    def _check_clean(self) -> None:
        if self.pipeline.dev_mode:
            return
        from eco_pipeline.sqlite_release.exceptions import DirtyGitRepoError
        from eco_pipeline.sqlite_release.git_inspector import _GitInspector

        touched = _collect_touched_databases(self.pipeline, self.workflow)
        archives = self.pipeline._archives.values()
        for db in touched:
            if not getattr(db, "publish_to_github", False):
                continue
            repo = getattr(db, "code_repo_path", None)
            if getattr(db, "factory_injected", False) and repo is None:
                continue
            repo = repo or "."
            if not _GitInspector(repo).is_clean():
                raise DirtyGitRepoError(f"refusing to run workflow from dirty tree: {repo}")
        for archive in archives:
            if not getattr(archive, "publish_to_github", False):
                continue
            repo = getattr(archive, "code_repo_path", None)
            if getattr(archive, "factory_injected", False) and repo is None:
                continue
            repo = repo or "."
            if not _GitInspector(repo).is_clean():
                raise DirtyGitRepoError(f"refusing to run workflow from dirty tree: {repo}")

    def _sync_touched_dbs(self) -> None:
        if self.pipeline.dev_mode:
            return
        for db in _collect_touched_databases(self.pipeline, self.workflow):
            if not getattr(db, "publish_to_github", False):
                continue
            handle = getattr(db, "handle", None)
            syncer = getattr(handle, "sync", None)
            if callable(syncer):
                syncer()

    def _asset_missing(self, asset: Any) -> str | None:
        dev_mode = self.pipeline.dev_mode
        if isinstance(asset, LocalFile):
            path = asset.resolve(dev_mode=dev_mode)
            if not path.is_file():
                return f"missing file {asset.asset_id} at {path}"
            return None
        if isinstance(asset, LocalDir):
            path = asset.resolve(dev_mode=dev_mode)
            if not path.is_dir():
                return f"missing directory {asset.asset_id} at {path}"
            return None
        if getattr(asset, "is_system_table", False):
            database = _normalize_database(getattr(asset, "database", None))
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
        if hasattr(asset, "_tableset") and hasattr(asset, "spec"):
            tableset = asset._tableset
            try:
                if not tableset.is_consumable():
                    return f"table {asset.asset_id} is not consumable"
            except Exception as exc:
                return f"table {asset.asset_id} is not consumable: {exc}"
            return None
        if hasattr(asset, "_tables") and hasattr(asset, "is_consumable"):
            try:
                if not asset.is_consumable():
                    return f"tableset {getattr(asset, 'asset_id', asset)} is not consumable"
            except Exception as exc:
                return f"tableset {getattr(asset, 'asset_id', asset)} is not consumable: {exc}"
            return None
        if isinstance(asset, RawSlice):
            return None
        if getattr(asset, "archive_id", None) is not None:
            return None
        return None

    def _check_prerequisites(self) -> None:
        missing: list[str] = []
        for step, name, asset in external_inputs(self.workflow):
            problem = self._asset_missing(asset)
            if problem is not None:
                missing.append(f"{step.name}.{name}: {problem}")
        if missing:
            raise MissingPrerequisiteError(missing)

    def _bind_source_client(self, asset: Any) -> Any:
        client = getattr(asset, "client", asset)
        for method_name, value in (
            ("bind_log", self.log),
            ("bind_clock", getattr(self.pipeline, "_clock", None)),
        ):
            method = getattr(client, method_name, None)
            if callable(method):
                with suppress(Exception):
                    method(value)
        return client

    def _step_path(
        self,
        database: Any,
        sessions: Mapping[int, _DbSession],
        read_resources: list[Any],
    ) -> Path:
        db = _normalize_database(database)
        if db is not None and id(db) in sessions:
            path = sessions[id(db)].path
            if path is not None:
                return path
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

    def _archive_service(self, archive: Any, sessions: Mapping[int, _DbSession]) -> tuple[Any, Any]:
        tableset = _find_archive_tableset(self.pipeline, archive)
        if tableset is None:
            database = getattr(archive, "_archive_database", None)
            if database is not None:
                tablesets = getattr(database, "tablesets", None)
                if isinstance(tablesets, Mapping):
                    for candidate in tablesets.values():
                        if getattr(candidate, "_media_archive", None) is archive:
                            tableset = candidate
                            break
        if tableset is None:
            raise RuntimeError(f"media archive {archive!r} is not linked to a TableSet")
        return tableset, tableset.media

    def _resolve_asset_handle(
        self,
        asset: Any,
        *,
        name: str,
        is_output: bool,
        sessions: Mapping[int, _DbSession],
        read_resources: list[Any],
        write_tables: list[WriteTable],
        config: StepConfig,
    ) -> Any:
        if isinstance(asset, LocalFile):
            path = asset.resolve(dev_mode=self.pipeline.dev_mode)
            if is_output and not asset.read_only:
                path.parent.mkdir(parents=True, exist_ok=True)
            return path
        if isinstance(asset, LocalDir):
            path = asset.resolve(dev_mode=self.pipeline.dev_mode)
            if is_output and not asset.read_only:
                path.mkdir(parents=True, exist_ok=True)
            return path
        if isinstance(asset, RawSlice):
            db = _normalize_database(asset.database)
            write_path = None
            if db is not None and id(db) in sessions:
                session_path = sessions[id(db)].path
                if session_path is not None:
                    write_path = lambda p=session_path: nullcontext(p)  # noqa: E731
            connection = None
            if db is not None and id(db) in sessions:
                connection = sessions[id(db)].conn
            return RawSliceHandle(asset, write_path=write_path, connection=connection)
        archive_id = getattr(asset, "archive_id", None)
        if archive_id is not None:
            _, service = self._archive_service(asset, sessions)
            if is_output:
                db = _normalize_database(getattr(asset, "_archive_database", None))
                if db is None:
                    tableset = _find_archive_tableset(self.pipeline, asset)
                    db = _normalize_database(getattr(tableset, "database", None))
                write_path = None
                connection = None
                if db is not None and id(db) in sessions:
                    session = sessions[id(db)]
                    connection = session.conn
                    session_path = session.path
                    if session_path is not None:
                        write_path = lambda p=session_path: nullcontext(p)  # noqa: E731
                return MediaWriter(
                    service,
                    write_path=write_path,
                    connection=connection,
                    deferred_shard_sessions=self._deferred_shards,
                    archive=asset,
                )
            return MediaReader(service, archive=asset)
        if hasattr(asset, "_tables"):
            db = _normalize_database(getattr(asset, "database", None) or asset)
            path = self._step_path(db or asset, sessions, read_resources)
            mapping: dict[str, Any] = {}
            if is_output:
                db_session = sessions.get(id(db)) if db is not None else None
                for table_name, table in getattr(asset, "_tables", {}).items():
                    writer = WriteTable(
                        table,
                        conn=db_session.conn if db_session is not None else None,
                        db_path=path,
                        clock=getattr(self.pipeline, "_clock", None),
                        log=self.log,
                        code_commit=getattr(table.database, "code_commit", None)
                        if table.database is not None
                        else None,
                    )
                    mapping[table_name] = writer
                    write_tables.append(writer)
            else:
                for table_name, table in getattr(asset, "_tables", {}).items():
                    mapping[table_name] = ReadTable(table, db_path=path)
                for view_name in getattr(asset, "_views", {}):
                    mapping[view_name] = ReadTable(view_name, db_path=path)
            return mapping
        if hasattr(asset, "_tableset") and hasattr(asset, "spec"):
            db = getattr(asset, "database", None) or getattr(asset._tableset, "database", None)
            path = self._step_path(db or asset._tableset, sessions, read_resources)
            if is_output:
                db_session = sessions.get(id(_normalize_database(db))) if db is not None else None
                writer = WriteTable(
                    asset,
                    conn=db_session.conn if db_session is not None else None,
                    db_path=path,
                    clock=getattr(self.pipeline, "_clock", None),
                    log=self.log,
                    code_commit=getattr(db, "code_commit", None) if db is not None else None,
                )
                write_tables.append(writer)
                return writer
            return ReadTable(asset, db_path=path)
        if isinstance(asset, (Step,)):
            raise TypeError("steps cannot be passed as assets")
        # GoogleSheetTab / source clients / generic AssetSpec handles.
        if hasattr(asset, "write_rows") and hasattr(asset, "tab_name"):
            for method_name, value in (
                ("bind_log", self.log),
                ("bind_clock", getattr(self.pipeline, "_clock", None)),
            ):
                method = getattr(asset, method_name, None)
                if callable(method):
                    method(value)
            bind_runtime = getattr(asset, "bind_runtime", None)
            if callable(bind_runtime):
                effective_dev = bool(getattr(asset, "dev_mode", False) or self.pipeline.dev_mode)
                folders = self.pipeline.cloud_folders
                preview_root = (
                    Path(folders[0].local_dir)
                    if folders
                    else self.pipeline._data_root / ("drive-dev" if effective_dev else "drive")
                )
                bind_runtime(dev_mode=effective_dev, preview_root=preview_root)
            return SheetTabSink(asset)
        return self._bind_source_client(asset)

    def _build_kwargs(
        self,
        step: Step,
        asset_handles: Mapping[str, Any],
        config: StepConfig,
        *,
        no_cache: bool,
        ephemeral_outputs: bool,
    ) -> dict[str, Any]:
        pipeline = self.pipeline
        site = pipeline.site_config
        cache = pipeline._step_cache(
            step,
            config,
            no_cache=no_cache,
            ephemeral_outputs=ephemeral_outputs,
        )
        service_handles = {"config": config, "site": site, "cache": cache}
        try:
            signature = inspect.signature(step.fn)
        except (TypeError, ValueError):
            return {**asset_handles, **service_handles}
        params = signature.parameters
        accepts_kwargs = any(
            param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()
        )
        kwargs: dict[str, Any] = {}
        for param_name, param in params.items():
            if param.kind in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            ):
                continue
            if param_name in asset_handles:
                kwargs[param_name] = asset_handles[param_name]
            elif param_name in service_handles:
                kwargs[param_name] = service_handles[param_name]
            elif param.default is inspect.Parameter.empty:
                raise RuntimeError(
                    f"step {step.name!r} requires unresolved parameter {param_name!r}"
                )
        if accepts_kwargs:
            for key, value in asset_handles.items():
                kwargs.setdefault(key, value)
            for key, value in service_handles.items():
                kwargs.setdefault(key, value)
        return kwargs

    def _validate_metrics(self, step: Step, metrics: Any) -> StepMetrics:
        if metrics is None:
            return {}
        if not isinstance(metrics, Mapping):
            raise ValueError(f"step {step.name!r} returned non-mapping metrics")
        clean: dict[str, int | float | str | bool] = {}
        for key, value in metrics.items():
            if not isinstance(key, str):
                raise ValueError(f"step {step.name!r} returned a non-string metric key")
            if not isinstance(value, (int, float, str, bool)):
                raise ValueError(f"step {step.name!r} metric {key!r} must be int/float/str/bool")
            clean[key] = value
        return clean

    def _quarantine_count(self, session: _DbSession) -> int:
        if session.path is None or not session.path.exists():
            return 0
        try:
            conn = sqlite3.connect(f"file:{session.path}?mode=ro", uri=True)
            try:
                row = conn.execute("SELECT COUNT(*) FROM raw_quarantine").fetchone()
                return int(row[0]) if row else 0
            finally:
                conn.close()
        except sqlite3.Error:
            return 0

    def _collect_keep_manifests(self, step: Step) -> list[tuple[Any, str, list[str], Path]]:
        manifests: list[tuple[Any, str, list[str], Path]] = []
        for asset in step.outputs.values():
            if not isinstance(asset, LocalDir) or asset.folder is None or asset.read_only:
                continue
            out_dir = asset.resolve(dev_mode=self.pipeline.dev_mode)
            if not out_dir.is_dir():
                continue
            folder = asset.folder
            root = Path(folder.local_dir).resolve()
            for manifest_path in sorted(out_dir.rglob(".keep_manifest.json")):
                manifest_dir = manifest_path.parent
                keep_paths = _validate_keep_manifest(manifest_dir)
                try:
                    rel = manifest_dir.resolve().relative_to(root).as_posix()
                except ValueError:
                    raise ValueError(
                        f"keep manifest {manifest_path} escapes cloud folder {root}"
                    ) from None
                if rel in ("", "."):
                    continue
                manifests.append((folder, rel, keep_paths, manifest_path))
        return manifests

    def _run_step(
        self,
        index: int,
        step: Step,
        config: StepConfig,
        sessions: Mapping[int, _DbSession],
        *,
        no_cache: bool,
        ephemeral_outputs: bool,
        strict_quarantine: bool,
        summary: dict[str, Any],
    ) -> None:
        step_started = time.monotonic()
        read_resources: list[Any] = []
        write_tables: list[WriteTable] = []
        started_span = False
        try:
            _emit_raw(
                self.log,
                "INFO",
                "span_start",
                "",
                {"span": step.name, "step": step.name},
            )
            started_span = True
            handles: dict[str, Any] = {}
            for name, asset in step.inputs.items():
                handles[name] = self._resolve_asset_handle(
                    asset,
                    name=name,
                    is_output=False,
                    sessions=sessions,
                    read_resources=read_resources,
                    write_tables=write_tables,
                    config=config,
                )
            for name, asset in step.outputs.items():
                handles[name] = self._resolve_asset_handle(
                    asset,
                    name=name,
                    is_output=True,
                    sessions=sessions,
                    read_resources=read_resources,
                    write_tables=write_tables,
                    config=config,
                )
            kwargs = self._build_kwargs(
                step,
                handles,
                config,
                no_cache=no_cache,
                ephemeral_outputs=ephemeral_outputs,
            )
            metrics = self._validate_metrics(step, step.fn(**kwargs))
            recreated_views: set[tuple[int, int]] = set()
            for writer in write_tables:
                writer.finalize(step.name, commit=False)
                table = getattr(writer, "_table", None)
                tableset = getattr(table, "_tableset", None)
                if tableset is not None and hasattr(tableset, "_recreate_views_on_conn"):
                    key = (id(tableset), id(writer.conn))
                    if key not in recreated_views:
                        tableset._recreate_views_on_conn(writer.conn)
                        recreated_views.add(key)
            for session in sessions.values():
                session.commit()
            quarantine_counts = {
                getattr(session.database, "name", "database"): self._quarantine_count(session)
                for session in sessions.values()
            }
            quarantine_counts = {k: v for k, v in quarantine_counts.items() if v > 0}
            if quarantine_counts and strict_quarantine:
                raise QuarantineNotEmptyError(quarantine_counts)
            if quarantine_counts:
                self.log.warn(
                    "QUARANTINE_ROW",
                    f"{sum(quarantine_counts.values())} rows quarantined in workflow run",
                    {"quarantine": quarantine_counts},
                )
            for manifest in self._collect_keep_manifests(step):
                summary.setdefault("_keep_manifests", []).append(manifest)
            _emit_raw(
                self.log,
                "INFO",
                "span_end",
                "",
                {
                    "span": step.name,
                    "step": step.name,
                    "metrics": dict(metrics),
                    "duration_s": time.monotonic() - step_started,
                },
            )
            started_span = False
            summary.setdefault("steps", []).append(
                {
                    "index": index,
                    "name": step.name,
                    "status": "completed",
                    "metrics": dict(metrics),
                    "duration_s": time.monotonic() - step_started,
                }
            )
        except BaseException as exc:
            for session in sessions.values():
                session.rollback()
            if started_span:
                _emit_raw(
                    self.log,
                    "ERROR",
                    "span_error",
                    "",
                    {
                        "span": step.name,
                        "step": step.name,
                        "exc_type": type(exc).__name__,
                        "exc": str(exc),
                        "traceback": traceback.format_exc(),
                    },
                )
            if not getattr(exc, "_eco_run_failed_logged", False):
                _emit_failure(
                    self.log,
                    "RUN_FAILED",
                    f"workflow {self.workflow.name!r} failed at step {step.name!r}: {exc}",
                    {"workflow": self.workflow.name, "step": step.name},
                )
                with suppress(Exception):
                    exc._eco_run_failed_logged = True  # type: ignore[attr-defined]
            summary.setdefault("steps", []).append(
                {
                    "index": index,
                    "name": step.name,
                    "status": "failed",
                    "metrics": {},
                    "duration_s": time.monotonic() - step_started,
                }
            )
            raise
        finally:
            for resource in read_resources:
                with suppress(Exception):
                    resource.__exit__(None, None, None)
            for writer in write_tables:
                with suppress(Exception):
                    writer.close()
            for handle in list(handles.values()):
                closer = getattr(handle, "close", None)
                if callable(closer):
                    with suppress(Exception):
                        closer()

    def _push_failure_logs(self) -> None:
        logs_dir = Path(self.pipeline.log.logs_dir)
        for folder in self.pipeline.cloud_folders:
            local = Path(folder.local_dir).resolve()
            if logs_dir.resolve() == local or local in logs_dir.resolve().parents:
                with suppress(Exception):
                    folder.provider.sync(logs_dir, folder.remote_id, "push")
                return

    def _prune_keep_manifests(self, manifests: Sequence[tuple[Any, ...]]) -> None:
        merged: dict[tuple[int, str], tuple[Any, str, set[str]]] = {}
        manifest_paths: list[Path] = []
        for item in manifests:
            folder, rel_subdir, keep_paths = item[0], item[1], item[2]
            if len(item) > 3 and isinstance(item[3], Path):
                manifest_paths.append(item[3])
            key = (id(folder), rel_subdir)
            if key not in merged:
                merged[key] = (folder, rel_subdir, set(keep_paths))
            else:
                merged[key][2].update(keep_paths)
        for folder, rel_subdir, keep_set in merged.values():
            self.pipeline.prune_remote_dir(folder, rel_subdir, sorted(keep_set))
        for manifest_path in manifest_paths:
            with suppress(FileNotFoundError):
                manifest_path.unlink()

    def _publish_deferred_shards(self) -> None:
        while self._deferred_shards:
            handle, ctx = self._deferred_shards.pop(0)
            ctx.__exit__(None, None, None)
            publisher = getattr(handle, "publish", None)
            if not callable(publisher):
                publisher = getattr(handle, "save", None)
            if callable(publisher):
                publisher()

    def _discard_deferred_shards(self) -> None:
        while self._deferred_shards:
            _handle, ctx = self._deferred_shards.pop(0)
            with suppress(Exception):
                ctx.__exit__(None, None, None)

    def _publish_sessions(
        self,
        sessions: list[_DbSession],
        summary: dict[str, Any],
        manifests: list[tuple[Any, ...]],
    ) -> None:
        for session in sessions:
            session.exit_deferred()
        bad = [
            getattr(session.database, "name", "database")
            for session in sessions
            if hasattr(session.database, "is_consumable") and not session.database.is_consumable()
        ]
        if bad:
            raise WorkflowError(f"refusing to publish: database(s) not consumable: {bad}")
        self._publish_deferred_shards()
        for session in sessions:
            publisher = getattr(session.database, "publish", None)
            if callable(publisher):
                publisher()
        for session in sessions:
            session.unlink_backup()
        for folder in self.pipeline.cloud_folders:
            folder.push(include_deferred=True)
        self._prune_keep_manifests(manifests)

    def run(
        self,
        *,
        overrides: Mapping[str, Any] | None = None,
        no_cache: bool = False,
        ephemeral_outputs: bool = False,
        strict_quarantine: bool = False,
        summary_out: str | Path | None = None,
    ) -> dict[str, Any]:
        started = time.monotonic()
        summary: dict[str, Any] = {
            "workflow": self.workflow.name,
            "mode": "dev" if self.pipeline.dev_mode else "prod",
            "status": "failed",
            "steps": [],
            "duration_s": 0.0,
        }
        lock = PipelineLock(
            self.pipeline._data_root,
            workflow=self.workflow.name,
            pipeline_id=getattr(self.pipeline, "pipeline_id", None),
            clock=getattr(self.pipeline, "_clock", None),
        )
        self._deferred_shards = []
        sessions: list[_DbSession] = []
        acquired = False
        phase5_done = False
        manifests: list[tuple[Any, ...]] = []
        try:
            configs = self.pipeline._resolve_workflow_configs(self.workflow, overrides)
            missing_required = self.pipeline._missing_required(self.workflow, configs)
            lock.acquire()
            acquired = True
            self._check_clean()
            for folder in self.pipeline.cloud_folders:
                folder.pull()
            self._sync_touched_dbs()
            if missing_required:
                raise MissingRequiredConfigError(
                    "missing required config: " + ", ".join(missing_required)
                )
            self._check_prerequisites()
            _emit_raw(
                self.log,
                "INFO",
                "WORKFLOW_STARTED",
                f"workflow {self.workflow.name!r} started",
                {
                    "workflow": self.workflow.name,
                    "mode": summary["mode"],
                    "steps": [step.name for step in self.workflow.steps],
                },
            )
            for database in _collect_touched_databases(
                self.pipeline, self.workflow, outputs_only=True
            ):
                session = _DbSession(database)
                session.enter()
                sessions.append(session)
            session_map = {id(session.database): session for session in sessions}
            for index, step in enumerate(self.workflow.steps, start=1):
                self._run_step(
                    index,
                    step,
                    configs[step.name],
                    session_map,
                    no_cache=no_cache,
                    ephemeral_outputs=ephemeral_outputs,
                    strict_quarantine=strict_quarantine,
                    summary=summary,
                )
            manifests = list(summary.pop("_keep_manifests", []))
            self._publish_sessions(sessions, summary, manifests)
            phase5_done = True
            _emit_raw(
                self.log,
                "INFO",
                "WORKFLOW_COMPLETED",
                f"workflow {self.workflow.name!r} completed",
                {
                    "workflow": self.workflow.name,
                    "mode": summary["mode"],
                    "steps": len(self.workflow.steps),
                },
            )
            summary["status"] = "completed"
            return summary
        except BaseException as exc:
            if not getattr(exc, "_eco_run_failed_logged", False):
                _emit_failure(
                    self.log,
                    "RUN_FAILED",
                    f"workflow {self.workflow.name!r} failed: {exc}",
                    {"workflow": self.workflow.name},
                )
            summary["error"] = str(exc)
            raise
        finally:
            if not phase5_done:
                for session in sessions:
                    with suppress(Exception):
                        session.rollback()
                    with suppress(Exception):
                        session.exit_deferred()
                    with suppress(Exception):
                        session.restore_backup()
            else:
                for session in sessions:
                    with suppress(Exception):
                        session.unlink_backup()
            for item in [*manifests, *summary.get("_keep_manifests", [])]:
                maybe_path = item[3] if len(item) > 3 else None
                if isinstance(maybe_path, Path):
                    with suppress(FileNotFoundError):
                        maybe_path.unlink()
            if not phase5_done:
                self._discard_deferred_shards()
                self._push_failure_logs()
            summary["duration_s"] = time.monotonic() - started
            if summary_out is not None:
                with suppress(Exception):
                    _write_summary(summary_out, summary)
            with suppress(Exception):
                flusher = getattr(self.log, "flush", None)
                if callable(flusher):
                    flusher()
            if acquired:
                lock.release()


__all__ = [
    "MissingPrerequisiteError",
    "QuarantineNotEmptyError",
    "Workflow",
    "WorkflowError",
    "WorkflowRunner",
    "external_inputs",
]
