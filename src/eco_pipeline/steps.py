"""Declarative Step objects and built-in engine step constructors."""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from eco_pipeline.config import ConfigField, ConfigSpec, StepConfig
from eco_pipeline.database import Database, RawSlice, RawSliceHandle
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.interfaces import CSVFile, JSONFile, LiveFetchable, ZippedCSV
from eco_pipeline.tables import TableSet

StepMetrics = Mapping[str, int | float | str | bool]
StepCallable = Callable[..., StepMetrics | None]

RESERVED_SERVICE_KWARGS = frozenset({"config", "site", "cache"})
_STEP_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


def _asset_id(asset: Any) -> str:
    value = getattr(asset, "asset_id", None)
    return str(value) if value is not None else repr(asset)


@dataclass(frozen=True)
class Step:
    """One declarative workflow step (asset-decoupled; no ``.run()`` method)."""

    name: str
    inputs: Mapping[str, Any]
    outputs: Mapping[str, Any]
    fn: StepCallable
    config: ConfigSpec = field(default_factory=dict)
    description: str = ""

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _STEP_NAME_RE.match(self.name):
            raise ValueError(f"invalid step name {self.name!r}: use ^[a-z0-9][a-z0-9_-]*$")
        inputs = dict(self.inputs)
        outputs = dict(self.outputs)
        config = dict(self.config)
        object.__setattr__(self, "inputs", MappingProxyType(inputs))
        object.__setattr__(self, "outputs", MappingProxyType(outputs))
        object.__setattr__(self, "config", MappingProxyType(config))

        input_names = set(inputs)
        output_names = set(outputs)
        if input_names & output_names:
            raise ValueError(
                f"step {self.name!r} input and output keys overlap:"
                f" {sorted(input_names & output_names)}"
            )
        for label, keys in (("inputs", input_names), ("outputs", output_names)):
            reserved = keys & RESERVED_SERVICE_KWARGS
            if reserved:
                raise ValueError(
                    f"step {self.name!r} {label} use reserved service kwarg(s): {sorted(reserved)}"
                )
        for key, field_spec in config.items():
            if not isinstance(field_spec, ConfigField):
                raise ValueError(
                    f"step {self.name!r} config {key!r} must be a ConfigField instance"
                )
            if key != field_spec.name:
                raise ValueError(
                    f"step {self.name!r} config key {key!r} does not match field name"
                    f" {field_spec.name!r}"
                )
        if not callable(self.fn):
            raise ValueError(f"step {self.name!r} fn must be callable")
        try:
            signature = inspect.signature(self.fn)
        except (TypeError, ValueError):
            signature = None
        if signature is not None:
            params = signature.parameters
            accepts_kwargs = any(
                param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()
            )
            if not accepts_kwargs:
                declared = {
                    pname
                    for pname, param in params.items()
                    if pname not in RESERVED_SERVICE_KWARGS
                    and param.kind
                    not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
                }
                expected = input_names | output_names
                if declared != expected:
                    raise ValueError(
                        f"step {self.name!r} fn parameters {sorted(declared)} do not match"
                        f" assets {sorted(expected)}"
                    )
                if config and "config" not in params:
                    raise ValueError(
                        f"step {self.name!r} declares config fields but fn does not accept 'config'"
                    )
            elif config and "config" not in params:
                # **kwargs still accepts config at call time; nothing to enforce.
                pass

    def describe_markdown(self) -> str:
        """Cold-reader Markdown summary of assets and config schema."""
        from eco_pipeline.describe import describe_step

        return describe_step(self)


def _callable_accepts(method: Callable[..., Any], name: str) -> bool:
    try:
        params = inspect.signature(method).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(
        param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()
    )


def _invoke_legacy_live_api(api: Any, target: Path, refresh: bool) -> Any:
    """Legacy adapter probing kept behind the compatibility shim."""
    for method_name in (
        "get_live_sheets_ref_data",
        "get_live_epicollect",
        "get_live",
    ):
        method = getattr(api, method_name, None)
        if callable(method):
            if _callable_accepts(method, "refresh"):
                return method(target, refresh=refresh)
            return method(target)
    if hasattr(api, "fetch"):
        return api.fetch(target)
    if hasattr(api, "get_zip"):
        return api.get_zip(target)
    pull_spec = getattr(api, "pull_spec", None) or getattr(api, "spec", None)
    pull_adapter = getattr(api, "pull_adapter", None)
    if callable(pull_adapter) and pull_spec is not None:
        return pull_adapter(pull_spec).get_zip(target)
    if callable(api):
        if _callable_accepts(api, "refresh"):
            return api(target, refresh=refresh)
        return api(target)
    raise RuntimeError(f"source client {api!r} has no supported live fetch method")


class _LegacyLiveFetchAdapter:
    """Compatibility adapter preserving legacy method-name probing."""

    def __init__(self, api: Any) -> None:
        self._api = api

    def validate(self, dest: Path, *, refresh: bool) -> None:
        return None

    def fetch(self, dest: Path, *, refresh: bool) -> Path:
        _invoke_legacy_live_api(self._api, dest, refresh)
        return dest


class _ProtocolLiveFetchAdapter:
    """Adapter for the public :class:`LiveFetchable` protocol."""

    def __init__(self, api: Any, fetch_live: Any) -> None:
        self._api = api
        self._fetch_live = fetch_live

    def _check(self, dest: Path, *, refresh: bool) -> Any:
        if not callable(self._fetch_live):
            raise RuntimeError(
                f"source client {self._api!r} has a non-callable fetch_live attribute"
            )
        try:
            signature = inspect.signature(self._fetch_live)
        except (TypeError, ValueError):
            return self._fetch_live
        try:
            signature.bind(dest, refresh=refresh)
        except TypeError as exc:
            raise RuntimeError(
                f"LiveFetchable.fetch_live on {self._api!r} must accept"
                f" (dest: Path, *, refresh: bool = False): {exc}"
            ) from None
        return self._fetch_live

    def validate(self, dest: Path, *, refresh: bool) -> None:
        self._check(dest, refresh=refresh)

    def fetch(self, dest: Path, *, refresh: bool) -> Path:
        method = self._check(dest, refresh=refresh)
        result = method(dest, refresh=refresh)
        if not isinstance(result, Path):
            raise RuntimeError(
                f"LiveFetchable.fetch_live on {self._api!r} must return a Path,"
                f" got {type(result).__name__}"
            )
        try:
            same_path = result.resolve() == dest.resolve()
        except OSError:
            same_path = False
        if not same_path:
            raise RuntimeError(
                f"LiveFetchable.fetch_live on {self._api!r} returned {result},"
                f" expected destination {dest}"
            )
        return result


def _live_fetch_adapter(api: Any) -> Any:
    if isinstance(api, LiveFetchable):
        return _ProtocolLiveFetchAdapter(api, api.fetch_live)
    return _LegacyLiveFetchAdapter(api)


def _file_fetched_today(path: Path, today: str) -> bool:
    """Same-day freshness for single-file targets (envelope date or mtime)."""
    if not path.is_file():
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        payload = None
    if isinstance(payload, Mapping):
        fetched_at = payload.get("fetched_at")
        if isinstance(fetched_at, str) and fetched_at:
            return fetched_at[:10] == today
    try:
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC).date().isoformat()
    except OSError:
        return False
    return mtime == today


def _emit_cache_log(cache: Any, code: str, message: str, data: dict[str, Any]) -> None:
    log = getattr(cache, "_log", None)
    if log is not None:
        log.info(code, message, data)


def fetch_live_source(
    name: str,
    *,
    api: Any,
    target: Any,
    default_refresh: bool = False,
) -> Step:
    """Return a Step fetching a live source into a LocalFile/LocalDir target."""
    config = {
        "refresh": ConfigField(
            "refresh",
            "bool",
            default=default_refresh,
            description="Force a fresh live pull even if today's file exists",
        )
    }
    directory_target = isinstance(target, LocalDir) or getattr(target, "kind", None) == "local_dir"

    adapter = _live_fetch_adapter(api)

    def _run(api: Any, target: Path, config: StepConfig, cache: Any) -> StepMetrics:
        refresh = bool(config["refresh"])
        today = cache.today()
        if directory_target:
            dest = target / f"{today}.zip"
            adapter.validate(dest, refresh=refresh)
            if dest.exists() and not refresh:
                _emit_cache_log(
                    cache,
                    "FETCH_REUSED_TODAY",
                    f"reusing {dest.name}",
                    {"path": str(dest)},
                )
                return {"skipped": 1, "path": str(dest)}
            target.mkdir(parents=True, exist_ok=True)
        else:
            dest = target
            adapter.validate(dest, refresh=refresh)
            if target.is_file() and not refresh and _file_fetched_today(target, today):
                _emit_cache_log(
                    cache,
                    "FETCH_REUSED_TODAY",
                    f"reusing {dest.name}",
                    {"path": str(dest)},
                )
                return {"skipped": 1, "path": str(dest)}
            target.parent.mkdir(parents=True, exist_ok=True)
        returned = adapter.fetch(dest, refresh=refresh)
        return {"fetched": 1, "path": str(returned)}

    return Step(
        name=name,
        inputs={"api": api},
        outputs={"target": target},
        fn=_run,
        config=config,
        description="Fetch live source data into the target asset",
    )


def _normalize_table_selection(tables: Any) -> tuple[list[Any], Any]:
    """Resolve a tables argument into (Table list, Database-or-None)."""
    if isinstance(tables, Mapping):
        items = list(tables.values())
    elif isinstance(tables, (str, bytes)):
        raise ValueError("tables must be a Table/TableSet/Database or sequence of tables")
    elif isinstance(tables, Database) or (
        hasattr(tables, "tablesets") and hasattr(tables, "all_tables")
    ):
        return list(tables.all_tables()), tables
    elif isinstance(tables, TableSet) or (
        hasattr(tables, "tables") and hasattr(tables, "database")
    ):
        table_list = list(tables.tables.values())
        return table_list, getattr(tables, "database", None)
    elif isinstance(tables, Sequence):
        items = list(tables)
    else:
        items = [tables]
    table_list = []
    database = None
    for item in items:
        if isinstance(item, str):
            raise ValueError(f"unknown table reference {item!r}: pass Table objects")
        table_list.append(item)
        if database is None:
            database = getattr(item, "database", None)
    return table_list, database


def _folder_asset(folder: Any, rel_path: str, *, directory: bool) -> LocalFile | LocalDir:
    """Construct a derived asset through the folder so dev_mode propagates."""
    method = getattr(folder, "subdir" if directory else "file", None)
    if callable(method):
        asset = method(rel_path)
        if isinstance(asset, (LocalFile, LocalDir)):
            return asset
    if directory:
        return LocalDir(rel_path, folder=folder)
    return LocalFile(rel_path, folder=folder)


def _source_local_asset(source: Any) -> LocalFile | LocalDir | None:
    """Best-effort public LocalFile/LocalDir asset referenced by a FileSource."""
    direct = getattr(source, "local_asset", None)
    if isinstance(direct, (LocalFile, LocalDir)):
        return direct
    file_asset = getattr(source, "file_asset", None)
    if isinstance(file_asset, (LocalFile, LocalDir)):
        return file_asset
    folder = getattr(source, "folder", None)
    if folder is None:
        return None
    try:
        if isinstance(source, ZippedCSV):
            if source.zip_dir is not None:
                return _folder_asset(folder, str(source.zip_dir), directory=True)
            if source.zip_file:
                return _folder_asset(folder, str(source.zip_file), directory=False)
            return None
        if isinstance(source, (CSVFile, JSONFile)):
            return _folder_asset(folder, str(source.path), directory=False)
    except ValueError:
        return None
    return None


def _stage_raw_inputs(
    table_list: Sequence[Any],
    *,
    frozen_only: bool | None = None,
) -> dict[str, Any]:
    inputs: dict[str, Any] = {}
    seen: set[str] = set()
    for table in table_list:
        ordered_sources = getattr(table, "ordered_sources", None)
        if not callable(ordered_sources):
            continue
        for bound in ordered_sources():
            if frozen_only is not None and bool(getattr(bound, "frozen", False)) != frozen_only:
                continue
            asset = _source_local_asset(getattr(bound, "source", None))
            if asset is None:
                continue
            key = asset.asset_id
            if key in seen:
                continue
            seen.add(key)
            inputs[f"source_{len(inputs)}"] = asset
    return inputs


def stage_raw(
    name: str,
    *,
    tables: Any,
    frozen_only: bool | None = None,
) -> Step:
    """Network-free raw staging from archive/JSON files already on disk."""
    table_list, database = _normalize_table_selection(tables)
    slice_asset = RawSlice(f"{name}-raw", tables=table_list, database=database)
    inputs = _stage_raw_inputs(table_list, frozen_only=frozen_only)

    def _run(raw: RawSliceHandle, **_: Any) -> StepMetrics:
        metrics = raw.stage_raw(frozen_only=frozen_only)
        return {
            key: value
            for key, value in metrics.items()
            if isinstance(value, (int, float, str, bool))
        }

    return Step(
        name=name,
        inputs=inputs,
        outputs={"raw": slice_asset},
        fn=_run,
        description="Stage raw rows from already-staged files (network-free)",
    )


def _select_database_tables(database: Any, tables: Sequence[Any] | None) -> tuple[list[Any], Any]:
    if isinstance(database, Database) or (
        hasattr(database, "tablesets") and hasattr(database, "all_tables")
    ):
        all_tables = list(database.all_tables())
        db = database
    elif isinstance(database, TableSet) or (
        hasattr(database, "tables") and hasattr(database, "database")
    ):
        all_tables = list(database.tables.values())
        db = getattr(database, "database", None)
    else:
        raise ValueError("database must be a Database or TableSet")
    if tables is None:
        return all_tables, db
    by_name = {table.name: table for table in all_tables}
    selected: list[Any] = []
    for item in tables:
        if isinstance(item, str):
            if item not in by_name:
                raise ValueError(f"unknown table {item!r}")
            selected.append(by_name[item])
        else:
            selected.append(item)
    return selected, db


def load_standard_tables(
    name: str,
    *,
    database: Any,
    tables: Sequence[Any] | None = None,
    staged: RawSlice | Sequence[RawSlice] = (),
) -> Step:
    """Project staged raw rows into standard tables via the orchestrator."""
    selected_tables, db = _select_database_tables(database, tables)
    slice_asset = RawSlice(f"{name}-standard", tables=selected_tables, database=db)
    if isinstance(staged, RawSlice):
        staged_assets: tuple[RawSlice, ...] = (staged,)
    elif isinstance(staged, Sequence) and not isinstance(staged, (str, bytes)):
        staged_assets = tuple(staged)
    else:
        raise ValueError("staged must be a RawSlice or sequence of RawSlice assets")
    if any(not isinstance(item, RawSlice) for item in staged_assets):
        raise ValueError("staged must be a RawSlice or sequence of RawSlice assets")
    inputs: dict[str, Any] = {}
    for index, asset in enumerate(staged_assets):
        key = "staged" if len(staged_assets) == 1 else f"staged_{index}"
        inputs[key] = asset

    outputs: dict[str, Any] = {"raw": slice_asset}
    if db is not None and hasattr(db, "media_index_table"):
        outputs["media_index"] = db.media_index_table
    seen_tablesets: set[str] = set()
    for table in selected_tables:
        tableset = getattr(table, "tableset", None)
        if tableset is None:
            continue
        tableset_id = getattr(tableset, "asset_id", None)
        if isinstance(tableset_id, str) and tableset_id not in seen_tablesets:
            seen_tablesets.add(tableset_id)
            key = "tableset" if len(seen_tablesets) == 1 else f"tableset_{len(seen_tablesets)}"
            outputs[key] = tableset
        table_key = f"table_{getattr(table, 'name', len(outputs))}"
        if table_key in outputs:
            table_key = f"{table_key}_{len(outputs)}"
        outputs[table_key] = table

    def _run(raw: RawSliceHandle, **_: Any) -> StepMetrics:
        metrics = raw.load_standard_tables()
        return {
            key: value
            for key, value in metrics.items()
            if isinstance(value, (int, float, str, bool))
        }

    return Step(
        name=name,
        inputs=inputs,
        outputs=outputs,
        fn=_run,
        description="Project staged raw rows into standard tables",
    )


def archive_media(
    name: str,
    *,
    database: Any,
    media_archive: Any,
    default_max_age_days: int | None = None,
    export_new_dir: Any = None,
) -> Step:
    """Backfill/retry media with a runtime-resolved max-age config option."""
    with suppress(Exception):
        media_archive._archive_database = database
    config = {
        "max_media_age_days": ConfigField(
            "max_media_age_days",
            "int",
            default=default_max_age_days,
            description="Skip media captures older than this many days",
        )
    }
    outputs: dict[str, Any] = {"media": media_archive}
    if export_new_dir is not None:
        outputs["export"] = export_new_dir
    inputs: dict[str, Any] = {}
    if hasattr(database, "media_index_table"):
        inputs["media_index"] = database.media_index_table

    def _run(media: Any, config: StepConfig, **kwargs: Any) -> StepMetrics:
        max_age = config["max_media_age_days"]
        export = kwargs.get("export")
        report = media.backfill(max_age_days=max_age, export_new_dir=export)
        return {"inserted": int(report.inserted), "updated": int(report.updated)}

    return Step(
        name=name,
        inputs=inputs,
        outputs=outputs,
        fn=_run,
        config=config,
        description="Archive pending media blobs and update the media index",
    )


__all__ = [
    "RESERVED_SERVICE_KWARGS",
    "Step",
    "StepCallable",
    "StepMetrics",
    "archive_media",
    "fetch_live_source",
    "load_standard_tables",
    "stage_raw",
]
