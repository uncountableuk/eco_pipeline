"""Physical database lifecycle, table handles and raw-slice assets.

``Database`` owns one physical SQLite lifecycle (GitHub Release or local
sandbox) and hosts logical ``TableSet`` namespaces. ``ReadTable`` and
``WriteTable`` are the runtime handles injected into steps; ``RawSlice`` and
its handle bridge the built-in staging / standard-table factories.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable

from eco_pipeline import orchestrator
from eco_pipeline.interfaces import BatchReport, FieldSpec
from eco_pipeline.rawstore import INGEST_BATCH_ROWS, ensure_schema


@runtime_checkable
class AssetSpec(Protocol):
    """Protocol implemented by every asset passed to a Step."""

    @property
    def asset_id(self) -> str: ...

    @property
    def kind(self) -> str: ...

    @property
    def label(self) -> str: ...

    def describe_markdown(self, *, dev_mode: bool = False) -> str: ...


def _adapter_db_path(handle: Any) -> Path | None:
    for attr in ("active_db_path", "db_path", "_path", "path"):
        value = getattr(handle, attr, None)
        if value is not None:
            return Path(value)
    return None


def _asset_db_path(asset: Any) -> Path | None:
    tableset = getattr(asset, "_tableset", None)
    if tableset is None:
        tableset = getattr(asset, "tableset", None)
    handle = getattr(tableset, "_handle", None) if tableset is not None else None
    return _adapter_db_path(handle)


def _write_path_cm(handle: Any, *, defer_publish: bool) -> AbstractContextManager[Path]:
    if defer_publish:
        try:
            return cast(AbstractContextManager[Path], handle.write_path(defer_publish=True))
        except TypeError:
            return cast(AbstractContextManager[Path], handle.write_path())
    return cast(AbstractContextManager[Path], handle.write_path())


class SystemTable:
    """Read-only asset handle for an engine system table inside a Database."""

    kind = "table"
    is_system_table = True

    def __init__(
        self, database: Database, name: str, spec: Sequence[FieldSpec], *, description: str = ""
    ) -> None:
        self.database = database
        self._tableset = None
        self.name = name
        self.spec: list[FieldSpec] = list(spec)
        self.description = description

    @property
    def asset_id(self) -> str:
        return f"db:{self.database.name}/table:{self.name}"

    @property
    def label(self) -> str:
        return f"System table: {self.name}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        lines = [
            f"### {self.label}",
            "",
            f"- **Asset ID:** `{self.asset_id}`",
            f"- **Kind:** `{self.kind}`",
            f"- **Database:** `{self.database.name}`",
        ]
        if self.description:
            lines.extend(["", self.description])
        return "\n".join(lines)


_MEDIA_INDEX_SPEC: tuple[FieldSpec, ...] = (
    FieldSpec("media_id", "int", nullable=False, pk=True),
    FieldSpec("name", "str", nullable=False),
    FieldSpec("status", "str", nullable=False),
    FieldSpec("archive_name", "str"),
    FieldSpec("blob_hash", "str"),
    FieldSpec("last_attempt_at", "str"),
    FieldSpec("captured_at", "str"),
)


class Database:
    """One physical SQLite database lifecycle and its logical TableSets."""

    def __init__(
        self,
        name: str,
        db_id: str,
        handle: Any,
        *,
        clock: Any,
        log: Any,
        code_commit: str | None = None,
        media_archive: Any = None,
        publish_to_github: bool = False,
        github_repo: str | None = None,
        github_token: str | None = None,
        code_repo_path: str | Path | None = None,
        factory_injected: bool = False,
        pipeline: Any = None,
    ) -> None:
        if not name or not isinstance(name, str):
            raise ValueError("Database needs a non-empty name")
        self._name = name
        self._db_id = db_id
        self._handle = handle
        self._clock = clock
        self._log = log
        self._code_commit = code_commit
        self._media_archive = media_archive
        self.publish_to_github = bool(publish_to_github)
        self.github_repo = github_repo
        self.github_token = github_token
        self.code_repo_path = code_repo_path
        self.factory_injected = bool(factory_injected)
        self._pipeline = pipeline
        self._tablesets: dict[str, Any] = {}

    @property
    def name(self) -> str:
        """Registration name used in asset IDs and descriptions."""
        return self._name

    @property
    def db_id(self) -> str:
        """Adapter-safe database id (filename/release stem)."""
        return self._db_id

    @property
    def handle(self) -> Any:
        """Underlying release/local adapter handle."""
        return self._handle

    @property
    def log(self) -> Any:
        return self._log

    @property
    def clock(self) -> Any:
        return self._clock

    @property
    def code_commit(self) -> str | None:
        return self._code_commit

    @property
    def media_archive(self) -> Any:
        return self._media_archive

    @property
    def tablesets(self) -> dict[str, Any]:
        """Registered logical TableSets, keyed by name (snapshot)."""
        return dict(self._tablesets)

    def active_db_path(self) -> Path | None:
        """Resolved local database path when the adapter exposes one."""
        return _adapter_db_path(self._handle)

    @property
    def media_index_table(self) -> SystemTable:
        """Read-only system-table asset for ``media_index``."""
        return SystemTable(
            self,
            "media_index",
            _MEDIA_INDEX_SPEC,
            description="Media blob index shared by tables in this database.",
        )

    def register_tableset(self, name: str, *, media_archive: Any = None) -> Any:
        """Create and register a logical TableSet inside this Database."""
        if not name or not isinstance(name, str):
            raise ValueError("TableSet needs a non-empty name")
        if name in self._tablesets:
            raise ValueError(f"tableset {name!r} already registered in database {self._name!r}")
        if self._pipeline is not None:
            self._pipeline._check_tableset_name_free(name)
        from eco_pipeline.tables import TableSet

        tableset = TableSet(
            name,
            self._db_id,
            self._handle,
            clock=self._clock,
            log=self._log,
            code_commit=self._code_commit,
            media_archive=media_archive if media_archive is not None else self._media_archive,
            database=self,
        )
        self._tablesets[name] = tableset
        if self._pipeline is not None:
            self._pipeline._note_tableset(tableset)
        return tableset

    def _register_legacy_tableset(self, name: str) -> Any:
        """Internal unchecked registration used by legacy ``register_tableset``."""
        from eco_pipeline.tables import TableSet

        tableset = TableSet(
            name,
            self._db_id,
            self._handle,
            clock=self._clock,
            log=self._log,
            code_commit=self._code_commit,
            media_archive=self._media_archive,
            database=self,
        )
        self._tablesets[name] = tableset
        return tableset

    def tableset(self, name: str) -> Any:
        """Lookup a logical TableSet inside this Database (fail-loud)."""
        try:
            return self._tablesets[name]
        except KeyError:
            known = sorted(self._tablesets) or ["<none registered>"]
            raise ValueError(
                f"unknown tableset {name!r} in database {self._name!r}: registered: {known}"
            ) from None

    @contextmanager
    def read_path(self, sync: bool = True) -> Any:
        if not sync:
            try:
                read_cm = self._handle.read_path(sync=False)
            except TypeError:
                read_cm = self._handle.read_path()
            with read_cm as path:
                yield path
            return
        with self._handle.read_path() as path:
            yield path

    @contextmanager
    def write_path(self, *, defer_publish: bool = False) -> Any:
        with _write_path_cm(self._handle, defer_publish=defer_publish) as path:
            yield path

    def load_all(self) -> None:
        """Load every TableSet in registration order."""
        for tableset in self._tablesets.values():
            tableset.load_all()

    def is_consumable(self) -> bool:
        """True iff every registered TableSet is consumable and at least one exists."""
        return bool(self._tablesets) and all(
            tableset.is_consumable() for tableset in self._tablesets.values()
        )

    def publish(self) -> None:
        """Publish once through the adapter (no-op for local-only handles)."""
        publisher = getattr(self._handle, "publish", None)
        if callable(publisher):
            publisher()
            return
        saver = getattr(self._handle, "save", None)
        if callable(saver):
            saver()

    def all_tables(self) -> list[Any]:
        """Every registered Table across this Database's TableSets."""
        tables: list[Any] = []
        for tableset in self._tablesets.values():
            tables.extend(getattr(tableset, "_tables", {}).values())
        return tables

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        lines = [
            f"### Database: {self._name}",
            "",
            f"- **Database ID:** `{self._db_id}`",
            f"- **Publish to GitHub:** `{self.publish_to_github}`",
            f"- **Tablesets:** {', '.join(sorted(self._tablesets)) or 'none'}",
        ]
        return "\n".join(lines)


class ReadTable:
    """Read-only runtime handle for one Table (or view) asset."""

    kind = "table"

    def __init__(
        self,
        table: Any,
        path: str | Path | None = None,
        *,
        db_path: str | Path | None = None,
        spec: Sequence[FieldSpec] | None = None,
    ) -> None:
        self._table = table
        self.table_name = str(getattr(table, "name", table))
        raw_spec = spec if spec is not None else getattr(table, "spec", [])
        self.spec: list[FieldSpec] = list(raw_spec or [])
        chosen = db_path if db_path is not None else path
        resolved = Path(chosen) if chosen is not None else _asset_db_path(table)
        if resolved is None:
            raise RuntimeError(f"cannot resolve database path for table {self.table_name!r}")
        self.db_path = resolved
        self._conn: sqlite3.Connection | None = None

    @property
    def conn(self) -> sqlite3.Connection:
        """Read-only SQLite connection (``?mode=ro``)."""
        if self._conn is None:
            self._conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
            self._conn.execute("PRAGMA busy_timeout = 5000")
            self._conn.row_factory = sqlite3.Row
        return self._conn

    def fetch_dicts(
        self, where: str | None = None, params: Sequence[Any] = ()
    ) -> list[dict[str, Any]]:
        """Return rows as dicts, optionally filtered by a SQL WHERE clause."""
        metadata = tuple(self._table.spec if self.spec else _view_spec(self.conn, self.table_name))
        names = [field.name for field in metadata]
        if not names:
            names = [row[1] for row in self.conn.execute(f'PRAGMA table_info("{self.table_name}")')]
        cols = ", ".join(f'"{name}"' for name in names)
        sql = f'SELECT {cols} FROM "{self.table_name}"'  # noqa: S608 - allowlisted identifiers
        if where:
            sql += f" WHERE {where}"
        rows = self.conn.execute(sql, tuple(params)).fetchall()
        return [dict(row) for row in rows]

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


def _view_spec(conn: sqlite3.Connection, table_name: str) -> list[FieldSpec]:
    rows = conn.execute(f'PRAGMA table_info("{table_name}")').fetchall()
    return [FieldSpec(row[1], "str", nullable=not bool(row[3])) for row in rows]


class WriteTable:
    """Transactional write handle for one Table output asset."""

    kind = "table"

    def __init__(
        self,
        table: Any,
        *,
        conn: sqlite3.Connection | None = None,
        db_path: str | Path | None = None,
        clock: Any = None,
        log: Any = None,
        code_commit: str | None = None,
    ) -> None:
        self._table = table
        self.table_name = str(getattr(table, "name", table))
        self.spec: list[FieldSpec] = list(getattr(table, "spec", []) or [])
        self._clock = clock
        self._log = log
        self._code_commit = code_commit
        self._external_conn = conn
        self._own_conn: sqlite3.Connection | None = None
        resolved = Path(db_path) if db_path is not None else _asset_db_path(table)
        self._db_path = resolved
        self._inserted = 0
        self._updated = 0
        self._deleted = 0
        self._used = False
        self._finalized = False
        self._schema_ready = False
        self._schema_conn_id: int | None = None

    @property
    def table(self) -> Any:
        """Source asset bound to this write handle."""
        return self._table

    @property
    def conn(self) -> sqlite3.Connection:
        """Transactional SQLite connection for this output table."""
        if self._external_conn is not None:
            conn = self._external_conn
        elif self._own_conn is not None:
            conn = self._own_conn
        else:
            if self._db_path is None:
                raise RuntimeError(f"cannot resolve database path for table {self.table_name!r}")
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(self._db_path))
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA busy_timeout = 5000")
            self._own_conn = conn
        if not self._schema_ready or self._schema_conn_id != id(conn):
            ensure_schema(conn)
            policy = getattr(self._table, "on_schema_drift", "fail")
            table_db = getattr(self._table, "database", None)
            published = bool(getattr(table_db, "publish_to_github", False))
            change = orchestrator.apply_schema_policy(
                conn,
                self.table_name,
                self.spec,
                policy,
                published=published,
            )
            now = (
                self._clock.utcnow().isoformat()
                if self._clock is not None
                else "1970-01-01T00:00:00+00:00"
            )
            orchestrator.record_schema_change(
                conn,
                self.table_name,
                change,
                clock_now=now,
                log=self._log,
                code_commit=self._code_commit,
            )
            self._schema_ready = True
            self._schema_conn_id = id(conn)
        return conn

    def _validated_rows(self, rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        field_names = [field.name for field in self.spec]
        known = set(field_names)
        validated: list[dict[str, Any]] = []
        for index, row in enumerate(rows):
            if not isinstance(row, Mapping):
                raise ValueError(f"table {self.table_name!r} row {index} must be a mapping")
            unknown = sorted(set(row) - known)
            if unknown:
                raise ValueError(
                    f"table {self.table_name!r} row {index}: unknown columns {unknown}"
                )
            out: dict[str, Any] = {}
            for field in self.spec:
                raw = row.get(field.name)
                if field.type == "media_ref" and isinstance(raw, int) and not isinstance(raw, bool):
                    out[field.name] = raw
                    continue
                value = orchestrator._validate_value(
                    field,
                    raw,
                    table_id=self.table_name,
                    version="write",
                    ordinal=index,
                    label=f"row {index}",
                )
                if field.type == "media_ref" and isinstance(value, str):
                    value = orchestrator._allocate_media(self.conn, value, None)
                out[field.name] = value
            validated.append(out)
        return validated

    def _pk_fields(self) -> list[str]:
        return [field.name for field in self.spec if field.pk]

    def _insert_many(self, conn: sqlite3.Connection, validated: list[dict[str, Any]]) -> None:
        if not validated:
            return
        names = [field.name for field in self.spec]
        cols = ", ".join(f'"{name}"' for name in names)
        marks = ", ".join(["?"] * len(names))
        sql = f'INSERT INTO "{self.table_name}" ({cols}) VALUES ({marks})'  # noqa: S608 - allowlisted
        params = [[row[name] for name in names] for row in validated]
        for start in range(0, len(params), INGEST_BATCH_ROWS):
            conn.executemany(sql, params[start : start + INGEST_BATCH_ROWS])

    def _existing_pk_keys(
        self, conn: sqlite3.Connection, validated: list[dict[str, Any]], pk: list[str]
    ) -> set[tuple[Any, ...]]:
        keys = {tuple(row[name] for name in pk) for row in validated}
        if not keys:
            return set()
        if len(pk) == 1:
            column = pk[0]
            values = [key[0] for key in keys]
            found: set[tuple[Any, ...]] = set()
            for start in range(0, len(values), 900):
                chunk = values[start : start + 900]
                marks = ", ".join(["?"] * len(chunk))
                rows = conn.execute(
                    f'SELECT "{column}" FROM "{self.table_name}"'  # noqa: S608 - allowlisted
                    f' WHERE "{column}" IN ({marks})',
                    chunk,
                ).fetchall()
                found.update((row[0],) for row in rows)
            return found
        cols = ", ".join(f'"{name}"' for name in pk)
        rows = conn.execute(
            f'SELECT {cols} FROM "{self.table_name}"'  # noqa: S608 - allowlisted
        ).fetchall()
        return {tuple(row) for row in rows} & keys

    def replace_rows(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Validate and transactionally replace all rows in the table."""
        validated = self._validated_rows(rows)
        pk = self._pk_fields()
        if pk:
            seen: set[tuple[Any, ...]] = set()
            for row in validated:
                key = tuple(row[name] for name in pk)
                if key in seen:
                    raise ValueError(f"table {self.table_name!r}: duplicate primary key {key!r}")
                seen.add(key)
        conn = self.conn
        deleted = int(
            conn.execute(
                f'SELECT COUNT(*) FROM "{self.table_name}"'  # noqa: S608 - allowlisted
            ).fetchone()[0]
        )
        conn.execute(
            f'DELETE FROM "{self.table_name}"'  # noqa: S608 - allowlisted
        )
        self._insert_many(conn, validated)
        self._deleted += deleted
        self._inserted += len(validated)
        self._used = True
        return len(validated)

    def upsert_rows(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Validate and upsert rows by registered primary key."""
        validated = self._validated_rows(rows)
        names = [field.name for field in self.spec]
        pk = self._pk_fields()
        conn = self.conn
        if not validated:
            self._used = True
            return 0
        if not pk:
            self._insert_many(conn, validated)
            self._inserted += len(validated)
            self._used = True
            return len(validated)
        cols = ", ".join(f'"{name}"' for name in names)
        marks_vals = ", ".join(["?"] * len(names))
        updates = ", ".join(f'"{name}" = excluded."{name}"' for name in names if name not in pk)
        conflict = ", ".join(f'"{name}"' for name in pk)
        if updates:
            sql = (
                f'INSERT INTO "{self.table_name}" ({cols}) VALUES ({marks_vals})'  # noqa: S608
                f" ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
            )
        else:
            sql = (
                f'INSERT OR IGNORE INTO "{self.table_name}" ({cols})'  # noqa: S608 - allowlisted
                f" VALUES ({marks_vals})"
            )
        existing = self._existing_pk_keys(conn, validated, pk)
        inserted = updated = 0
        for row in validated:
            key = tuple(row[name] for name in pk)
            if key in existing:
                updated += 1
            else:
                inserted += 1
                existing.add(key)
        params = [[row[name] for name in names] for row in validated]
        for start in range(0, len(params), INGEST_BATCH_ROWS):
            conn.executemany(sql, params[start : start + INGEST_BATCH_ROWS])
        self._inserted += inserted
        self._updated += updated
        self._used = True
        return len(validated)

    def finalize(self, step_name: str, *, commit: bool = True) -> BatchReport | None:
        """Write the automatic ``batches(kind='transform', ok=1)`` receipt."""
        if not self._used or self._finalized:
            return None
        conn = self.conn
        now = (
            self._clock.utcnow().isoformat()
            if self._clock is not None
            else "1970-01-01T00:00:00+00:00"
        )
        detail = {
            "origin": "step-output",
            "step": step_name,
            "inserted": self._inserted,
            "updated": self._updated,
            "deleted": self._deleted,
        }
        batch_id = conn.execute(
            "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
            " detail_json) VALUES ('transform', 1, ?, ?, ?, ?)",
            (self._code_commit, now, now, json.dumps(detail, sort_keys=True)),
        ).lastrowid
        if batch_id is None:
            raise RuntimeError("step-output batch INSERT produced no rowid")
        conn.execute(
            "INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
            (batch_id, self.table_name),
        )
        if commit:
            conn.commit()
        self._finalized = True
        return BatchReport(
            batch_id=batch_id,
            kind="transform",
            tables_affected=[self.table_name],
            inserted=self._inserted,
            updated=self._updated,
            deleted=self._deleted,
        )

    def close(self) -> None:
        if self._own_conn is not None:
            self._own_conn.close()
            self._own_conn = None
            self._schema_ready = False
            self._schema_conn_id = None


class RawSlice:
    """AssetSpec marker for a staged raw slice linked to one database."""

    kind = "raw_slice"

    def __init__(
        self,
        name: str,
        *,
        tables: Sequence[Any] = (),
        database: Any = None,
        description: str = "",
    ) -> None:
        if not name or not isinstance(name, str):
            raise ValueError("RawSlice needs a non-empty name")
        self.name = name
        self.tables: tuple[Any, ...] = tuple(tables)
        self.database = database
        self.description = description

    @property
    def asset_id(self) -> str:
        return f"raw_slice:{self.name}"

    @property
    def label(self) -> str:
        return f"Raw slice: {self.name}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        db_name = getattr(self.database, "name", None)
        table_names = [getattr(table, "name", str(table)) for table in self.tables]
        return "\n".join(
            [
                f"### {self.label}",
                "",
                f"- **Asset ID:** `{self.asset_id}`",
                f"- **Kind:** `{self.kind}`",
                f"- **Database:** `{db_name or 'unbound'}`",
                f"- **Tables:** {', '.join(f'`{n}`' for n in table_names) or 'all registered'}",
            ]
        )


class RawSliceHandle:
    """Runtime handle injected for a ``RawSlice`` asset."""

    def __init__(
        self,
        slice_asset: RawSlice,
        *,
        tables: Sequence[Any] | None = None,
        write_path: Callable[[], AbstractContextManager[Path]] | None = None,
        connection: sqlite3.Connection | None = None,
    ) -> None:
        self.asset = slice_asset
        self.name = slice_asset.name
        self.database = slice_asset.database
        self.tables: tuple[Any, ...] = tuple(tables if tables is not None else slice_asset.tables)
        self._write_path = write_path
        self._external_conn = connection

    def _tableset(self) -> Any:
        if self.tables:
            first = self.tables[0]
            tableset = getattr(first, "_tableset", None)
            if tableset is not None:
                return tableset
        if self.database is not None:
            tablesets = getattr(self.database, "tablesets", None)
            if isinstance(tablesets, Mapping) and tablesets:
                return next(iter(tablesets.values()))
            if hasattr(self.database, "register_table"):
                return self.database
        raise RuntimeError(f"raw slice {self.name!r} has no bound tableset/database")

    @contextmanager
    def connection(self) -> Any:
        """Yield a SQLite connection to the active (optionally deferred) DB."""
        if self._external_conn is not None:
            yield self._external_conn
            return
        if self._write_path is not None:
            with self._write_path() as db_path:
                conn = sqlite3.connect(str(db_path))
                try:
                    conn.execute("PRAGMA foreign_keys = ON")
                    conn.execute("PRAGMA busy_timeout = 5000")
                    yield conn
                finally:
                    conn.close()
            return
        tableset = self._tableset()
        with tableset._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                yield conn
            finally:
                conn.close()

    def _group_tables(self) -> list[tuple[Any, list[Any] | None]]:
        if not self.tables:
            return [(self._tableset(), None)]
        groups: dict[int, tuple[Any, list[Any]]] = {}
        order: list[int] = []
        for table in self.tables:
            tableset = getattr(table, "_tableset", None) or self._tableset()
            key = id(tableset)
            if key not in groups:
                groups[key] = (tableset, [])
                order.append(key)
            groups[key][1].append(table)
        return [groups[key] for key in order]

    def _groups_for(self, tables: Sequence[Any] | None) -> list[tuple[Any, list[Any] | None]]:
        if tables is None and self.tables:
            return self._group_tables()
        if tables is None:
            return [(self._tableset(), None)]
        groups: dict[int, tuple[Any, list[Any]]] = {}
        order: list[int] = []
        for table in tables:
            tableset = getattr(table, "_tableset", None) or self._tableset()
            key = id(tableset)
            if key not in groups:
                groups[key] = (tableset, [])
                order.append(key)
            groups[key][1].append(table)
        return [groups[key] for key in order]

    def stage_raw(
        self,
        tables: Sequence[Any] | None = None,
        *,
        frozen_only: bool | None = None,
    ) -> dict[str, Any]:
        """Stage raw rows from already-staged files (strictly network-free)."""
        staged = 0
        for tableset, selected in self._groups_for(tables):
            with self.connection() as conn:
                report = tableset._stage_raw_on_conn(conn, selected, frozen_only=frozen_only)
                if self._external_conn is None:
                    conn.commit()
            staged += report.inserted + report.updated
        return {"staged": staged}

    def load_standard_tables(self, tables: Sequence[Any] | None = None) -> dict[str, Any]:
        """Project staged raw rows into standard tables (network-free)."""
        rows = 0
        for tableset, selected in self._groups_for(tables):
            with self.connection() as conn:
                report = tableset._transform_staged_on_conn(conn, selected)
                if self._external_conn is None:
                    conn.commit()
            if report is not None:
                rows += report.inserted + report.updated
        return {"rows": rows}


class MediaReader:
    """Read-only media handle: serve blobs and query index-only blob hashes."""

    def __init__(self, service: Any, *, archive: Any = None) -> None:
        self._service = service
        self.archive = archive if archive is not None else getattr(service, "_archive", None)

    @property
    def archive_id(self) -> str | None:
        archive = getattr(self._service, "_archive", self.archive)
        if archive is None:
            return None
        return str(getattr(archive, "archive_id", archive))

    def serve(self, ref: int | str) -> Any:
        return self._service.serve(ref)

    def blob_hash(self, ref: int | str) -> str | None:
        hasher = getattr(self._service, "blob_hash", None)
        if callable(hasher):
            found = hasher(ref)
            return str(found) if found is not None else None
        result = self._service.serve(ref)
        return getattr(result, "blob_hash", None)


class MediaWriter:
    """Write-side media handle: backfill / retry with optional workflow session."""

    def __init__(
        self,
        service: Any,
        *,
        write_path: Callable[[], AbstractContextManager[Path]] | None = None,
        connection: sqlite3.Connection | None = None,
        deferred_shard_sessions: list[tuple[Any, Any]] | None = None,
        archive: Any = None,
    ) -> None:
        self._service = service
        self._write_path = write_path
        self._connection = connection
        self._deferred_shard_sessions = deferred_shard_sessions
        self.archive = archive if archive is not None else getattr(service, "_archive", None)

    def backfill(
        self,
        names: Sequence[str] | None = None,
        only_statuses: tuple[str, ...] = ("pending",),
        *,
        max_age_days: int | None = None,
        export_new_dir: Path | None = None,
    ) -> BatchReport:
        return cast(
            BatchReport,
            self._service.backfill(
                names=names,
                only_statuses=only_statuses,
                max_age_days=max_age_days,
                export_new_dir=export_new_dir,
                _write_path=self._write_path,
                _connection=self._connection,
                _commit=self._connection is None,
                _deferred_shard_sessions=self._deferred_shard_sessions,
            ),
        )

    def retry(
        self,
        names: Sequence[str] | None = None,
        *,
        max_age_days: int | None = None,
    ) -> BatchReport:
        return cast(
            BatchReport,
            self._service.backfill(
                names=names,
                only_statuses=("missing", "placeholder"),
                max_age_days=max_age_days,
                _write_path=self._write_path,
                _connection=self._connection,
                _commit=self._connection is None,
                _deferred_shard_sessions=self._deferred_shard_sessions,
            ),
        )


class SheetTabSink:
    """Output handle for a GoogleSheetTab asset."""

    def __init__(self, tab: Any) -> None:
        self._tab = tab

    @property
    def tab_name(self) -> str:
        return str(getattr(self._tab, "tab_name", ""))

    @property
    def spreadsheet_id(self) -> str:
        return str(getattr(self._tab, "spreadsheet_id", ""))

    def write_rows(self, headers: Sequence[Any], rows: Iterable[Any]) -> dict[str, Any]:
        result = self._tab.write_rows(headers, rows)
        return result if isinstance(result, dict) else {"result": result}

    write = write_rows


__all__ = [
    "AssetSpec",
    "Database",
    "MediaReader",
    "MediaWriter",
    "RawSlice",
    "RawSliceHandle",
    "ReadTable",
    "SheetTabSink",
    "SystemTable",
    "WriteTable",
]
