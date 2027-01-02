"""TableSet / Table / DataSource lifecycle.

One database, one lifecycle: a ``TableSet`` owns its tables, runs
fetch → load → transform in one atomic transaction plus one publish,
and offers the managed-write escape hatch with mandatory receipts.
"""

from __future__ import annotations

import csv
import io
import json
import re
import shutil
import sqlite3
import zipfile
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Any

from eco_pipeline import orchestrator
from eco_pipeline.corrections import CorrectionSet
from eco_pipeline.interfaces import (
    BatchReport,
    Clock,
    FieldSpec,
    FileSource,
    MergePolicy,
    OnError,
    OnOrphan,
    ReleaseAdapter,
    SchemaDriftPolicy,
)
from eco_pipeline.rawstore import RawLoad, RawStore, ensure_schema
from eco_pipeline.runlog import RunLog

_VALID_MERGE = ("first_version_wins", "latest_version_wins", "append_only")
_VALID_ON_ERROR = ("fail", "quarantine")
_VALID_ON_ORPHAN = ("fail", "quarantine", "drop")


def _newest_zip_pks(
    newest: Path, csv_file: str, pk_rule: Callable[[Mapping[str, Any]], str]
) -> set[str]:
    """PKs of one zip member (same row shaping as ``ZippedCSV.load_records``)."""
    try:
        archive = zipfile.ZipFile(newest)
    except FileNotFoundError:
        raise ValueError(f"freeze gap-check: zip not found: {newest}") from None
    try:
        member = archive.open(csv_file)
    except KeyError:
        archive.close()
        raise ValueError(f"{newest}: member {csv_file!r} not in zip") from None
    pks: set[str] = set()
    with archive, member, io.TextIOWrapper(member, encoding="utf-8-sig", newline="") as text:
        for ordinal, row in enumerate(csv.DictReader(text)):
            record = {key: ("" if value is None else value) for key, value in row.items()}
            try:
                pks.add(pk_rule(record))
            except Exception as exc:
                raise ValueError(
                    f"{newest}:{csv_file} row {ordinal}: pk_rule failed: {exc}"
                ) from exc
    return pks


def _delete_local_and_remote(
    source: FileSource, path: Path, removed: list[str], removed_remote: list[str]
) -> None:
    """Unlink one file locally and on its cloud folder (``rclone copy`` never deletes)."""
    path.unlink()
    removed.append(str(path))
    folder = source.folder
    if folder is None:
        return  # local-only source: nothing remote to prune
    provider = getattr(folder, "provider", None)
    remote_id = getattr(folder, "remote_id", None)
    if provider is None or not remote_id:
        return  # unbound/test folder: nothing remote to prune
    rel = path.resolve().relative_to(Path(folder.local_dir).resolve()).as_posix()
    provider.delete_remote(remote_id, rel)
    removed_remote.append(rel)


@dataclass
class _BoundSource:
    version: str
    source: FileSource
    pk_rule: Callable[[Mapping[str, Any]], str]
    map_fn: Callable[..., list[dict[str, Any]]]
    member: str = ""
    merge_policy: MergePolicy = "first_version_wins"
    on_error: OnError = "fail"
    on_orphan: OnOrphan = "fail"
    branch: str = ""
    hash_exclude: Sequence[str] = field(default_factory=tuple)
    decoder: Callable | None = None
    frozen: bool = False
    corrections: CorrectionSet | None = None
    allow_empty: bool = False


class _StagedRecordsSource:
    """Network-free record stream for already-staged archive/JSON files."""

    def __init__(self, source: FileSource) -> None:
        self.source = source

    def load_records(self) -> Any:
        from eco_pipeline.interfaces import ZippedCSV

        source = self.source
        if isinstance(source, ZippedCSV) and source.zip_dir is not None:
            if not source.csv_file:
                raise ValueError("ZippedCSV needs csv_file (inner member)")
            dated_dir = source._base_dir() / source.zip_dir
            zips = (
                sorted(
                    [p for p in dated_dir.iterdir() if p.is_file() and p.suffix == ".zip"],
                    key=lambda p: p.name,
                )
                if dated_dir.is_dir()
                else []
            )
            if not zips:
                raise FileNotFoundError(f"no staged zip in {dated_dir}")
            zip_path = zips[-1]
            try:
                archive = zipfile.ZipFile(zip_path)
            except FileNotFoundError:
                raise ValueError(f"zip not found: {zip_path}") from None
            try:
                member = archive.open(source.csv_file)
            except KeyError:
                archive.close()
                raise ValueError(f"{zip_path}: member {source.csv_file!r} not in zip") from None
            with (
                archive,
                member,
                io.TextIOWrapper(member, encoding="utf-8-sig", newline="") as text,
            ):
                for row in csv.DictReader(text):
                    yield {key: ("" if value is None else value) for key, value in row.items()}
            return
        yield from source.load_records()


class TableSet:
    """One logical namespace inside a physical Database."""

    def __init__(
        self,
        name: str,
        db_id: str,
        handle: ReleaseAdapter,
        *,
        clock: Clock,
        log: RunLog,
        code_commit: str | None = None,
        media_archive: Any | None = None,
        database: Any = None,
    ) -> None:
        self._name = name
        self._db_id = db_id
        self._handle = handle
        self._clock = clock
        self._log = log
        self._code_commit = code_commit
        self._media_archive = media_archive
        self._database = database
        self._tables: dict[str, Table] = {}
        self._views: dict[str, str] = {}
        self._unreceipted_write = False
        self._media_service: Any = None

    @property
    def name(self) -> str:
        """Tableset name (registration handle)."""
        return self._name

    @property
    def database(self) -> Any:
        """Owning Database (or None for directly constructed test objects)."""
        return self._database

    @property
    def db_id(self) -> str:
        """Physical database identifier."""
        return self._db_id

    @property
    def handle(self) -> ReleaseAdapter:
        """Underlying release/local adapter handle."""
        return self._handle

    @property
    def media_archive(self) -> Any:
        """Media archive bound to this TableSet, if any."""
        return self._media_archive

    @property
    def tables(self) -> dict[str, Table]:
        """Registered tables by name (snapshot)."""
        return dict(self._tables)

    @property
    def views(self) -> dict[str, str]:
        """Registered views by name (snapshot)."""
        return dict(self._views)

    @property
    def asset_id(self) -> str:
        db_name = getattr(self._database, "name", None) or self._name
        return f"db:{db_name}/tableset:{self._name}"

    @property
    def kind(self) -> str:
        return "tableset"

    @property
    def label(self) -> str:
        return f"TableSet: {self._name}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        lines = [
            f"### {self.label}",
            "",
            f"- **Asset ID:** `{self.asset_id}`",
            f"- **Kind:** `{self.kind}`",
            f"- **Database:** `{getattr(self._database, 'name', self._db_id)}`",
            f"- **Publish to GitHub:** `{getattr(self._database, 'publish_to_github', False)}`",
            "",
            "#### Tables",
            "",
        ]
        if not self._tables:
            lines.append("_No tables registered._")
        for table in self._tables.values():
            lines.append(table.describe_markdown(dev_mode=dev_mode))
        if self._views:
            lines.extend(["", "#### Views", ""])
            for view_name, sql in self._views.items():
                lines.append(f"- `{view_name}`: `{sql}`")
        return "\n".join(lines)

    def register_table(
        self,
        name: str,
        schema: list[FieldSpec],
        *,
        evolve: bool = False,
        media_date_field: str | None = None,
        on_schema_drift: SchemaDriftPolicy = "fail",
    ) -> Table:
        """Register a standard table; duplicates and unsupported types fail.

        ``on_schema_drift`` defaults to ``"fail"``; ``evolve=True`` is the
        legacy alias for additive ``"migrate"``. ``"recreate"`` is allowed
        only for explicitly disposable non-published output tables.
        ``media_date_field`` names the row field whose value becomes the
        ``media_index.captured_at`` date for media allocated from this
        table (e.g. a survey date); without it captures stay NULL.
        """
        if name in self._tables:
            raise ValueError(f"tableset {self._name!r} already has table {name!r}")
        if on_schema_drift not in ("fail", "migrate", "recreate"):
            raise ValueError(f"unknown on_schema_drift {on_schema_drift!r}")
        if evolve and on_schema_drift == "recreate":
            raise ValueError("evolve=True conflicts with on_schema_drift='recreate'")
        policy: SchemaDriftPolicy = (
            "migrate" if evolve and on_schema_drift == "fail" else on_schema_drift
        )
        if policy == "recreate" and getattr(self._database, "publish_to_github", False):
            raise ValueError(
                f"table {name!r} on_schema_drift='recreate' is refused for a published"
                " database (use 'fail' or additive 'migrate')"
            )
        orchestrator.check_spec_supported(name, schema)
        table = Table(
            name,
            list(schema),
            self,
            evolve=evolve or policy == "migrate",
            media_date_field=media_date_field,
            on_schema_drift=policy,
        )
        self._tables[name] = table
        return table

    def _is_published(self) -> bool:
        return bool(getattr(self._database, "publish_to_github", False))

    def register_view(self, name: str, sql: str) -> None:
        """Declare a SQL view, recreated around every table build."""
        if name in self._views:
            raise ValueError(f"tableset {self._name!r} already has view {name!r}")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name or ""):
            raise ValueError(
                f"tableset {self._name!r} view {name!r} must match"
                " [A-Za-z_][A-Za-z0-9_]* (view names are interpolated; fail fast here)"
            )
        if not sql or not isinstance(sql, str):
            raise ValueError(f"tableset {self._name!r} view {name!r} needs SQL text")
        self._views[name] = sql

    def _select_tables(self, tables: Sequence[str | Table] | None) -> list[Table]:
        if tables is None:
            return list(self._tables.values())
        selected: list[Table] = []
        for item in tables:
            if isinstance(item, str):
                try:
                    selected.append(self._tables[item])
                except KeyError:
                    raise ValueError(f"unknown table {item!r} in tableset {self._name!r}") from None
            elif isinstance(item, Table) and item in self._tables.values():
                selected.append(item)
            else:
                raise ValueError(f"unknown table {item!r} in tableset {self._name!r}")
        return selected

    @staticmethod
    def _latest_unreconciled_ingest(conn: sqlite3.Connection, table_id: str) -> int | None:
        ingest = conn.execute(
            "SELECT MAX(bt.batch_id) FROM batch_tables bt JOIN batches b"
            " ON b.batch_id = bt.batch_id WHERE bt.table_id = ? AND b.kind = 'ingest'"
            " AND b.ok = 1",
            (table_id,),
        ).fetchone()
        transform = conn.execute(
            "SELECT MAX(bt.batch_id) FROM batch_tables bt JOIN batches b"
            " ON b.batch_id = bt.batch_id WHERE bt.table_id = ? AND b.kind = 'transform'"
            " AND b.ok = 1",
            (table_id,),
        ).fetchone()
        ingest_id = int(ingest[0]) if ingest and ingest[0] is not None else None
        transform_id = int(transform[0]) if transform and transform[0] is not None else None
        if ingest_id is None:
            return None
        if transform_id is not None and transform_id >= ingest_id:
            return None
        return ingest_id

    def _stage_raw_on_conn(
        self,
        conn: sqlite3.Connection,
        tables: Sequence[str | Table] | None = None,
        *,
        frozen_only: bool | None = None,
    ) -> BatchReport:
        ensure_schema(conn)
        selected = self._select_tables(tables)
        rawloads: list[RawLoad] = []
        table_order: dict[str, list[tuple[str, str]]] = {}
        for table in selected:
            table_order[table.name] = [(src.version, src.branch) for src in table.ordered_sources()]
            for bound in table.ordered_sources():
                if frozen_only is not None and bound.frozen is not frozen_only:
                    continue
                bound.source.bind_log(self._log)
                if self._clock is not None:
                    bound.source.bind_clock(self._clock)
                rawloads.append(
                    RawLoad(
                        table=table.name,
                        version=bound.version,
                        source=_StagedRecordsSource(bound.source),  # type: ignore[arg-type]
                        pk_rule=bound.pk_rule,
                        member=bound.member,
                        merge_policy=bound.merge_policy,
                        on_error=bound.on_error,
                        on_orphan=bound.on_orphan,
                        branch=bound.branch,
                        hash_exclude=bound.hash_exclude,
                        frozen=bound.frozen,
                        allow_empty=bound.allow_empty,
                    )
                )
        if not rawloads:
            return BatchReport(batch_id=None, kind="ingest", tables_affected=[])
        store = RawStore(conn, clock=self._clock, log=self._log)
        return store.load(rawloads, _commit=False, table_order=table_order)

    def stage_raw(
        self,
        tables: Sequence[str | Table] | None = None,
        *,
        frozen_only: bool | None = None,
    ) -> BatchReport:
        """Stage raw rows from files already on disk (never fetches network)."""
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                report = self._stage_raw_on_conn(conn, tables, frozen_only=frozen_only)
                conn.commit()
                return report
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _transform_staged_on_conn(
        self, conn: sqlite3.Connection, tables: Sequence[str | Table] | None = None
    ) -> BatchReport | None:
        ensure_schema(conn)
        selected = self._select_tables(tables)
        self._check_registration(conn, selected)
        for table in selected:
            for bound in table.ordered_sources():
                bound.source.bind_log(self._log)
                if self._clock is not None:
                    bound.source.bind_clock(self._clock)
        last_report: BatchReport | None = None
        for table in self._order_for_fk(selected):
            ingest_batch = self._latest_unreconciled_ingest(conn, table.name)
            report = orchestrator.run_table_transform(
                conn,
                table_id=table.name,
                spec=table.spec,
                media_date_field=table.media_date_field,
                plans=[
                    orchestrator._VersionPlan(
                        version=src.version,
                        map_fn=src.map_fn,
                        on_error=src.on_error,
                        merge_policy=src.merge_policy,
                        on_orphan=src.on_orphan,
                        branch=src.branch,
                        frozen=src.frozen,
                        corrections=src.corrections,
                    )
                    for src in table.ordered_sources()
                ],
                clock_now=self._clock.utcnow().isoformat(),
                log=self._log,
                ingest_batch_id=ingest_batch,
                code_commit=self._code_commit,
                on_schema_drift=table.on_schema_drift,
                published=self._is_published(),
            )
            last_report = report
            for view_name, sql in self._views.items():
                conn.execute(f'DROP VIEW IF EXISTS "{view_name}"')
                conn.execute(f'CREATE VIEW "{view_name}" AS {sql}')
        return last_report

    def transform_staged(self, tables: Sequence[str | Table] | None = None) -> BatchReport | None:
        """Project already-staged raw rows into standard tables (no network)."""
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                report = self._transform_staged_on_conn(conn, tables)
                conn.commit()
                return report
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _recreate_views_on_conn(self, conn: sqlite3.Connection) -> None:
        """Drop and recreate every registered SQL view on ``conn``."""
        for view_name, sql in self._views.items():
            conn.execute(f'DROP VIEW IF EXISTS "{view_name}"')
            conn.execute(f'CREATE VIEW "{view_name}" AS {sql}')

    def open_db(self) -> AbstractContextManager[Path]:
        """Sanctioned read path: the factory handle's ``read_path``."""
        return self._handle.read_path()

    def write_connection(self) -> AbstractContextManager[sqlite3.Connection]:
        """Managed-write escape hatch: raw connection, receipted writes."""
        return self._WriteConnection(self)

    class _WriteConnection(AbstractContextManager[sqlite3.Connection]):
        def __init__(self, tableset: TableSet, *, internal: bool = False) -> None:
            self._tableset = tableset
            self._internal = internal
            self._stack: AbstractContextManager[Path] | None = None
            self._conn: sqlite3.Connection | None = None

        def __enter__(self) -> sqlite3.Connection:
            self._stack = self._tableset._handle.write_path()
            path = self._stack.__enter__()
            self._conn = sqlite3.connect(str(path))
            self._conn.execute("PRAGMA foreign_keys = ON")
            self._conn.execute("PRAGMA busy_timeout = 5000")
            ensure_schema(self._conn)
            for table in self._tableset._tables.values():
                if not table.ordered_sources():
                    # Managed-only table: create from its spec so clients never
                    # hand-duplicate DDL (drift-guarded, idempotent).
                    change = orchestrator.apply_schema_policy(
                        self._conn,
                        table.name,
                        table.spec,
                        table.on_schema_drift,
                        published=self._tableset._is_published(),
                    )
                    orchestrator.record_schema_change(
                        self._conn,
                        table.name,
                        change,
                        clock_now=self._tableset._clock.utcnow().isoformat(),
                        log=self._tableset._log,
                        code_commit=self._tableset._code_commit,
                    )
            return self._conn

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc_value: BaseException | None,
            traceback: TracebackType | None,
        ) -> None:
            if self._conn is None or self._stack is None:
                raise RuntimeError("write_connection used outside its context")
            try:
                if exc_type is None:
                    self._conn.commit()
                    if not self._internal:
                        # Committed client write: predicate-unreceipted until
                        # a receipt lands (rollbacks change nothing on disk).
                        # The in-memory flag guards this process; the ok=0
                        # marker row guards every other process.
                        self._tableset._unreceipted_write = True
                        self._conn.execute(
                            "INSERT INTO batches (kind, ok, code_commit, started_at,"
                            " finished_at, detail_json) VALUES ('transform', 0, ?, ?, ?, ?)",
                            (
                                self._tableset._code_commit,
                                self._tableset._clock.utcnow().isoformat(),
                                self._tableset._clock.utcnow().isoformat(),
                                json.dumps({"origin": "managed-unreceipted"}),
                            ),
                        )
                        self._conn.commit()
                else:
                    self._conn.rollback()
            finally:
                self._conn.close()
                self._stack.__exit__(exc_type, exc_value, traceback)

    def _validate_managed(self, conn: sqlite3.Connection, table_id: str) -> None:
        table = self._tables.get(table_id)
        if table is None:
            return
        names = [f.name for f in table.spec]
        rows = conn.execute(
            f'SELECT {", ".join(f"""\"{n}\"""" for n in names)} FROM "{table_id}"'  # noqa: S608 - allowlisted
        ).fetchall()
        seen: set[tuple] = set()
        pk_fields = [f.name for f in table.spec if f.pk]
        for row in rows:
            record = dict(zip(names, row, strict=True))
            for f in table.spec:
                if record[f.name] is None and (f.pk or not f.nullable):
                    raise ValueError(f"managed write to {table_id!r}: NULL in {f.name!r}")
            if pk_fields:
                key = tuple(record[n] for n in pk_fields)
                if any(v is None for v in key):
                    raise ValueError(f"managed write to {table_id!r}: NULL primary key")
                if key in seen:
                    raise ValueError(
                        f"managed write to {table_id!r}: duplicate primary key {key!r}"
                    )
                seen.add(key)

    def record_managed_write(
        self,
        table_id: str,
        *,
        inserted: int = 0,
        updated: int = 0,
        deleted: int = 0,
        detail: dict | None = None,
    ) -> BatchReport:
        """Receipt a managed write; validates shapes where a spec is registered."""
        for label, value in (("inserted", inserted), ("updated", updated), ("deleted", deleted)):
            if not isinstance(value, int) or value < 0:
                raise ValueError(f"record_managed_write: {label} must be a non-negative int")
        with self._WriteConnection(self, internal=True) as conn:
            self._validate_managed(conn, table_id)
            now = self._clock.utcnow().isoformat()
            merged = {
                "origin": "managed-api",
                "inserted": inserted,
                "updated": updated,
                "deleted": deleted,
                **(detail or {}),
            }
            batch_id = conn.execute(
                "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
                " detail_json) VALUES ('transform', 1, ?, ?, ?, ?)",
                (self._code_commit, now, now, json.dumps(merged)),
            ).lastrowid
            if batch_id is None:
                raise RuntimeError("managed-write batch INSERT produced no rowid")
            conn.execute(
                "INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
                (batch_id, table_id),
            )
            conn.execute(
                "DELETE FROM batches WHERE kind = 'transform' AND ok = 0"
                " AND detail_json LIKE '%managed-unreceipted%'",
            )
            self._unreceipted_write = False
            return BatchReport(
                batch_id=batch_id,
                kind="transform",
                tables_affected=[table_id],
                inserted=inserted,
                updated=updated,
            )

    def _run_tables(self, tables: list[Table]) -> None:
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                ensure_schema(conn)
                self._check_registration(conn, tables)
                store = RawStore(conn, clock=self._clock, log=self._log)
                ordered = self._order_for_fk(tables)
                for table in ordered:
                    for bound in table.ordered_sources():
                        bound.source.bind_log(self._log)
                        if self._clock is not None:
                            # Pipeline clock wins when set; an explicit source
                            # clock (e.g. ZippedCSV(clock=...)) survives
                            # clock-less runs.
                            bound.source.bind_clock(self._clock)
                for table in ordered:
                    rawloads = [
                        RawLoad(
                            table=table.name,
                            version=src.version,
                            source=src.source,
                            pk_rule=src.pk_rule,
                            member=src.member,
                            merge_policy=src.merge_policy,
                            on_error=src.on_error,
                            on_orphan=src.on_orphan,
                            branch=src.branch,
                            hash_exclude=src.hash_exclude,
                            frozen=src.frozen,
                            allow_empty=src.allow_empty,
                        )
                        for src in table.ordered_sources()
                    ]
                    table_order = {
                        table.name: [(src.version, src.branch) for src in table.ordered_sources()]
                    }
                    report = store.load(rawloads, _commit=False, table_order=table_order)
                    for name in self._views:
                        conn.execute(f'DROP VIEW IF EXISTS "{name}"')
                    orchestrator.run_table_transform(
                        conn,
                        table_id=table.name,
                        spec=table.spec,
                        media_date_field=table.media_date_field,
                        plans=[
                            orchestrator._VersionPlan(
                                version=src.version,
                                map_fn=src.map_fn,
                                on_error=src.on_error,
                                merge_policy=src.merge_policy,
                                on_orphan=src.on_orphan,
                                branch=src.branch,
                                frozen=src.frozen,
                                corrections=src.corrections,
                            )
                            for src in table.ordered_sources()
                        ],
                        clock_now=self._clock.utcnow().isoformat(),
                        log=self._log,
                        ingest_batch_id=report.batch_id,
                        code_commit=self._code_commit,
                        on_schema_drift=table.on_schema_drift,
                        published=self._is_published(),
                    )
                    for view_name, sql in self._views.items():
                        conn.execute(f'DROP VIEW IF EXISTS "{view_name}"')
                        conn.execute(f'CREATE VIEW "{view_name}" AS {sql}')
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _order_for_fk(self, tables: list[Table]) -> list[Table]:
        """Parent-first table order (stable Kahn sort over fk deps).

        A child transform reads its parents' standard tables in the same
        transaction, so parents must build first. Deps on tables outside
        this run resolve against their existing standard tables. Cycles
        fail loudly — circular parentage can never stage.
        """
        names = {table.name for table in tables}
        deps: dict[str, set[str]] = {
            table.name: {
                field.fk[0] for field in table.spec if field.fk is not None and field.fk[0] in names
            }
            for table in tables
        }
        ordered: list[Table] = []
        emitted: set[str] = set()
        pending = list(tables)
        while pending:
            progressed = False
            for table in list(pending):
                if deps[table.name] <= emitted:
                    ordered.append(table)
                    emitted.add(table.name)
                    pending.remove(table)
                    progressed = True
            if not progressed:
                cycle = sorted(table.name for table in pending)
                raise ValueError(f"circular fk dependency between tables: {cycle}")
        return ordered

    def _run_scoped(self, table: Table, version: str, pks: Sequence[str] | None) -> BatchReport:
        """One version's staged rows upserted by target PK (dev/diagnostic).

        Ingests every branch registered under the version, maps + validates
        only its (optionally pk-filtered) staged rows, and upserts — never
        deletes unmapped rows. Unknown versions and unmatched pks fail
        loudly.
        """
        bounds = [src for src in table.ordered_sources() if src.version == version]
        if not bounds:
            known = sorted({src.version for src in table.ordered_sources()})
            raise ValueError(
                f"table {table.name!r} scoped transform: unknown version {version!r}"
                f" (registered: {known})"
            )
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                ensure_schema(conn)
                self._check_registration(conn, [table])
                store = RawStore(conn, clock=self._clock, log=self._log)
                for bound in bounds:
                    bound.source.bind_log(self._log)
                    if self._clock is not None:
                        bound.source.bind_clock(self._clock)
                rawloads = [
                    RawLoad(
                        table=table.name,
                        version=bound.version,
                        source=bound.source,
                        pk_rule=bound.pk_rule,
                        member=bound.member,
                        merge_policy=bound.merge_policy,
                        on_error=bound.on_error,
                        on_orphan=bound.on_orphan,
                        branch=bound.branch,
                        hash_exclude=bound.hash_exclude,
                        frozen=bound.frozen,
                        allow_empty=bound.allow_empty,
                    )
                    for bound in bounds
                ]
                table_order = {
                    table.name: [(src.version, src.branch) for src in table.ordered_sources()]
                }
                report = store.load(rawloads, _commit=False, table_order=table_order)
                for name in self._views:
                    conn.execute(f'DROP VIEW IF EXISTS "{name}"')
                result = orchestrator.run_table_transform(
                    conn,
                    table_id=table.name,
                    spec=table.spec,
                    media_date_field=table.media_date_field,
                    plans=[
                        orchestrator._VersionPlan(
                            version=bound.version,
                            map_fn=bound.map_fn,
                            on_error=bound.on_error,
                            merge_policy=bound.merge_policy,
                            on_orphan=bound.on_orphan,
                            branch=bound.branch,
                            frozen=bound.frozen,
                            corrections=bound.corrections,
                        )
                        for bound in bounds
                    ],
                    clock_now=self._clock.utcnow().isoformat(),
                    log=self._log,
                    ingest_batch_id=report.batch_id,
                    code_commit=self._code_commit,
                    only_versions=[version],
                    only_pks=list(pks) if pks is not None else None,
                    on_schema_drift=table.on_schema_drift,
                    published=self._is_published(),
                    replace=False,
                )
                for view_name, sql in self._views.items():
                    conn.execute(f'DROP VIEW IF EXISTS "{view_name}"')
                    conn.execute(f'CREATE VIEW "{view_name}" AS {sql}')
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _check_registration(self, conn: sqlite3.Connection, tables: list[Table]) -> None:
        known = {
            table.name: {(src.version, src.branch) for src in table.ordered_sources()}
            for table in tables
        }
        for table_id, version_id, branch_id in conn.execute(
            "SELECT table_id, version_id, branch_id FROM versions"
        ):
            if table_id in known and (version_id, branch_id) not in known[table_id]:
                raise ValueError(
                    f"version {version_id!r} branch {branch_id!r} staged for table"
                    f" {table_id!r} but missing from registration (append-only"
                    " history: omitting a registered version is never silent)"
                )

    def load_all(self) -> None:
        """Fetch → load → transform every table, one txn, one publish."""
        with self._log.span("load", tableset=self._name):
            self._run_tables(list(self._tables.values()))

    def is_consumable(self) -> bool:
        """Consume-ready iff every known table's newest ok transform ≥ newest ingest.

        Known tables = registered tables plus any table with receipts
        (managed writes land without registration). Empty knowledge is
        never consumable: there is nothing to consume, so publishing
        must refuse loudly. A direct ``write_connection`` without a
        follow-up ``record_managed_write`` is likewise never consumable —
        enforced in-memory and durably via ``ok = 0`` marker batches
        (a second process sees the same verdict).
        """
        from eco_pipeline.rawstore import consumable

        if self._unreceipted_write:
            return False
        try:
            read_cm = self._handle.read_path(sync=False)
        except TypeError:
            read_cm = self._handle.read_path()
        with read_cm as db_path:
            if not db_path.exists():
                return False
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                marker = conn.execute(
                    "SELECT 1 FROM batches WHERE kind = 'transform' AND ok = 0"
                    " AND detail_json LIKE '%managed-unreceipted%' LIMIT 1"
                ).fetchone()
                if marker is not None:
                    return False
                receipted = {
                    r[0] for r in conn.execute("SELECT DISTINCT table_id FROM batch_tables")
                }
                known = set(self._tables) | receipted
                return bool(known) and all(consumable(conn, name) for name in known)
            finally:
                conn.close()

    def publish(self) -> None:
        """Explicit publish (production handles publish via ``write_path``)."""

    @property
    def media(self) -> Any:
        """Read side for this DB: ``serve`` / ``retry``."""
        if self._media_service is None:
            from eco_pipeline.media import MediaService

            self._media_service = MediaService(self)
        return self._media_service

    def freeze_collapse(self, version: str, allow_partial: bool = False) -> BatchReport:
        """Freeze ceremony: one package, all tables and branches, atomically.

        Validates the version is registered and fully unfrozen, then —
        unless ``allow_partial`` — aborts with the missing-PK list unless the
        newest dated zip of every live ``ZippedCSV`` source covers every
        staged ``raw.source_pk`` for its ``(table, version, branch)``; only
        then promotes the newest dated zips to the static
        ``source_packages/<version>.zip`` and removes the superseded dated
        zips locally and remotely (a copy-only pull would otherwise resurrect
        them). Flips ``versions.frozen = 1`` + ``frozen_at`` for every
        ``(table, version, branch)`` triple and writes a ``kind='freeze'``
        receipt row. ``allow_partial=True`` keeps the dated directory as the
        frozen set (explicit opt-in, never the default).
        """
        from eco_pipeline.interfaces import ZippedCSV

        bounds = [
            (table, bound)
            for table in self._tables.values()
            for bound in table.ordered_sources()
            if bound.version == version
        ]
        if not bounds:
            known = sorted(
                {src.version for table in self._tables.values() for src in table.ordered_sources()}
            )
            raise ValueError(
                f"tableset {self._name!r} freeze_collapse: unknown version {version!r}"
                f" (registered: {known})"
            )
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                conn.execute("PRAGMA busy_timeout = 5000")
                ensure_schema(conn)
                if not self._version_rows(conn, version):
                    raise ValueError(
                        f"tableset {self._name!r} freeze_collapse: version {version!r}"
                        " was never staged (nothing to freeze)"
                    )
                frozen = {
                    (table, branch)
                    for (table, branch, is_frozen) in conn.execute(
                        "SELECT table_id, branch_id, frozen FROM versions WHERE version_id = ?",
                        (version,),
                    ).fetchall()
                    if is_frozen
                }
                if frozen:
                    raise ValueError(
                        f"tableset {self._name!r} freeze_collapse: version {version!r}"
                        f" already frozen for {sorted(frozen)} (unfreeze is the audited path)"
                    )
                promoted: list[str] = []
                removed: list[str] = []
                removed_remote: list[str] = []
                if not allow_partial:
                    by_dir: dict[
                        Path,
                        list[tuple[str, str, ZippedCSV, Callable[[Mapping[str, Any]], str]]],
                    ] = {}
                    for _table, bound in bounds:
                        source = bound.source
                        if not isinstance(source, ZippedCSV) or source.zip_dir is None:
                            continue  # static sources have nothing to promote
                        dated_dir = source._base_dir() / source.zip_dir
                        by_dir.setdefault(dated_dir, []).append(
                            (_table.name, bound.branch, source, bound.pk_rule)
                        )
                    # Pass 1: resolve newest + abort-on-gap before mutating anything.
                    newest_by_dir: dict[Path, Path] = {}
                    for dated_dir, dir_bounds in by_dir.items():
                        zips = sorted(
                            [p for p in dated_dir.iterdir() if p.is_file() and p.suffix == ".zip"],
                            key=lambda p: p.name,
                        )
                        if not zips:
                            raise ValueError(
                                f"tableset {self._name!r} freeze_collapse: no dated zips"
                                f" in {dated_dir} (nothing to promote)"
                            )
                        newest = zips[-1]
                        newest_by_dir[dated_dir] = newest
                        for table_name, branch, src, pk_rule in dir_bounds:
                            staged = {
                                row[0]
                                for row in conn.execute(
                                    "SELECT source_pk FROM raw WHERE table_id = ?"
                                    " AND version_id = ? AND branch_id = ?",
                                    (table_name, version, branch),
                                ).fetchall()
                            }
                            if not staged:
                                continue
                            newest_pks = _newest_zip_pks(newest, src.csv_file, pk_rule)
                            missing = sorted(staged - newest_pks)
                            if missing:
                                preview = ", ".join(missing[:10])
                                raise ValueError(
                                    f"tableset {self._name!r} freeze_collapse:"
                                    f" {newest.name} covers only {len(newest_pks)}/{len(staged)}"
                                    f" staged PKs for {table_name!r}/{version!r}/{branch!r};"
                                    f" missing: {preview}{'...' if len(missing) > 10 else ''}"
                                    " (repair the export or pass allow_partial=True)"
                                )
                    # Pass 2: promote + remove locally and remotely.
                    for dated_dir, newest in newest_by_dir.items():
                        static = dated_dir.parent / f"{version}.zip"
                        shutil.copyfile(newest, static)
                        promoted.append(str(static))
                        dir_source = by_dir[dated_dir][0][2]
                        for stale in sorted(
                            [p for p in dated_dir.iterdir() if p.is_file() and p.suffix == ".zip"],
                            key=lambda p: p.name,
                        ):
                            _delete_local_and_remote(dir_source, stale, removed, removed_remote)
                now = self._clock.utcnow().isoformat()
                for table, bound in bounds:
                    conn.execute(
                        "INSERT INTO versions (table_id, version_id, branch_id, frozen, frozen_at)"
                        " VALUES (?, ?, ?, 1, ?)"
                        " ON CONFLICT (table_id, version_id, branch_id) DO UPDATE SET"
                        " frozen = 1, frozen_at = excluded.frozen_at",
                        (table.name, version, bound.branch, now),
                    )
                detail = {
                    "version": version,
                    "allow_partial": allow_partial,
                    "promoted": promoted,
                    "removed": removed,
                    "removed_remote": removed_remote,
                }
                batch_id = conn.execute(
                    "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
                    " detail_json) VALUES ('freeze', 1, ?, ?, ?, ?)",
                    (self._code_commit, now, now, json.dumps(detail)),
                ).lastrowid
                if batch_id is None:
                    raise RuntimeError("freeze batch INSERT produced no rowid")
                for table, _bound in bounds:
                    conn.execute(
                        "INSERT OR IGNORE INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
                        (batch_id, table.name),
                    )
                conn.commit()
                self._log.info(
                    "FREEZE_COLLAPSE",
                    f"froze {version!r} (allow_partial={allow_partial})",
                    {"tableset": self._name, **detail},
                )
                return BatchReport(
                    batch_id=batch_id,
                    kind="freeze",
                    tables_affected=sorted({table.name for table, _ in bounds}),
                )
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _version_rows(self, conn: sqlite3.Connection, version: str) -> list[tuple]:
        return conn.execute(
            "SELECT table_id, branch_id FROM versions WHERE version_id = ?", (version,)
        ).fetchall()

    def unfreeze(self, version: str, *, reason: str) -> None:
        """Audited re-open: every branch of the version, one reason.

        The reason is mandatory and lands in the run log — silent thaws
        don't exist. Re-freezing afterwards is a fresh ceremony.
        """
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("unfreeze needs a non-empty reason (audited re-open)")
        bounds = [
            (table, bound)
            for table in self._tables.values()
            for bound in table.ordered_sources()
            if bound.version == version
        ]
        if not bounds:
            known = sorted(
                {src.version for table in self._tables.values() for src in table.ordered_sources()}
            )
            raise ValueError(
                f"tableset {self._name!r} unfreeze: unknown version {version!r}"
                f" (registered: {known})"
            )
        with self._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                ensure_schema(conn)
                rows = self._version_rows(conn, version)
                if not rows:
                    raise ValueError(
                        f"tableset {self._name!r} unfreeze: version {version!r}"
                        " was never staged (nothing to re-open)"
                    )
                conn.execute(
                    "UPDATE versions SET frozen = 0, frozen_at = NULL WHERE version_id = ?",
                    (version,),
                )
                conn.commit()
                self._log.info(
                    "FREEZE_COLLAPSE",
                    f"unfroze {version!r}: {reason}",
                    {
                        "tableset": self._name,
                        "action": "unfreeze",
                        "version": version,
                        "reason": reason,
                    },
                )
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def delete_today_package(self, version: str) -> bool:
        """Delete today's dated pull; True if anything was deleted.

        Removes ``<zip_dir>/<today>.zip`` for every live ``ZippedCSV``
        bound to the version (all branches). Yesterday and earlier stay
        put; static ``zip_file`` sources are untouched.
        """
        from eco_pipeline.interfaces import ZippedCSV

        bounds = [
            bound
            for table in self._tables.values()
            for bound in table.ordered_sources()
            if bound.version == version
        ]
        if not bounds:
            known = sorted(
                {src.version for table in self._tables.values() for src in table.ordered_sources()}
            )
            raise ValueError(
                f"tableset {self._name!r} delete_today_package: unknown version {version!r}"
                f" (registered: {known})"
            )
        deleted_any = False
        removed: list[str] = []
        removed_remote: list[str] = []
        for bound in bounds:
            source = bound.source
            if not isinstance(source, ZippedCSV) or source.zip_dir is None:
                continue
            source.bind_log(self._log)
            if self._clock is not None:
                source.bind_clock(self._clock)
            today_zip = source._base_dir() / source.zip_dir / f"{source._today()}.zip"
            if today_zip.exists():
                _delete_local_and_remote(source, today_zip, removed, removed_remote)
                deleted_any = True
                self._log.info(
                    "FREEZE_COLLAPSE",
                    f"deleted today's package pull {today_zip.name}",
                    {
                        "tableset": self._name,
                        "action": "delete_today_package",
                        "version": version,
                        "branch": bound.branch,
                        "path": str(today_zip),
                        "removed_remote": removed_remote,
                    },
                )
        return deleted_any


class Table:
    """Versioned sources, explicit order, free-form mapping (concrete)."""

    def __init__(
        self,
        name: str,
        spec: list[FieldSpec],
        tableset: TableSet,
        evolve: bool = False,
        media_date_field: str | None = None,
        on_schema_drift: SchemaDriftPolicy = "fail",
    ) -> None:
        if on_schema_drift not in ("fail", "migrate", "recreate"):
            raise ValueError(f"unknown on_schema_drift {on_schema_drift!r}")
        if evolve and on_schema_drift not in ("fail", "migrate"):
            raise ValueError("evolve=True conflicts with on_schema_drift='recreate'")
        self._name = name
        self._spec = spec
        self._tableset = tableset
        self._evolve = bool(evolve) or on_schema_drift == "migrate"
        self._on_schema_drift: SchemaDriftPolicy = on_schema_drift
        self._media_date_field = media_date_field
        self._sources: list[_BoundSource] = []
        self._order: list[_BoundSource] | None = None

    @property
    def media_date_field(self) -> str | None:
        """Row field captured as ``media_index.captured_at`` (or None)."""
        return self._media_date_field

    @property
    def evolve(self) -> bool:
        """True when additive schema migration is enabled."""
        return self._evolve

    @property
    def on_schema_drift(self) -> SchemaDriftPolicy:
        """Schema-drift policy (legacy ``_evolve=True`` maps to additive migrate)."""
        if self._evolve and self._on_schema_drift == "fail":
            return "migrate"
        return self._on_schema_drift

    @property
    def name(self) -> str:
        """Table name."""
        return self._name

    @property
    def spec(self) -> list[FieldSpec]:
        """Registered field list."""
        return self._spec

    @property
    def schema(self) -> list[FieldSpec]:
        """Alias for :attr:`spec`."""
        return self._spec

    @property
    def tableset(self) -> TableSet:
        """Owning logical TableSet."""
        return self._tableset

    @property
    def database(self) -> Any:
        """Owning physical Database (when registered through one)."""
        return self._tableset.database

    @property
    def asset_id(self) -> str:
        db = self._tableset.database
        db_name = getattr(db, "name", None) or self._tableset.name
        return f"db:{db_name}/table:{self._name}"

    @property
    def kind(self) -> str:
        return "table"

    @property
    def label(self) -> str:
        return f"Table: {self._name}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        db = self._tableset.database
        path = None
        if db is not None and hasattr(db, "active_db_path"):
            path = db.active_db_path()
        location = str(path) if path is not None else f"database {self._tableset.db_id!r}"
        lines = [
            f"#### {self._name}",
            "",
            f"- **Asset ID:** `{self.asset_id}`",
            f"- **Kind:** `{self.kind}`",
            f"- **Location:** `{location}`",
            f"- **Publish to GitHub:** `{getattr(db, 'publish_to_github', False)}`",
            "",
            "| Column | Type | Nullable | PK | FK |",
            "| --- | --- | --- | --- | --- |",
        ]
        for field_spec in self._spec:
            fk = f"{field_spec.fk[0]}.{field_spec.fk[1]}" if field_spec.fk else ""
            lines.append(
                f"| {field_spec.name} | {field_spec.type} |"
                f" {'yes' if field_spec.nullable else 'no'} |"
                f" {'yes' if field_spec.pk else 'no'} | {fk} |"
            )
        return "\n".join(lines)

    def register_data_source(
        self,
        *,
        version: str,
        source: FileSource,
        pk_rule: Callable,
        map_fn: Callable,
        merge_policy: MergePolicy = "first_version_wins",
        on_error: OnError = "fail",
        on_orphan: OnOrphan = "fail",
        branch: str = "",
        hash_exclude: Sequence[str] = (),
        decoder: Callable | None = None,
        corrections: CorrectionSet | None = None,
        allow_empty: bool = False,
        frozen: bool,
    ) -> DataSource:
        """Bind one version: validated, no silent defaults.

        ``branch`` shares a ``version`` across sibling streams of one zip
        (e.g. woodland/meadow sub-forms in one survey archive): identity is
        ``(version, branch)``.
        ``corrections`` is frozen-only (audited patches/drops applied between
        raw fetch and ``map_fn``); a non-empty set on a live source fails.
        ``allow_empty=True`` opts a live source into pruning every row when
        the upstream export is empty (default: breaker raises).
        """
        if not version or not isinstance(version, str):
            raise ValueError("register_data_source needs a non-empty version string")
        if not isinstance(branch, str):
            raise ValueError("register_data_source needs a string branch")
        if not isinstance(source, FileSource):
            raise ValueError("register_data_source needs a FileSource")
        if not callable(pk_rule):
            raise ValueError("register_data_source needs a callable pk_rule")
        if not callable(map_fn):
            raise ValueError("register_data_source needs a callable map_fn")
        if merge_policy not in _VALID_MERGE:
            raise ValueError(f"unknown merge_policy {merge_policy!r}")
        if on_error not in _VALID_ON_ERROR:
            raise ValueError(f"unknown on_error {on_error!r}")
        if on_orphan not in _VALID_ON_ORPHAN:
            raise ValueError(f"unknown on_orphan {on_orphan!r}")
        if corrections is not None and not isinstance(corrections, CorrectionSet):
            raise ValueError("register_data_source corrections must be a CorrectionSet or None")
        if not frozen and corrections is not None and len(corrections) > 0:
            raise ValueError(
                "live sources must be corrected upstream at source, not via frozen code patches"
            )
        if not isinstance(allow_empty, bool):
            raise ValueError("register_data_source allow_empty must be a bool")
        if any(s.version == version and s.branch == branch for s in self._sources):
            raise ValueError(
                f"table {self._name!r} already has version {version!r} branch {branch!r}"
            )
        bound = _BoundSource(
            version=version,
            source=source,
            pk_rule=pk_rule,
            map_fn=map_fn,
            merge_policy=merge_policy,
            on_error=on_error,
            on_orphan=on_orphan,
            branch=branch,
            hash_exclude=tuple(hash_exclude),
            decoder=decoder,
            frozen=bool(frozen),
            corrections=corrections,
            allow_empty=allow_empty,
        )
        self._sources.append(bound)
        self._order = None
        return DataSource(bound, self)

    def data_source_load_order(self, *sources: Any) -> None:
        """Pin the load order: exactly the registered set, no silent subsets."""
        ordered: list[_BoundSource] = []
        for s in sources:
            if not isinstance(s, DataSource):
                raise ValueError(f"table {self._name!r} load order takes DataSources of this table")
            ordered.append(s._bound)
        if {id(b) for b in ordered} != {id(b) for b in self._sources} or len(ordered) != len(
            self._sources
        ):
            raise ValueError(
                f"table {self._name!r} load order must list every registered source exactly once"
            )
        self._order = ordered

    def ordered_sources(self) -> list[_BoundSource]:
        """Registration order unless ``data_source_load_order`` says otherwise."""
        return list(self._order) if self._order is not None else list(self._sources)

    def load_all_data_sources(self) -> None:
        """Ordered replay of this table alone (granular, no auto-sync)."""
        with self._tableset._log.span("load", tableset=self._tableset.name, table=self._name):
            self._tableset._run_tables([self])

    def transform_scoped(self, version: str, pks: Sequence[str] | None = None) -> BatchReport:
        """Dev/diagnostic upsert of one version's staged rows by target PK.

        Never deletes unmapped rows. Unknown versions and unmatched pks
        fail loudly — typos must not silently upsert nothing.
        """
        with self._tableset._log.span(
            "load", tableset=self._tableset.name, table=self._name, version=version
        ):
            return self._tableset._run_scoped(self, version, pks)


class DataSource:
    """One source's binding against one table version (concrete)."""

    def __init__(self, bound: _BoundSource, table: Table) -> None:
        self._bound = bound
        self._table = table

    @property
    def version(self) -> str:
        """Registered version string."""
        return self._bound.version

    @property
    def branch(self) -> str:
        """Registered branch string (``""`` when unbranched)."""
        return self._bound.branch

    def is_frozen(self) -> bool:
        """Registration frozen flag (freeze ceremony flips it)."""
        return self._bound.frozen

    @property
    def source(self) -> FileSource:
        """The bound file source (``load_records`` directly callable)."""
        return self._bound.source


__all__ = ["DataSource", "Table", "TableSet"]
