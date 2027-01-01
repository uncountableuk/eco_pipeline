"""Transform orchestrator.

Executes client-declared mappings inside the tableset's transaction:
read staged ``raw`` per version → ``map_fn`` (free-form: 1:1, filters,
fan-outs, aggregations) → media-name resolution → schema validation →
full-table replace. Registration arrives via ``tableset.register_table`` /
``table.register_data_source``.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import re
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, NoReturn

from eco_pipeline.corrections import (
    CorrectionSet,
    CorrectionTargetMissingError,
    DropRecord,
    PatchRecord,
)
from eco_pipeline.interfaces import BatchReport, FieldSpec
from eco_pipeline.runlog import RunLog

SUPPORTED_TYPES = ("int", "float", "str", "bool", "date", "datetime", "media_ref", "json")

_TYPE_SQL = {
    "int": "INTEGER",
    "float": "REAL",
    "str": "TEXT",
    "bool": "INTEGER",
    "date": "TEXT",
    "datetime": "TEXT",
    "media_ref": "INTEGER",
    "json": "TEXT",
}

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# SQL identifiers (table/column/view names) are interpolated into DDL and
# queries throughout the orchestrator: anything outside this charset fails
# fast at registration, never inside a query (see S608 notes at use sites).
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def check_spec_supported(table_id: str, spec: Sequence[FieldSpec]) -> None:
    """Fail loudly on unsupported field types."""
    if not spec:
        raise ValueError(f"table {table_id!r} registered an empty schema")
    if not _IDENTIFIER_RE.match(table_id):
        raise ValueError(
            f"table {table_id!r} must match [A-Za-z_][A-Za-z0-9_]* (SQL identifiers"
            " are interpolated; anything else fails fast here, never in a query)"
        )
    seen: set[str] = set()
    for field in spec:
        if not field.name or not isinstance(field.name, str):
            raise ValueError(f"table {table_id!r} has a field with an empty name")
        if not _IDENTIFIER_RE.match(field.name):
            raise ValueError(
                f"table {table_id!r} field {field.name!r} must match"
                " [A-Za-z_][A-Za-z0-9_]* (SQL identifiers are interpolated;"
                " anything else fails fast here, never in a query)"
            )
        if field.name in seen:
            raise ValueError(f"table {table_id!r} duplicates field {field.name!r}")
        seen.add(field.name)
        if field.type not in SUPPORTED_TYPES:
            raise ValueError(
                f"table {table_id!r} field {field.name!r} uses type {field.type!r}:"
                " not implemented yet"
            )
        if field.fk is not None:
            if field.type == "json":
                raise ValueError(
                    f"table {table_id!r} field {field.name!r}: json columns cannot"
                    " declare fk (foreign keys reference scalar PKs)"
                )
            for part in field.fk:
                if not isinstance(part, str) or not _IDENTIFIER_RE.match(part):
                    raise ValueError(
                        f"table {table_id!r} field {field.name!r} declares fk"
                        f" {field.fk!r}: table and column must match"
                        " [A-Za-z_][A-Za-z0-9_]*"
                    )


def ddl_for_table(table_id: str, spec: Sequence[FieldSpec]) -> str:
    """Standard-table DDL: column types, nullability, PK, media FKs.

    Logical ``fk`` declarations stay out of the DDL (no SQLite ``REFERENCES``
    enforcement): orphan rows must survive to the transform, where
    ``on_orphan`` (fail/quarantine/drop) dispositions them explicitly.
    A hard database FK would raise ``IntegrityError`` before the policy
    could run.
    """
    columns: list[str] = []
    for field in spec:
        parts = [f'"{field.name}"', _TYPE_SQL[field.type]]
        if not field.nullable or field.pk:
            parts.append("NOT NULL")
        if field.type == "media_ref":
            parts.append('REFERENCES "media_index" ("media_id")')
        columns.append(" ".join(parts))
    pks = [f'"{field.name}"' for field in spec if field.pk]
    if pks:
        columns.append(f"PRIMARY KEY ({', '.join(pks)})")
    return f'CREATE TABLE "{table_id}" ({", ".join(columns)})'


def _live_signature(conn: sqlite3.Connection, table_id: str) -> tuple | None:
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table_id,)
    ).fetchone()
    if not exists:
        return None
    columns = {
        row[1]: (row[2].upper(), bool(row[3]), row[5] > 0)
        for row in conn.execute(f'PRAGMA table_info ("{table_id}")')
    }
    fks = {
        (row[2], row[3], row[4]) for row in conn.execute(f'PRAGMA foreign_key_list ("{table_id}")')
    }
    return (columns, fks)


def _spec_signature(table_id: str, spec: Sequence[FieldSpec]) -> tuple:
    columns = {}
    fks = set()
    for field in spec:
        columns[field.name] = (_TYPE_SQL[field.type], not field.nullable or field.pk, field.pk)
        if field.type == "media_ref":
            fks.add(("media_index", field.name, "media_id"))
    return (columns, fks)


def ensure_standard_table(
    conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]
) -> None:
    """Create the standard table, or fail loudly on schema drift."""
    live = _live_signature(conn, table_id)
    if live is None:
        conn.execute(ddl_for_table(table_id, spec))
        return
    if live != _spec_signature(table_id, spec):
        raise ValueError(
            f"table {table_id!r} schema drift: registered spec differs from the live"
            " table (set on_schema_drift='migrate' or 'recreate' to opt in)"
        )


def migrate_standard_table(
    conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]
) -> dict[str, Any]:
    """Atomic additive-only schema swap via ``<table>__new``.

    Creates the new shape, copies common columns, drops the old table and
    renames — all inside the caller's transaction. Returns a detail dict
    (``migrated`` False when the live table already matches). Dropped or
    altered columns refuse loudly: migration is additive-only, data is
    never silently lost or coerced.
    """
    live = _live_signature(conn, table_id)
    if live is None:
        conn.execute(ddl_for_table(table_id, spec))
        return {"migrated": False, "added": [], "reason": "created"}
    if live == _spec_signature(table_id, spec):
        return {"migrated": False, "added": [], "reason": "already_current"}
    live_columns, _live_fks = live
    want_columns, _want_fks = _spec_signature(table_id, spec)
    live_names = set(live_columns)
    want_names = {field.name for field in spec}
    dropped = sorted(live_names - want_names)
    if dropped:
        raise ValueError(
            f"table {table_id!r} migration refuses to drop columns {dropped}:"
            " additive evolution only"
        )
    altered = sorted(
        name for name in live_names & want_names if live_columns[name] != want_columns[name]
    )
    if altered:
        raise ValueError(
            f"table {table_id!r} migration refuses to alter columns {altered}:"
            " additive evolution only (additive renames: add the new column,"
            " backfill, then drop in a later issue)"
        )
    added = sorted(want_names - live_names)
    if not added:  # pragma: no cover - signatures differ only by columns here
        raise ValueError(
            f"table {table_id!r} schema drift is not column-additive:"
            f" {sorted(live_names)} != {sorted(want_names)}"
        )
    staging = f"{table_id}__new"
    conn.execute(ddl_for_table(staging, spec))
    common = ", ".join(f'"{name}"' for name in sorted(live_names & want_names))
    conn.execute(
        f'INSERT INTO "{staging}" ({common}) SELECT {common} FROM "{table_id}"'  # noqa: S608 - allowlisted
    )
    conn.execute(f'DROP TABLE "{table_id}"')
    conn.execute(f'ALTER TABLE "{staging}" RENAME TO "{table_id}"')
    return {"migrated": True, "added": added, "reason": "columns_added"}


def recreate_standard_table(
    conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]
) -> dict[str, Any]:
    """Drop and recreate a disposable standard table on schema drift."""
    live = _live_signature(conn, table_id)
    if live is None:
        conn.execute(ddl_for_table(table_id, spec))
        return {"recreated": False, "reason": "created"}
    if live == _spec_signature(table_id, spec):
        return {"recreated": False, "reason": "already_current"}
    conn.execute(f'DROP TABLE "{table_id}"')
    conn.execute(ddl_for_table(table_id, spec))
    return {"recreated": True, "reason": "schema_drift_drop_recreate"}


def apply_schema_policy(
    conn: sqlite3.Connection,
    table_id: str,
    spec: Sequence[FieldSpec],
    policy: str,
    *,
    published: bool = False,
) -> dict[str, Any]:
    """Ensure a standard table according to one explicit schema-drift policy."""
    if policy not in ("fail", "migrate", "recreate"):
        raise ValueError(f"unknown on_schema_drift {policy!r}")
    if policy == "recreate":
        if published:
            raise ValueError(
                f"table {table_id!r} on_schema_drift='recreate' is refused for a published"
                " database (use 'fail' or additive 'migrate')"
            )
        return recreate_standard_table(conn, table_id, spec)
    if policy == "migrate":
        return migrate_standard_table(conn, table_id, spec)
    ensure_standard_table(conn, table_id, spec)
    return {"migrated": False}


def record_schema_change(
    conn: sqlite3.Connection,
    table_id: str,
    change: Mapping[str, Any],
    *,
    clock_now: str,
    log: Any,
    code_commit: str | None,
) -> None:
    """Log a migration/recreate and write its ``migration`` batch receipt."""
    if not (change.get("migrated") or change.get("recreated")):
        return
    action = "migrated" if change.get("migrated") else "recreated"
    detail = {"table": table_id, **dict(change)}
    warn = getattr(log, "warn", None)
    if callable(warn):
        warn(
            "SCHEMA_MIGRATION",
            f"table {table_id!r} {action}: {change.get('added', change.get('reason'))}",
            detail,
        )
    migration_id = conn.execute(
        "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
        " detail_json) VALUES ('migration', 1, ?, ?, ?, ?)",
        (code_commit, clock_now, clock_now, json.dumps(detail)),
    ).lastrowid
    if migration_id is None:
        raise RuntimeError("migration batch INSERT produced no rowid")
    conn.execute(
        "INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
        (migration_id, table_id),
    )


def _allocate_media(conn: sqlite3.Connection, name: str, captured_at: str | None = None) -> int:
    row = conn.execute("SELECT media_id FROM media_index WHERE name = ?", (name,)).fetchone()
    if row is not None:
        return int(row[0])
    cursor = conn.execute(
        "INSERT INTO media_index (name, status, captured_at) VALUES (?, 'pending', ?)",
        (name, captured_at),
    )
    media_id = cursor.lastrowid
    if media_id is None:
        raise RuntimeError("media_index INSERT produced no rowid")
    return media_id


def _media_captured_at(value: Any) -> str | None:
    """Normalise a row's media date field to an ISO date, or None when unknown.

    Accepts dates, datetimes, and ISO strings (date or datetime); anything
    else (including blanks) means unknown — the caller treats unknown as
    fresh, never as skippable.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return date.fromisoformat(text).isoformat()
        except ValueError:
            pass
        try:
            return datetime.fromisoformat(text).date().isoformat()
        except ValueError:
            return None
    return None


def _validate_value(
    field: FieldSpec,
    value: Any,
    *,
    table_id: str,
    version: str,
    ordinal: int,
    label: str,
    frozen_passthrough: bool = False,
) -> Any:
    where = f"table {table_id!r} version {version!r} {label}"
    if value is None:
        if field.pk or not field.nullable:
            raise ValueError(f"{where}: field {field.name!r} is not nullable")
        return None
    if frozen_passthrough and isinstance(value, (str, int, float, bool)):
        # Frozen history must load legacy-faithfully: try normal validation
        # first so valid values normalise identically on frozen and live
        # sources (UTC datetimes, canonical JSON); only genuinely
        # unparseable values (free-text percentages, "someday") ride through
        # verbatim. Live sources never take this path — their bad values
        # quarantine (on_error='quarantine') or fail loudly (default).
        try:
            return _validate_value(
                field,
                value,
                table_id=table_id,
                version=version,
                ordinal=ordinal,
                label=label,
                frozen_passthrough=False,
            )
        except ValueError:
            return value
    kind = field.type
    if kind == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{where}: field {field.name!r} wants int, got {value!r}")
        return value
    if kind == "float":
        if isinstance(value, bool):
            raise ValueError(f"{where}: field {field.name!r} wants float, got {value!r}")
        if isinstance(value, int):
            return float(value)
        if not isinstance(value, float) or not math.isfinite(value):
            raise ValueError(f"{where}: field {field.name!r} wants finite float")
        return value
    if kind == "str":
        if not isinstance(value, str):
            raise ValueError(f"{where}: field {field.name!r} wants str, got {value!r}")
        return value
    if kind == "bool":
        if not isinstance(value, bool):
            raise ValueError(f"{where}: field {field.name!r} wants bool, got {value!r}")
        return int(value)
    if kind == "date":
        if isinstance(value, datetime):
            raise ValueError(f"{where}: field {field.name!r} wants date, not datetime")
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, str) and _DATE_RE.match(value):
            try:
                return date.fromisoformat(value).isoformat()
            except ValueError:
                pass
        raise ValueError(f"{where}: field {field.name!r} wants ISO YYYY-MM-DD date")
    if kind == "datetime":
        if isinstance(value, datetime):
            if value.tzinfo is None:
                raise ValueError(f"{where}: field {field.name!r} wants tz-aware datetime")
            return value.astimezone(UTC).isoformat()
        if isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(value)
            except ValueError:
                parsed = None
            if parsed is not None:
                if parsed.tzinfo is None:
                    raise ValueError(f"{where}: field {field.name!r} wants tz-aware datetime")
                return parsed.astimezone(UTC).isoformat()
        raise ValueError(f"{where}: field {field.name!r} wants ISO-8601 tz-aware datetime")
    if kind == "media_ref":
        if isinstance(value, str) and not value.strip():
            value = None
        if value is None:
            if field.pk or not field.nullable:
                raise ValueError(f"{where}: field {field.name!r} is not nullable")
            return None
        if not isinstance(value, str):
            raise ValueError(f"{where}: field {field.name!r} wants a filename, got {value!r}")
        return value
    if kind == "json":
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                raise ValueError(
                    f"{where}: field {field.name!r} wants JSON text, got unparsable string"
                ) from None
        # JSON-native values ride as canonical text (bool passes via int —
        # unlike the int/float field guards, which reject bool to catch
        # unconverted flags, JSON has native true/false).
        if not isinstance(value, (dict, list, tuple, str, int, float)):
            raise ValueError(f"{where}: field {field.name!r} wants JSON, got {value!r}")
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
        )
    raise ValueError(f"{where}: unsupported field type {kind!r}")


def _fail(log: RunLog, code: str, message: str) -> NoReturn:
    """Emit the failure code (``log.error`` raises) — the line after never runs."""
    log.error(code, message)
    raise AssertionError(f"unreachable: {code}")  # pragma: no cover - log.error raises


def _call_map_fn(
    map_fn: Callable[..., Any], rows: list[dict[str, Any]], emit: Callable[..., Any]
) -> Any:
    try:
        params = list(inspect.signature(map_fn).parameters.values())
    except (TypeError, ValueError):
        params = []
    if len(params) >= 2:
        return map_fn(rows, emit)
    return map_fn(rows)


def _norm_for_compare(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return value
    return value


def _normalise_row_for_compare(row: Mapping[str, Any]) -> str:
    normalised = {key: _norm_for_compare(value) for key, value in row.items()}
    return json.dumps(
        normalised,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


def _iter_map_outputs(
    outputs: Any,
    *,
    table_id: str,
    version: str,
    log: RunLog,
) -> Iterator[Any]:
    """Consume a list/iterator/chunked map_fn result one row at a time."""
    if isinstance(outputs, (str, bytes, bytearray, Mapping)):
        _fail(
            log,
            "TRANSFORM_MAPPING_MISSING",
            f"map_fn for table {table_id!r} version {version!r} must return a list"
            " or iterator of row dicts",
        )
    try:
        iterator = iter(outputs)
    except TypeError:
        _fail(
            log,
            "TRANSFORM_MAPPING_MISSING",
            f"map_fn for table {table_id!r} version {version!r} must return a list"
            " or iterator of row dicts",
        )
    while True:
        try:
            item = next(iterator)
        except StopIteration:
            return
        except Exception as exc:
            _fail(
                log,
                "TRANSFORM_MAPPING_MISSING",
                f"map_fn failed for table {table_id!r} version {version!r}: {exc}",
            )
        if isinstance(item, Mapping):
            yield item
        elif isinstance(item, (list, tuple)):
            yield from item
        else:
            yield item


def _normalise_for_compare(rows: Sequence[Mapping[str, Any]]) -> str:
    return "[" + ",".join(_normalise_row_for_compare(row) for row in rows) + "]"


def rows_digest(rows: Iterable[Mapping[str, Any]]) -> str:
    """Streaming SHA-256 over the canonical row-array JSON representation."""
    digest = hashlib.sha256()
    digest.update(b"[")
    first = True
    for row in rows:
        if not first:
            digest.update(b",")
        first = False
        digest.update(_normalise_row_for_compare(row).encode("utf-8"))
    digest.update(b"]")
    return digest.hexdigest()


def iter_standard_rows(
    conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]
) -> Iterator[dict[str, Any]]:
    """Yield current standard rows as spec-ordered dicts without materialising."""
    names = [field.name for field in spec]
    cols = ", ".join(f'"{name}"' for name in names)
    cursor = conn.execute(
        f'SELECT {cols} FROM "{table_id}" ORDER BY rowid'  # noqa: S608 - allowlisted
    )
    for row in cursor:
        yield dict(zip(names, row, strict=True))


def read_standard_rows(
    conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]
) -> list[dict]:
    """Current standard rows as spec-ordered dicts (comparison baseline)."""
    return list(iter_standard_rows(conn, table_id, spec))


def _resolve_quarantine_batch(
    conn: sqlite3.Connection, table_id: str, ingest_batch_id: int | None
) -> int:
    if ingest_batch_id is not None:
        return ingest_batch_id
    row = conn.execute(
        "SELECT MAX(bt.batch_id) FROM batch_tables bt JOIN batches b"
        " ON b.batch_id = bt.batch_id"
        " WHERE bt.table_id = ? AND b.kind = 'ingest' AND b.ok = 1",
        (table_id,),
    ).fetchone()
    if row is None or row[0] is None:
        raise ValueError(
            f"cannot quarantine transform rows for table {table_id!r}: no ingest batch"
        )
    return int(row[0])


class _ProposedRows:
    """SQLite temp-table staging for validated rows (bounded Python memory)."""

    def __init__(self, conn: sqlite3.Connection, table_id: str, spec: Sequence[FieldSpec]) -> None:
        self.conn = conn
        self.table_id = table_id
        self.spec = list(spec)
        self.count = 0
        conn.execute('DROP TABLE IF EXISTS temp."_eco_proposed_rows"')
        cols = ", ".join(f'"{field.name}"' for field in self.spec)
        conn.execute(
            'CREATE TEMP TABLE "_eco_proposed_rows"'
            f' ("__seq" INTEGER PRIMARY KEY AUTOINCREMENT, {cols})'
        )

    def append(self, row: Mapping[str, Any]) -> None:
        names = [field.name for field in self.spec]
        cols = ", ".join(f'"{name}"' for name in names)
        marks = ", ".join(["?"] * len(names))
        self.conn.execute(
            f'INSERT INTO temp."_eco_proposed_rows" ({cols}) VALUES ({marks})',  # noqa: S608 - allowlisted
            [row[name] for name in names],
        )
        self.count += 1

    def __len__(self) -> int:
        return self.count

    def __iter__(self) -> Iterator[dict[str, Any]]:
        names = [field.name for field in self.spec]
        cols = ", ".join(f'"{name}"' for name in names)
        cursor = self.conn.execute(
            f'SELECT {cols} FROM temp."_eco_proposed_rows" ORDER BY "__seq"'  # noqa: S608 - allowlisted
        )
        for row in cursor:
            yield dict(zip(names, row, strict=True))

    def close(self) -> None:
        self.conn.execute('DROP TABLE IF EXISTS temp."_eco_proposed_rows"')


@dataclass(frozen=True)
class _VersionPlan:
    version: str
    map_fn: Callable[..., list[dict[str, Any]]]
    on_error: str
    merge_policy: str
    on_orphan: str = "fail"
    branch: str = ""
    frozen: bool = False
    corrections: CorrectionSet | None = None


def run_table_transform(
    conn: sqlite3.Connection,
    *,
    table_id: str,
    spec: Sequence[FieldSpec],
    plans: Sequence[_VersionPlan],
    clock_now: str,
    log: RunLog,
    ingest_batch_id: int | None,
    code_commit: str | None = None,
    on_schema_drift: str = "fail",
    published: bool = False,
    only_versions: Sequence[str] | None = None,
    only_pks: Sequence[str] | None = None,
    replace: bool = True,
    media_date_field: str | None = None,
) -> BatchReport:
    """Full-table transform: map every version, validate, replace, receipt.

    Writes a ``transform`` receipt when this run reconciled a newer ingest
    (``ingest_batch_id`` covers the table) or the rows changed; pure no-ops
    skip with ``batch_id=None``. Per-source ``on_error='quarantine'`` ALSO
    applies here: bad values quarantine with payload +
    error while valid rows proceed; ``'fail'`` (default) fails the run.
    ``latest_version_wins`` sources skip ``source_pk``s superseded by a
    later version; ``append_only`` stages every row (history preserved) and
    duplicate target PKs fail loudly — the mapping is expected to aggregate.
    Parent links declared via ``FieldSpec.fk`` are enforced per plan
    ``on_orphan``: ``fail`` (default) fails the run, ``quarantine`` trips
    the trap path, ``drop`` skips with an ``ORPHAN_ROW_DROPPED`` summary.
    NULL FK values carry no parent link and always pass.
    With ``on_schema_drift='migrate'`` an additive spec drift swaps the
    table via ``<table>__new`` plus a ``migration`` receipt; ``'fail'``
    (default) raises loudly instead.
    ``only_versions``/``only_pks`` scope the staged input (dev/diagnostic
    use); with ``replace=False`` the result upserts by target PK instead
    of replacing the table — unmapped rows are never deleted.
    """
    existed_before = _live_signature(conn, table_id) is not None
    migration = apply_schema_policy(conn, table_id, spec, on_schema_drift, published=published)
    record_schema_change(
        conn,
        table_id,
        migration,
        clock_now=clock_now,
        log=log,
        code_commit=code_commit,
    )
    field_by_name = {field.name: field for field in spec}
    fk_checks: list[tuple[str, str, str]] = [
        (field.name, field.fk[0], field.fk[1]) for field in spec if field.fk is not None
    ]
    for _child, parent_table, _parent_col in fk_checks:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (parent_table,),
        ).fetchone()
        if exists is None:
            raise ValueError(
                f"table {table_id!r} declares fk to unknown parent table"
                f" {parent_table!r}: register the parent table first"
            )

    def _emit(code: str, level: str, message: str, data: dict | None = None) -> None:
        writer = {"INFO": log.info, "WARN": log.warn, "ERROR": log.error}[level]
        writer(code, message, data or {})

    proposed = _ProposedRows(conn, table_id, spec)
    quarantined = 0
    dropped_orphans = 0
    corrections_applied = 0
    pk_fields = [field.name for field in spec if field.pk]
    seen_target_pks: set[tuple] = set()
    staged_by_version: dict[tuple[str, str], list[tuple[str, str]]] = {}
    wanted_versions = set(only_versions) if only_versions is not None else None
    if wanted_versions is not None:
        unknown_versions = wanted_versions - {plan.version for plan in plans}
        if unknown_versions:
            raise ValueError(
                f"table {table_id!r} scoped transform: unknown versions {sorted(unknown_versions)}"
            )
    for plan in plans:
        if wanted_versions is not None and plan.version not in wanted_versions:
            continue
        staged_by_version[(plan.version, plan.branch)] = [
            (spk, payload)
            for (spk, payload) in conn.execute(
                "SELECT source_pk, payload FROM raw WHERE table_id = ? AND version_id = ?"
                " AND branch_id = ? ORDER BY raw_id",
                (table_id, plan.version, plan.branch),
            ).fetchall()
        ]
    for plan_index, plan in enumerate(plans):
        if wanted_versions is not None and plan.version not in wanted_versions:
            continue
        version, map_fn, on_error = plan.version, plan.map_fn, plan.on_error
        on_orphan = plan.on_orphan
        branch = plan.branch
        staged = staged_by_version[(version, branch)]
        raw_slice_pks = {spk for (spk, _payload) in staged}
        declared_corrections: list[PatchRecord | DropRecord] = (
            list(plan.corrections.items) if plan.corrections is not None else []
        )
        if declared_corrections:
            missing = sorted(
                {
                    item.source_pk
                    for item in declared_corrections
                    if item.source_pk not in raw_slice_pks
                }
            )
            if missing:
                raise CorrectionTargetMissingError(table_id, version, missing)
        if only_pks is not None:
            wanted_pks = set(only_pks)
            matched = {spk for (spk, _payload) in staged} & wanted_pks
            unmatched = sorted(wanted_pks - matched)
            if unmatched:
                raise ValueError(
                    f"table {table_id!r} version {version!r} scoped transform:"
                    f" source_pks not staged: {unmatched}"
                )
            staged = [(spk, payload) for (spk, payload) in staged if spk in wanted_pks]
        # A row is superseded when a LATER version claims it under
        # latest_version_wins (that claim is authoritative regardless of
        # this version's own policy). first_version_wins relies on ingest
        # ballast; append_only keeps history in raw, so neither suppresses.
        # Branches are independent streams: only the same branch supersedes.
        superseded: set[str] = set()
        for later in plans[plan_index + 1 :]:
            if later.branch == branch and later.merge_policy == "latest_version_wins":
                superseded.update(
                    spk for (spk, _) in staged_by_version[(later.version, later.branch)]
                )
        staged = [(spk, payload) for (spk, payload) in staged if spk not in superseded]
        staged_by_spk = {spk: payload for (spk, payload) in staged}
        corrections_by_pk: dict[str, list[PatchRecord | DropRecord]] = {}
        for item in declared_corrections:
            corrections_by_pk.setdefault(item.source_pk, []).append(item)
        plan_correction_actions = 0
        inputs: list[dict[str, Any]] = []
        for staged_spk, payload in staged:
            raw_row = json.loads(payload)
            dropped = False
            for action in corrections_by_pk.get(staged_spk, ()):
                if isinstance(action, PatchRecord):
                    unknown_keys = sorted(key for key in action.patches if key not in raw_row)
                    if unknown_keys and not action.allow_new_keys:
                        raise ValueError(
                            f"table {table_id!r} version {version!r} source_pk {staged_spk!r}:"
                            f" correction patch unknown raw keys {unknown_keys}"
                            " (set allow_new_keys=True to add new keys)"
                        )
                    for key, value in action.patches.items():
                        raw_row[key] = value
                    action_name = "patch"
                else:
                    dropped = True
                    action_name = "drop"
                log.info(
                    "RECORD_CORRECTION_APPLIED",
                    f"correction {action_name} applied to {table_id}/{version}"
                    f" source_pk {staged_spk!r}: {action.reason}",
                    {
                        "table": table_id,
                        "version": version,
                        "source_pk": staged_spk,
                        "action": action_name,
                        "reason": action.reason,
                    },
                )
                plan_correction_actions += 1
            if dropped:
                continue
            raw_row["__source_pk__"] = staged_spk
            inputs.append(raw_row)
        corrections_applied += plan_correction_actions
        passed_pks: set[str] = set()
        failed_pks: set[str] = set()

        def _trap(
            index: int,
            spk: str | None,
            message: str,
            offender: Any,
            *,
            _by_spk: dict[str, str] = staged_by_spk,
            _version: str = version,
            _branch: str = branch,
            _failed_pks: set[str] = failed_pks,
        ) -> None:
            """Quarantine one mapped row (trap (c)); the caller skips it.

            Attribution is strictly spk-keyed: only a surviving ``spk``
            resolves to its staged payload. When ``map_fn`` dropped
            ``__source_pk__`` (``spk is None``) — or minted a synthetic spk
            with no staged row — output ordinals carry no correspondence to
            staged rows (filter/fan-out), so the offender itself is
            serialised instead of misattributing ``_staged[index]``.
            """
            nonlocal quarantined
            if spk is not None:
                _failed_pks.add(spk)
            if spk is not None and spk in _by_spk:
                payload = _by_spk[spk]
                offender_spk: str | None = spk
            else:
                payload = json.dumps(
                    offender,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    default=str,
                )
                offender_spk = spk
            known = conn.execute(
                "SELECT 1 FROM raw_quarantine WHERE table_id = ? AND version_id = ?"
                " AND branch_id = ? AND source_pk IS ? AND payload = ? AND error_code = ?",
                (table_id, _version, _branch, offender_spk, payload, "TRANSFORM_VALIDATION_FAILED"),
            ).fetchone()
            if known is None:
                batch = _resolve_quarantine_batch(conn, table_id, ingest_batch_id)
                conn.execute(
                    "INSERT INTO raw_quarantine (batch_id, table_id, version_id, branch_id,"
                    " source_pk, payload, error_code, error_detail, quarantined_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        batch,
                        table_id,
                        _version,
                        _branch,
                        offender_spk,
                        payload,
                        "TRANSFORM_VALIDATION_FAILED",
                        message,
                        clock_now,
                    ),
                )
            quarantined += 1

        try:
            outputs = _call_map_fn(map_fn, inputs, _emit)
        except Exception as exc:
            _fail(
                log,
                "TRANSFORM_MAPPING_MISSING",
                f"map_fn failed for table {table_id!r} version {version!r}: {exc}",
            )
        for index, out in enumerate(
            _iter_map_outputs(outputs, table_id=table_id, version=version, log=log)
        ):
            if not isinstance(out, dict):
                message = (
                    f"table {table_id!r} version {version!r} ordinal {index}:"
                    " mapped row is not a dict"
                )
                if on_error == "quarantine":
                    _trap(index, None, message, out)
                    continue
                _fail(log, "TRANSFORM_VALIDATION_FAILED", message)
            spk = out.pop("__source_pk__", None)
            if not isinstance(spk, str):
                spk = None
            label = f"ordinal {index}" if spk is None else f"ordinal {index} (source_pk {spk!r})"
            unknown = [k for k in out if k not in field_by_name]
            if unknown:
                message = (
                    f"table {table_id!r} version {version!r} {label}: unknown columns {unknown}"
                )
                if on_error == "quarantine":
                    _trap(index, spk, message, out)
                    continue
                _fail(log, "TRANSFORM_VALIDATION_FAILED", message)
            row: dict[str, Any] = {}
            try:
                for field in spec:
                    row[field.name] = _validate_value(
                        field,
                        out.get(field.name),
                        table_id=table_id,
                        version=version,
                        ordinal=index,
                        label=label,
                        frozen_passthrough=plan.frozen,
                    )
            except ValueError as exc:
                if on_error == "quarantine":
                    _trap(index, spk, str(exc), out)
                    continue
                _fail(log, "TRANSFORM_VALIDATION_FAILED", str(exc))
            orphan_message: str | None = None
            for child_field, parent_table, parent_col in fk_checks:
                parent_value = row[child_field]
                if parent_value is None:
                    continue
                found = conn.execute(
                    f'SELECT 1 FROM "{parent_table}" WHERE "{parent_col}" = ?'  # noqa: S608 - allowlisted
                    " LIMIT 1",
                    (parent_value,),
                ).fetchone()
                if found is None:
                    orphan_message = (
                        f"table {table_id!r} version {version!r} {label}: orphan"
                        f" {child_field}={parent_value!r} (no"
                        f" {parent_table}.{parent_col} row)"
                    )
                    break
            if orphan_message is not None:
                if on_orphan == "quarantine":
                    _trap(index, spk, orphan_message, out)
                    continue
                if on_orphan == "drop":
                    dropped_orphans += 1
                    continue
                _fail(log, "TRANSFORM_VALIDATION_FAILED", orphan_message)
            if pk_fields:
                target_key = tuple(row[name] for name in pk_fields)
                if target_key in seen_target_pks:
                    message = (
                        f"table {table_id!r} version {version!r} {label}:"
                        f" duplicate target primary key {target_key!r}"
                    )
                    if on_error == "quarantine":
                        _trap(index, spk, message, out)
                        continue
                    _fail(log, "TRANSFORM_VALIDATION_FAILED", message)
                seen_target_pks.add(target_key)
            if spk is not None:
                passed_pks.add(spk)
            for field in spec:
                value = row[field.name]
                if field.type == "media_ref" and isinstance(value, str):
                    if not value.strip():
                        row[field.name] = None
                        continue
                    captured = (
                        _media_captured_at(row.get(media_date_field))
                        if media_date_field is not None
                        else None
                    )
                    row[field.name] = _allocate_media(conn, value, captured)
            proposed.append(row)

        # Prune stale TRANSFORM_VALIDATION_FAILED quarantine rows for this
        # slice: keys no longer in raw (upstream deletion) or keys that
        # passed validation on this run are resolved and leave the queue.
        stale_rows = conn.execute(
            "SELECT quarantine_id, source_pk FROM raw_quarantine"
            " WHERE table_id = ? AND version_id = ? AND branch_id = ?"
            " AND error_code = 'TRANSFORM_VALIDATION_FAILED' AND source_pk IS NOT NULL",
            (table_id, version, branch),
        ).fetchall()
        stale_ids = [
            quarantine_id
            for (quarantine_id, spk) in stale_rows
            if spk not in raw_slice_pks or (spk in passed_pks and spk not in failed_pks)
        ]
        if stale_ids:
            conn.executemany(
                "DELETE FROM raw_quarantine WHERE quarantine_id = ?",
                [(quarantine_id,) for quarantine_id in stale_ids],
            )

    if quarantined:
        log.warn(
            "QUARANTINE_ROW",
            f"{quarantined} transform rows quarantined",
            {"table": table_id, "quarantined": quarantined, "batch_id": ingest_batch_id},
        )
    if dropped_orphans:
        log.info(
            "ORPHAN_ROW_DROPPED",
            f"{dropped_orphans} orphan rows dropped",
            {"table": table_id, "dropped": dropped_orphans},
        )

    if not replace:
        result = _write_upsert(
            conn,
            table_id=table_id,
            spec=spec,
            pk_fields=pk_fields,
            proposed=proposed,
            clock_now=clock_now,
            log=log,
            code_commit=code_commit,
            only_versions=only_versions,
            only_pks=only_pks,
            corrections=corrections_applied,
        )
        proposed.close()
        return result

    columns = ", ".join(f'"{field.name}"' for field in spec)
    placeholders = ", ".join(["?"] * len(spec))
    reconciled = (
        ingest_batch_id is not None
        and conn.execute(
            "SELECT 1 FROM batch_tables WHERE batch_id = ? AND table_id = ?",
            (ingest_batch_id, table_id),
        ).fetchone()
        is not None
    )
    if (
        not reconciled
        and existed_before
        and rows_digest(proposed) == rows_digest(iter_standard_rows(conn, table_id, spec))
    ):
        proposed.close()
        return BatchReport(batch_id=None, kind="transform", tables_affected=[table_id])

    conn.execute(f'DELETE FROM "{table_id}"')  # noqa: S608 - allowlisted table
    insert_sql = f'INSERT INTO "{table_id}" ({columns}) VALUES ({placeholders})'  # noqa: S608 - allowlisted
    conn.executemany(
        insert_sql,
        ([row[field.name] for field in spec] for row in proposed),
    )
    batch_id = conn.execute(
        "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
        " detail_json) VALUES ('transform', 1, ?, ?, ?, ?)",
        (
            code_commit,
            clock_now,
            clock_now,
            json.dumps({"reconciled_ingest": reconciled, "corrections": corrections_applied}),
        ),
    ).lastrowid
    if batch_id is None:
        raise RuntimeError("transform batch INSERT produced no rowid")
    conn.execute(
        "INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)", (batch_id, table_id)
    )
    inserted_count = len(proposed)
    proposed.close()
    return BatchReport(
        batch_id=batch_id,
        kind="transform",
        tables_affected=[table_id],
        inserted=inserted_count,
    )


def _write_upsert(
    conn: sqlite3.Connection,
    *,
    table_id: str,
    spec: Sequence[FieldSpec],
    pk_fields: list[str],
    proposed: _ProposedRows,
    clock_now: str,
    log: RunLog,
    code_commit: str | None,
    only_versions: Sequence[str] | None,
    only_pks: Sequence[str] | None,
    corrections: int = 0,
) -> BatchReport:
    """Scoped write: update-or-insert by target PK, never delete unmapped rows.

    Pure no-ops (nothing proposed) skip with ``batch_id=None``; any upsert
    writes a ``transform`` receipt with the scope in its detail.
    """
    if len(proposed) == 0:
        return BatchReport(batch_id=None, kind="transform", tables_affected=[table_id])
    if not pk_fields:
        raise ValueError(
            f"table {table_id!r} scoped transform needs a primary key:"
            " upsert has no identity without one"
        )
    columns = [field.name for field in spec]
    non_pk = [name for name in columns if name not in pk_fields]
    pk_cols = ", ".join(f'"{name}"' for name in pk_fields)
    select_sql = f'SELECT {pk_cols} FROM "{table_id}"'  # noqa: S608 - allowlisted
    existing = {tuple(row) for row in conn.execute(select_sql).fetchall()}
    updated = inserted = 0
    for row in proposed:
        key = tuple(row[name] for name in pk_fields)
        values = [row[name] for name in columns]
        if key in existing:
            if non_pk:
                assignments = ", ".join(f'"{name}" = ?' for name in non_pk)
                where = " AND ".join(f'"{name}" = ?' for name in pk_fields)
                update_sql = f'UPDATE "{table_id}" SET {assignments} WHERE {where}'  # noqa: S608 - allowlisted
                conn.execute(
                    update_sql,
                    [row[name] for name in non_pk] + [row[name] for name in pk_fields],
                )
            updated += 1
        else:
            placeholders = ", ".join(["?"] * len(columns))
            cols = ", ".join(f'"{name}"' for name in columns)
            conn.execute(
                f'INSERT INTO "{table_id}" ({cols}) VALUES ({placeholders})',  # noqa: S608 - allowlisted
                values,
            )
            existing.add(key)
            inserted += 1
    detail = {
        "scoped": True,
        "versions": sorted(only_versions) if only_versions is not None else None,
        "pks": list(only_pks) if only_pks is not None else None,
        "inserted": inserted,
        "updated": updated,
        "corrections": corrections,
    }
    batch_id = conn.execute(
        "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
        " detail_json) VALUES ('transform', 1, ?, ?, ?, ?)",
        (code_commit, clock_now, clock_now, json.dumps(detail)),
    ).lastrowid
    if batch_id is None:
        raise RuntimeError("scoped transform batch INSERT produced no rowid")
    conn.execute(
        "INSERT INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
        (batch_id, table_id),
    )
    log.info(
        "TRANSFORM_SCOPED",
        f"scoped transform {table_id!r}: {inserted} inserted, {updated} updated",
        {"table": table_id, **detail},
    )
    return BatchReport(
        batch_id=batch_id,
        kind="transform",
        tables_affected=[table_id],
        inserted=inserted,
        updated=updated,
    )


__all__ = [
    "SUPPORTED_TYPES",
    "apply_schema_policy",
    "check_spec_supported",
    "ddl_for_table",
    "ensure_standard_table",
    "iter_standard_rows",
    "read_standard_rows",
    "record_schema_change",
    "recreate_standard_table",
    "rows_digest",
    "run_table_transform",
]
