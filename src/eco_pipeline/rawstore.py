"""RawStore: staged raw layer.

Owns the staged-raw tables and the normative load rule. Takes an active
connection (the Pipeline owns ``write_path()``); never publishes alone.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import (
    BatchReport,
    Clock,
    FileSource,
    MergePolicy,
    OnError,
    OnOrphan,
)
from eco_pipeline.runlog import RunLog

INGEST_BATCH_ROWS = 5000
SCHEMA_PATH = Path(__file__).with_name("schema.sql")
_SEEN_PKS_BIND_LIMIT = 900


class EmptyLiveSourceError(RuntimeError):
    """Circuit breaker: an empty live export would wipe an existing slice."""


@dataclass(frozen=True)
class RawLoad:
    """One version's ingest binding (map_fn lives with the orchestrator)."""

    table: str
    version: str
    source: FileSource
    pk_rule: Callable[[Mapping[str, Any]], str]
    member: str = ""
    merge_policy: MergePolicy = "first_version_wins"
    on_error: OnError = "fail"
    on_orphan: OnOrphan = "fail"
    branch: str = ""
    hash_exclude: Sequence[str] = field(default_factory=tuple)
    decoder: Callable[[Any], list[dict[str, Any]]] | None = None
    frozen: bool = False
    allow_empty: bool = False


def canonical_json(payload: Mapping[str, Any]) -> str:
    """Canonical JSON: sorted keys, compact separators, UTF-8."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_hash(payload: Mapping[str, Any], hash_exclude: Sequence[str] = ()) -> str:
    """SHA-256 hex over the canonical payload minus excluded keys.

    Excluded keys are stored verbatim in ``bindings`` but omitted from the
    hash only. Unknown exclude names fail loudly — silently widening
    identity would make re-ingest a no-op detector lie.
    """
    unknown = [name for name in hash_exclude if name not in payload]
    if unknown:
        raise ValueError(f"hash_exclude names not in payload: {sorted(unknown)}")
    excluded = set(hash_exclude)
    filtered = {key: value for key, value in payload.items() if key not in excluded}
    return hashlib.sha256(canonical_json(filtered).encode("utf-8")).hexdigest()


def _section_sql(text: str, name: str) -> str:
    marker = f"-- -- section: {name} --"
    parts = text.split(marker)
    if len(parts) != 2:
        raise ValueError(f"schema.sql must contain exactly one {marker!r} marker")
    head, tail = parts
    if name == "main":
        # Everything before the archive marker.
        stop = tail.split("-- -- section: archive --")[0]
        return head + stop
    return tail


_REQUIRED_SCHEMA_OBJECTS = (
    "versions",
    "bindings",
    "batches",
    "batch_tables",
    "raw",
    "raw_quarantine",
    "media_placeholders",
    "media_index",
    "trg_raw_no_insert_frozen",
    "trg_raw_no_update_frozen",
    "trg_raw_no_delete_frozen",
)


@lru_cache(maxsize=1)
def _main_schema_sql() -> str:
    return _section_sql(SCHEMA_PATH.read_text(encoding="utf-8"), "main")


def _schema_present(conn: sqlite3.Connection) -> bool:
    placeholders = ", ".join(["?"] * len(_REQUIRED_SCHEMA_OBJECTS))
    rows = conn.execute(
        f"SELECT name FROM sqlite_master WHERE name IN ({placeholders})",  # noqa: S608 - allowlisted
        _REQUIRED_SCHEMA_OBJECTS,
    ).fetchall()
    return len({row[0] for row in rows}) == len(_REQUIRED_SCHEMA_OBJECTS)


def ensure_schema(conn: sqlite3.Connection) -> None:
    """Apply the canonical main-database DDL (``schema.sql``) idempotently.

    On an already-initialized database this is a fast, non-committing check:
    ``executescript`` implicitly commits, so it must not run inside a caller's
    open transaction.
    """
    if _schema_present(conn):
        _migrate_media_index(conn)
        return
    ensure_schema_sql(conn, _main_schema_sql())
    _migrate_media_index(conn)


def _migrate_media_index(conn: sqlite3.Connection) -> None:
    """Additive migration: ``captured_at`` on pre-existing ``media_index`` tables.

    Fresh databases get the column from the DDL; staged databases created
    before it keep working, with ``captured_at`` NULL (treated as fresh)
    until rows are re-allocated.
    """
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'media_index'"
    ).fetchone()
    if not exists:
        return
    cols = {row[1] for row in conn.execute("PRAGMA table_info(media_index)").fetchall()}
    if "captured_at" not in cols:
        conn.execute("ALTER TABLE media_index ADD COLUMN captured_at TEXT")


def ensure_schema_sql(conn: sqlite3.Connection, sql: str) -> None:
    """Apply the given DDL script (seam for tests; production reads the file)."""
    conn.executescript(sql)


def logical_state_hash(conn: sqlite3.Connection) -> str:
    """Canonical sorted-row hash of staged state (rebuild equivalence).

    Covers ``(table_id, version_id, branch_id, source_pk, payload)`` only —
    ingest metadata (timestamps, batch ids) moves between replays and must not.
    """
    rows = conn.execute(
        "SELECT table_id, version_id, branch_id, source_pk, payload FROM raw ORDER BY"
        " table_id, version_id, branch_id, source_pk, raw_id"
    ).fetchall()
    canonical = json.dumps(
        [[t, v, b, spk, p] for (t, v, b, spk, p) in rows],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# Tables whose rows are bookkeeping, never content: excluded from the
# snapshot-gating content hash (a receipts-only run must not mint snapshots).
_CONTENT_EXCLUDE_TABLES = frozenset({"batches", "batch_tables"})

# Volatile or derived columns excluded per table (autoincrement keys renumber
# on replay; timestamps move; digests duplicate their payloads).
_CONTENT_EXCLUDE_COLUMNS: dict[str, frozenset[str]] = {
    "raw": frozenset({"raw_id", "payload_hash", "ingested_at", "last_batch_id"}),
    "raw_quarantine": frozenset({"quarantine_id", "batch_id", "quarantined_at"}),
    "media_index": frozenset({"media_id", "last_attempt_at"}),
    "media_placeholders": frozenset({"blob"}),
}


def default_content_hash(db_path: str | Path) -> str:
    """Canonical content hash for snapshot gating (engine tables only, no client names).

    Covers every user and engine data table with deterministic
    (sorted-column, sorted-row) dumps, excluding receipt tables and volatile
    columns. A run that only writes receipts therefore hashes identically
    and takes no new dated snapshot.
    """
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        tables = sorted(
            r[0]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            if not r[0].startswith("sqlite_") and r[0] not in _CONTENT_EXCLUDE_TABLES
        )
        parts = []
        for table in tables:
            cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()]
            keep = [c for c in cols if c not in _CONTENT_EXCLUDE_COLUMNS.get(table, ())]
            if not keep:
                parts.append(table)
                continue
            order = ", ".join(f'"{c}"' for c in keep)
            rows = conn.execute(
                f'SELECT {order} FROM "{table}" ORDER BY {order}'  # noqa: S608 - allowlisted table/columns from sqlite_master
            ).fetchall()
            parts.append(
                table
                + ":"
                + json.dumps(
                    rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
                )
            )
        return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()
    finally:
        conn.close()


def default_can_publish(db_path: str | Path) -> bool:
    """False while an ok=0 managed-unreceipted marker row is present (defer publish).

    Publishing a database whose managed write has no receipt would expose a
    state the consumable predicate rejects; deferring lets the follow-up
    ``record_managed_write`` publish once. Fails open (fresh DBs without a
    ``batches`` table must still publish).
    """
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except sqlite3.Error:
        return True
    if conn is None:  # pragma: no cover - connect either returns or raises
        return True
    try:
        row = conn.execute(
            "SELECT 1 FROM batches WHERE kind = 'transform' AND ok = 0"
            " AND detail_json LIKE '%managed-unreceipted%' LIMIT 1"
        ).fetchone()
        return row is None
    except sqlite3.Error:
        return True
    finally:
        conn.close()


def consumable(conn: sqlite3.Connection, table_id: str) -> bool:
    """Predicate: newest ok ``transform`` batch >= newest ``ingest`` batch.

    Scoped per table through ``batch_tables``; media-only receipts (no
    ``batch_tables`` rows) never satisfy it.
    """
    transform_max = conn.execute(
        "SELECT MAX(bt.batch_id) FROM batch_tables bt JOIN batches b"
        " ON b.batch_id = bt.batch_id"
        " WHERE bt.table_id = ? AND b.kind = 'transform' AND b.ok = 1",
        (table_id,),
    ).fetchone()[0]
    if transform_max is None:
        return False
    ingest_max = conn.execute(
        "SELECT MAX(bt.batch_id) FROM batch_tables bt JOIN batches b"
        " ON b.batch_id = bt.batch_id"
        " WHERE bt.table_id = ? AND b.kind = 'ingest' AND b.ok = 1",
        (table_id,),
    ).fetchone()[0]
    return ingest_max is None or transform_max >= ingest_max


class SystemClock:
    """Production clock: tz-aware UTC, never naive."""

    def utcnow(self) -> datetime:
        return datetime.now(UTC)


def _validate_pk(table: str, version: str, raw: Any, ordinal: int) -> str:
    text = raw if isinstance(raw, str) else ""
    if not isinstance(raw, str) or not text.strip():
        raise ValueError(
            f"null source_pk in table {table!r} version {version!r} (input row {ordinal})"
        )
    return text


def _prune_unseen_raw(
    conn: sqlite3.Connection, table: str, version: str, branch: str, seen: set[str]
) -> list[str]:
    """Delete live-slice raw rows whose source_pk was not seen upstream.

    Returns the deleted source_pks in sorted order. Large ``seen`` sets are
    staged in a transaction-scoped TEMP table so SQLite's bind-parameter
    limit is never hit.
    """
    slice_sql = "FROM raw WHERE table_id = ? AND version_id = ? AND branch_id = ?"
    params = (table, version, branch)
    deleted_pks: list[str]
    if not seen:
        deleted_pks = [
            row[0]
            for row in conn.execute(
                f"SELECT source_pk {slice_sql} ORDER BY source_pk",
                params,
            ).fetchall()
        ]
        if deleted_pks:
            conn.execute(f"DELETE {slice_sql}", params)
        return deleted_pks
    if len(seen) > _SEEN_PKS_BIND_LIMIT:
        conn.execute("DROP TABLE IF EXISTS temp._seen_pks")
        conn.execute("CREATE TEMP TABLE _seen_pks (spk TEXT PRIMARY KEY)")
        try:
            conn.executemany(
                "INSERT OR IGNORE INTO _seen_pks (spk) VALUES (?)",
                [(pk,) for pk in sorted(seen)],
            )
            select_sql = (
                f"SELECT source_pk {slice_sql}"  # noqa: S608 - allowlisted
                " AND source_pk NOT IN (SELECT spk FROM _seen_pks) ORDER BY source_pk"
            )
            deleted_pks = [row[0] for row in conn.execute(select_sql, params).fetchall()]
            if deleted_pks:
                conn.execute(
                    f"DELETE {slice_sql}"  # noqa: S608 - allowlisted
                    " AND source_pk NOT IN (SELECT spk FROM _seen_pks)",
                    params,
                )
        finally:
            conn.execute("DROP TABLE IF EXISTS temp._seen_pks")
        return deleted_pks
    seen_sorted = sorted(seen)
    placeholders = ", ".join(["?"] * len(seen_sorted))
    not_in = f"source_pk NOT IN ({placeholders})"
    deleted_pks = [
        row[0]
        for row in conn.execute(
            f"SELECT source_pk {slice_sql} AND {not_in} ORDER BY source_pk",
            (*params, *seen_sorted),
        ).fetchall()
    ]
    if deleted_pks:
        conn.execute(
            f"DELETE {slice_sql} AND {not_in}",
            (*params, *seen_sorted),
        )
    return deleted_pks


class RawStore:
    """Staged-raw loader over an active connection (normative load rule)."""

    def __init__(
        self, conn: sqlite3.Connection, *, clock: Clock | None = None, log: RunLog | None = None
    ) -> None:
        self._conn = conn
        self._clock = clock or SystemClock()
        self._log = log

    def load(
        self,
        sources: Sequence[RawLoad],
        batch_detail: dict | None = None,
        _commit: bool = True,
        table_order: dict[str, list[tuple[str, str]]] | None = None,
    ) -> BatchReport:
        """Stream + decode rows per the normative load rule.

        One transaction: with ``_commit`` (standalone use) this call commits
        or rolls back; with ``_commit=False`` the caller owns the outer
        transaction (tableset handoff: ingest + transform commit together).
        ``table_order`` carries full per-table registration order as
        ``(version, branch)`` pairs so ballast skips only *earlier-registered*
        versions of the same branch; without it (standalone/dev partial
        loads) the call-scope order is used as the fallback.
        """
        conn = self._conn
        ensure_schema(conn)
        conn.execute("PRAGMA foreign_keys = ON")
        started = self._clock.utcnow().isoformat()
        batch_id: int | None = None

        def _ensure_batch() -> int:
            """Create the ingest receipt row on first mutation (idle runs write nothing)."""
            nonlocal batch_id
            if batch_id is None:
                batch_id = conn.execute(
                    "INSERT INTO batches (kind, ok, started_at, finished_at)"
                    " VALUES ('ingest', 1, ?, ?)",
                    (started, started),
                ).lastrowid
                if batch_id is None:
                    raise RuntimeError("ingest batch INSERT produced no rowid")
            return batch_id

        inserted = updated = skipped_ballast = skipped_identical = 0
        rejected_frozen = quarantined = deleted = 0
        deleted_pks: list[str] = []
        overwrote: list[dict] = []
        quarantined_rows: list[dict] = []
        tables: list[str] = []
        active: set[str] = set()
        scope_order: dict[str, list[tuple[str, str]]] = {}
        for src in sources:
            scope_order.setdefault(src.table, []).append((src.version, src.branch))
        scope_index: dict[str, int] = {}
        try:
            for src in sources:
                if src.table not in tables:
                    tables.append(src.table)
                order = (table_order or {}).get(src.table)
                if order is not None and (src.version, src.branch) in order:
                    later = tuple(
                        ver
                        for (ver, br) in order[order.index((src.version, src.branch)) + 1 :]
                        if br == src.branch
                    )
                else:
                    # Standalone/dev partial load: fall back to call-scope order.
                    # TableSet always passes full registration order, so this
                    # fallback never applies on the production path.
                    scope_versions = scope_order[src.table]
                    at = scope_index.get(src.table, 0)
                    scope_index[src.table] = at + 1
                    later = tuple(ver for (ver, br) in scope_versions[at + 1 :] if br == src.branch)
                counts = self._load_source(src, _ensure_batch, later)
                if counts.get("skipped_frozen") and self._log is not None:
                    self._log.info(
                        "HASH_IDENTICAL_SKIP",
                        f"already frozen: {src.table}/{src.version}/{src.branch or '-'}",
                        {
                            "table": src.table,
                            "version": src.version,
                            "branch": src.branch,
                            "reason": "already_frozen",
                        },
                    )
                inserted += counts["inserted"]
                updated += counts["updated"]
                skipped_ballast += counts["skipped_ballast"]
                skipped_identical += counts["skipped_identical"]
                rejected_frozen += counts["rejected_frozen"]
                quarantined += counts["quarantined"]
                deleted += counts["deleted"]
                deleted_pks.extend(counts["deleted_pks"])
                overwrote.extend(counts["overwrote"])
                quarantined_rows.extend(counts["quarantined_rows"])
                if (
                    counts["inserted"]
                    or counts["updated"]
                    or counts["quarantined"]
                    or counts["deleted"]
                ):
                    active.add(src.table)
            mutating = inserted > 0 or updated > 0 or quarantined > 0 or deleted > 0
            if mutating:
                batch_id = _ensure_batch()
                for table in sorted(active):
                    conn.execute(
                        "INSERT OR IGNORE INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
                        (batch_id, table),
                    )
                detail = {
                    "tables": tables,
                    "overwrote": overwrote,
                    "quarantined": quarantined,
                    "deleted": deleted,
                    "deleted_pks": deleted_pks,
                }
                if batch_detail:
                    detail.update(batch_detail)
                conn.execute(
                    "UPDATE batches SET finished_at = ?, detail_json = ? WHERE batch_id = ?",
                    (self._clock.utcnow().isoformat(), json.dumps(detail), batch_id),
                )
            if _commit:
                conn.commit()
        except Exception:
            if _commit:
                conn.rollback()
            raise

        if self._log is not None and quarantined:
            self._log.warn(
                "QUARANTINE_ROW",
                f"{quarantined} rows quarantined",
                {"quarantined": quarantined, "batch_id": batch_id},
            )
        return BatchReport(
            batch_id=batch_id,
            kind="ingest",
            tables_affected=tables,
            inserted=inserted,
            updated=updated,
            skipped_ballast=skipped_ballast,
            skipped_identical=skipped_identical,
            rejected_frozen=rejected_frozen,
            deleted=deleted,
        )

    @staticmethod
    def _quarantine_or_count(
        conn: sqlite3.Connection,
        batch_id: int,
        table: str,
        version: str,
        branch: str,
        source_pk: str | None,
        payload: str,
        error_code: str,
        error_detail: str,
        now: str,
        counts: dict,
    ) -> None:
        """Quarantine once per distinct defect; re-runs count but don't duplicate.

        The quarantine table is a triage queue: the first run records the
        offending payload, later runs re-count it (still excluded) without
        growing the store.
        """
        known = conn.execute(
            "SELECT 1 FROM raw_quarantine WHERE table_id = ? AND version_id = ?"
            " AND branch_id = ? AND source_pk IS ? AND payload = ? AND error_code = ?",
            (table, version, branch, source_pk, payload, error_code),
        ).fetchone()
        if known is None:
            conn.execute(
                "INSERT INTO raw_quarantine (batch_id, table_id, version_id, branch_id,"
                " source_pk, payload, error_code, error_detail, quarantined_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    batch_id,
                    table,
                    version,
                    branch,
                    source_pk,
                    payload,
                    error_code,
                    error_detail,
                    now,
                ),
            )
        counts["quarantined"] += 1

    def _load_source(
        self, src: RawLoad, get_batch_id: Callable[[], int], later_versions: tuple[str, ...] = ()
    ) -> dict:
        conn = self._conn
        now = self._clock.utcnow().isoformat()
        frozen_row = conn.execute(
            "SELECT frozen FROM versions WHERE table_id = ? AND version_id = ? AND branch_id = ?",
            (src.table, src.version, src.branch),
        ).fetchone()
        if frozen_row is None:
            conn.execute(
                "INSERT INTO versions (table_id, version_id, branch_id, frozen)"
                " VALUES (?, ?, ?, 0)",
                (src.table, src.version, src.branch),
            )
            frozen = 0
        else:
            frozen = frozen_row[0]

        binding = conn.execute(
            "SELECT member, hash_exclude_json, merge_policy, on_error, on_orphan FROM bindings"
            " WHERE table_id = ? AND version_id = ? AND branch_id = ?",
            (src.table, src.version, src.branch),
        ).fetchone()
        exclude_json = json.dumps(list(src.hash_exclude))
        if binding is not None and frozen == 1:
            _, stored_exclude, stored_policy, stored_on_error, stored_on_orphan = binding
            if (
                stored_exclude != exclude_json
                or stored_policy != src.merge_policy
                or stored_on_error != src.on_error
                or stored_on_orphan != src.on_orphan
            ):
                raise ValueError(
                    f"frozen contract drift on table {src.table!r} version"
                    f" {src.version!r} branch {src.branch!r}: bindings changed after freeze"
                )
        if binding is None:
            conn.execute(
                "INSERT INTO bindings (table_id, version_id, branch_id, member, hash_exclude_json,"
                " merge_policy, on_error, on_orphan) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    src.table,
                    src.version,
                    src.branch,
                    src.member,
                    exclude_json,
                    src.merge_policy,
                    src.on_error,
                    src.on_orphan,
                ),
            )
        elif (
            binding[0] != src.member
            or binding[1] != exclude_json
            or binding[2] != src.merge_policy
            or binding[3] != src.on_error
            or binding[4] != src.on_orphan
        ):
            conn.execute(
                "UPDATE bindings SET member = ?, hash_exclude_json = ?,"
                " merge_policy = ?, on_error = ?, on_orphan = ?"
                " WHERE table_id = ? AND version_id = ? AND branch_id = ?",
                (
                    src.member,
                    exclude_json,
                    src.merge_policy,
                    src.on_error,
                    src.on_orphan,
                    src.table,
                    src.version,
                    src.branch,
                ),
            )
        # Identical re-registration writes nothing: idle runs stay byte-identical.
        counts: dict[str, Any] = {
            "inserted": 0,
            "updated": 0,
            "skipped_ballast": 0,
            "skipped_identical": 0,
            "rejected_frozen": 0,
            "quarantined": 0,
            "skipped_frozen": False,
            "overwrote": [],
            "quarantined_rows": [],
            "deleted": 0,
            "deleted_pks": [],
        }
        if frozen == 1 and src.frozen:
            # Already-frozen package under a frozen scope: skip
            # load_records() entirely — no unzip, no row streaming, and no
            # ensure_fresh()/fetch_new() (a DB-frozen version must never hit
            # the live API, even under fetch_rule="one_per_day" with a
            # zip_dir). Row-level rejected_frozen counting stays for the
            # mistaken frozen=False scope below.
            counts["skipped_frozen"] = True
            return counts

        live_mirror = frozen == 0 and not src.frozen and src.merge_policy != "append_only"
        if live_mirror:
            # Clear prior ingest-stage quarantine for this slice before
            # streaming so resolved/deleted null-PK defects clear themselves;
            # genuinely bad rows in the new stream re-quarantine below.
            conn.execute(
                "DELETE FROM raw_quarantine WHERE table_id = ? AND version_id = ?"
                " AND branch_id = ? AND error_code != 'TRANSFORM_VALIDATION_FAILED'",
                (src.table, src.version, src.branch),
            )

        ballast_exclude: list[str] = [src.version, *later_versions]
        placeholders = ", ".join(["?"] * len(ballast_exclude))
        ballast = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT source_pk FROM raw WHERE table_id = ?"  # noqa: S608 - allowlisted
                " AND branch_id = ?"
                f" AND version_id NOT IN ({placeholders})",
                (src.table, src.branch, *ballast_exclude),
            )
        }
        seen: set[str] = set()
        pending: list[tuple] = []
        ordinal = 0

        def _flush() -> None:
            if pending:
                conn.executemany(
                    "INSERT INTO raw (table_id, version_id, branch_id, source_pk, payload,"
                    " payload_hash, ingested_at, last_batch_id)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    pending,
                )
                pending.clear()

        stream = src.source.load_records()
        if src.decoder is not None:
            decoded: list[dict] = []
            for item in stream:
                if isinstance(item, Mapping):
                    decoded.append(dict(item))
                else:
                    decoded.extend(src.decoder(item))
            stream = iter(decoded)

        for record in stream:
            ordinal += 1
            spk = src.pk_rule(record)  # rule exceptions propagate unwrapped (loud)
            if not isinstance(spk, str) or not spk.strip():
                if src.on_error == "quarantine":
                    payload = canonical_json(dict(record))
                    self._quarantine_or_count(
                        conn,
                        get_batch_id(),
                        src.table,
                        src.version,
                        src.branch,
                        None,
                        payload,
                        "null source_pk",
                        f"input row {ordinal}: null, empty or whitespace source_pk",
                        now,
                        counts,
                    )
                    counts["quarantined_rows"].append({"ordinal": ordinal})
                    continue
                _validate_pk(src.table, src.version, spk, ordinal)
            if spk in seen:
                _flush()
                raise ValueError(
                    f"duplicate source_pk {spk!r} in table {src.table!r}"
                    f" version {src.version!r} branch {src.branch!r} member {src.member!r}"
                )
            seen.add(spk)
            if frozen == 1:
                counts["rejected_frozen"] += 1
                continue
            if src.merge_policy == "first_version_wins" and spk in ballast:
                counts["skipped_ballast"] += 1
                if self._log is not None:
                    self._log.info(
                        "BALLAST_SKIP",
                        f"ballast skip {spk!r}",
                        {
                            "table": src.table,
                            "version": src.version,
                            "branch": src.branch,
                            "source_pk": spk,
                        },
                    )
                continue
            digest = payload_hash(record, src.hash_exclude)
            if src.merge_policy == "append_only":
                pending.append(
                    (
                        src.table,
                        src.version,
                        src.branch,
                        spk,
                        canonical_json(dict(record)),
                        digest,
                        now,
                        get_batch_id(),
                    )
                )
                counts["inserted"] += 1
                if len(pending) >= INGEST_BATCH_ROWS:
                    _flush()
                continue
            existing = conn.execute(
                "SELECT raw_id, payload, payload_hash FROM raw WHERE table_id = ?"
                " AND version_id = ? AND branch_id = ? AND source_pk = ?"
                " ORDER BY ingested_at DESC, raw_id DESC LIMIT 1",
                (src.table, src.version, src.branch, spk),
            ).fetchone()
            if existing is None:
                pending.append(
                    (
                        src.table,
                        src.version,
                        src.branch,
                        spk,
                        canonical_json(dict(record)),
                        digest,
                        now,
                        get_batch_id(),
                    )
                )
                counts["inserted"] += 1
                if len(pending) >= INGEST_BATCH_ROWS:
                    _flush()
            elif existing[2] == digest:
                counts["skipped_identical"] += 1
            else:
                old = json.loads(existing[1])
                new = dict(record)
                changed = sorted(
                    [k for k in new if old.get(k) != new[k]] + [k for k in old if k not in new]
                )
                conn.execute(
                    "UPDATE raw SET payload = ?, payload_hash = ?, ingested_at = ?,"
                    " last_batch_id = ? WHERE raw_id = ?",
                    (canonical_json(new), digest, now, get_batch_id(), existing[0]),
                )
                counts["updated"] += 1
                counts["overwrote"].append(
                    {
                        "table": src.table,
                        "version": src.version,
                        "source_pk": spk,
                        "changed_fields": changed,
                    }
                )
        _flush()

        if live_mirror:
            existing = int(
                conn.execute(
                    "SELECT COUNT(*) FROM raw WHERE table_id = ? AND version_id = ?"
                    " AND branch_id = ?",
                    (src.table, src.version, src.branch),
                ).fetchone()[0]
            )
            if ordinal == 0 and existing > 0 and not src.allow_empty:
                raise EmptyLiveSourceError(
                    f"empty live source for {src.table}/{src.version}/{src.branch or '-'}:"
                    f" {existing} existing rows would be pruned (pass allow_empty=True"
                    " to prune intentionally)"
                )
            pruned = _prune_unseen_raw(conn, src.table, src.version, src.branch, seen)
            counts["deleted"] = len(pruned)
            counts["deleted_pks"] = pruned
            if pruned and self._log is not None:
                self._log.info(
                    "RAW_MIRROR_PRUNED",
                    f"pruned {len(pruned)} deleted records from"
                    f" {src.table}/{src.version}/{src.branch or '-'}",
                    {
                        "table": src.table,
                        "version": src.version,
                        "branch": src.branch,
                        "deleted": len(pruned),
                        "deleted_pks": pruned,
                    },
                )

        # Frozen-version accounting (the scope-frozen short-circuit returns
        # before streaming, so reaching here with frozen == 1 means a
        # mistaken frozen=False scope rejected every row).
        if frozen == 1 and counts["rejected_frozen"] and self._log is not None:
            self._log.warn(
                "FROZEN_WRITE_REJECTED",
                f"rejected {counts['rejected_frozen']} rows for frozen"
                f" {src.table}/{src.version}/{src.branch or '-'}",
                {
                    "table": src.table,
                    "version": src.version,
                    "branch": src.branch,
                    "rejected": counts["rejected_frozen"],
                },
            )
        elif frozen == 1 and self._log is not None:
            self._log.info(
                "HASH_IDENTICAL_SKIP",
                "already frozen",
                {
                    "table": src.table,
                    "version": src.version,
                    "branch": src.branch,
                    "reason": "already_frozen",
                },
            )
        if src.frozen and frozen == 0:
            conn.execute(
                "UPDATE versions SET frozen = 1, frozen_at = ? WHERE table_id = ?"
                " AND version_id = ? AND branch_id = ?",
                (now, src.table, src.version, src.branch),
            )
        return counts


__all__ = [
    "INGEST_BATCH_ROWS",
    "EmptyLiveSourceError",
    "RawLoad",
    "RawStore",
    "SystemClock",
    "canonical_json",
    "consumable",
    "default_can_publish",
    "default_content_hash",
    "ensure_schema",
    "ensure_schema_sql",
    "logical_state_hash",
    "payload_hash",
]
