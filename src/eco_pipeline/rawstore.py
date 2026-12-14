"""RawStore: staged raw layer (Phase 2 target).

Owns the staged-raw tables and the normative load rule. Takes an active
connection (the Pipeline owns ``write_path()``); never publishes alone.

Phase 1 ships the schema application plus the pure canonicalisation
helpers; :class:`RawStore` itself lands in Phase 2.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import BatchReport, Clock, FileSource, MergePolicy, OnError
from eco_pipeline.runlog import RunLog

INGEST_BATCH_ROWS = 5000
SCHEMA_PATH = Path(__file__).with_name("schema.sql")

_STUB = "eco#8 Phase 2: RawStore implementation"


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
    hash_exclude: Sequence[str] = field(default_factory=tuple)
    decoder: Callable[[Any], list[dict[str, Any]]] | None = None
    frozen: bool = False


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


def ensure_schema(conn: sqlite3.Connection) -> None:
    """Apply the canonical main-database DDL (``schema.sql``) idempotently."""
    ensure_schema_sql(conn, _section_sql(SCHEMA_PATH.read_text(encoding="utf-8"), "main"))


def ensure_schema_sql(conn: sqlite3.Connection, sql: str) -> None:
    """Apply the given DDL script (seam for tests; production reads the file)."""
    conn.executescript(sql)


def logical_state_hash(conn: sqlite3.Connection) -> str:
    """Canonical sorted-row hash of staged state (rebuild equivalence).

    Covers ``(table_id, version_id, source_pk, payload)`` only — ingest
    metadata (timestamps, batch ids) moves between replays and must not.
    """
    rows = conn.execute(
        "SELECT table_id, version_id, source_pk, payload FROM raw ORDER BY"
        " table_id, version_id, source_pk, raw_id"
    ).fetchall()
    canonical = json.dumps(
        [[t, v, spk, p] for (t, v, spk, p) in rows],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
        table_order: dict[str, list[str]] | None = None,
    ) -> BatchReport:
        """Stream + decode rows per the normative load rule.

        One transaction: with ``_commit`` (standalone use) this call commits
        or rolls back; with ``_commit=False`` the caller owns the outer
        transaction (tableset handoff: ingest + transform commit together).
        ``table_order`` carries full per-table registration order so ballast
        skips only *earlier-registered* versions; without it (standalone/dev
        partial loads) the call-scope order is used as the fallback.
        """
        conn = self._conn
        ensure_schema(conn)
        conn.execute("PRAGMA foreign_keys = ON")
        started = self._clock.utcnow().isoformat()
        batch_id = conn.execute(
            "INSERT INTO batches (kind, ok, started_at, finished_at) VALUES ('ingest', 1, ?, ?)",
            (started, started),
        ).lastrowid
        if batch_id is None:
            raise RuntimeError("ingest batch INSERT produced no rowid")

        inserted = updated = skipped_ballast = skipped_identical = 0
        rejected_frozen = quarantined = 0
        overwrote: list[dict] = []
        quarantined_rows: list[dict] = []
        tables: list[str] = []
        active: set[str] = set()
        scope_order: dict[str, list[str]] = {}
        for src in sources:
            scope_order.setdefault(src.table, []).append(src.version)
        scope_index: dict[str, int] = {}
        try:
            for src in sources:
                if src.table not in tables:
                    tables.append(src.table)
                order = (table_order or {}).get(src.table)
                if order is not None and src.version in order:
                    later = tuple(order[order.index(src.version) + 1 :])
                else:
                    # Standalone/dev partial load: fall back to call-scope order.
                    # TableSet always passes full registration order, so this
                    # fallback never applies on the production path.
                    scope_versions = scope_order[src.table]
                    at = scope_index.get(src.table, 0)
                    scope_index[src.table] = at + 1
                    later = tuple(scope_versions[at + 1 :])
                counts = self._load_source(src, batch_id, later)
                if counts.get("skipped_frozen") and self._log is not None:
                    self._log.info(
                        "HASH_IDENTICAL_SKIP",
                        f"already frozen: {src.table}/{src.version}",
                        {"table": src.table, "version": src.version, "reason": "already_frozen"},
                    )
                inserted += counts["inserted"]
                updated += counts["updated"]
                skipped_ballast += counts["skipped_ballast"]
                skipped_identical += counts["skipped_identical"]
                rejected_frozen += counts["rejected_frozen"]
                quarantined += counts["quarantined"]
                overwrote.extend(counts["overwrote"])
                quarantined_rows.extend(counts["quarantined_rows"])
                if counts["inserted"] or counts["updated"] or counts["quarantined"]:
                    active.add(src.table)
            mutating = inserted > 0 or updated > 0 or quarantined > 0
            if not mutating:
                conn.execute("DELETE FROM batches WHERE batch_id = ?", (batch_id,))
                batch_id = None
            else:
                for table in sorted(active):
                    conn.execute(
                        "INSERT OR IGNORE INTO batch_tables (batch_id, table_id) VALUES (?, ?)",
                        (batch_id, table),
                    )
                detail = {
                    "tables": tables,
                    "overwrote": overwrote,
                    "quarantined": quarantined,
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
        )

    @staticmethod
    def _quarantine_or_count(
        conn: sqlite3.Connection,
        batch_id: int,
        table: str,
        version: str,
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
            " AND source_pk IS ? AND payload = ? AND error_code = ?",
            (table, version, source_pk, payload, error_code),
        ).fetchone()
        if known is None:
            conn.execute(
                "INSERT INTO raw_quarantine (batch_id, table_id, version_id,"
                " source_pk, payload, error_code, error_detail, quarantined_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (batch_id, table, version, source_pk, payload, error_code, error_detail, now),
            )
        counts["quarantined"] += 1

    def _load_source(
        self, src: RawLoad, batch_id: int, later_versions: tuple[str, ...] = ()
    ) -> dict:
        conn = self._conn
        now = self._clock.utcnow().isoformat()
        frozen_row = conn.execute(
            "SELECT frozen FROM versions WHERE table_id = ? AND version_id = ?",
            (src.table, src.version),
        ).fetchone()
        if frozen_row is None:
            conn.execute(
                "INSERT INTO versions (table_id, version_id, frozen) VALUES (?, ?, 0)",
                (src.table, src.version),
            )
            frozen = 0
        else:
            frozen = frozen_row[0]

        binding = conn.execute(
            "SELECT member, hash_exclude_json, merge_policy, on_error FROM bindings"
            " WHERE table_id = ? AND version_id = ?",
            (src.table, src.version),
        ).fetchone()
        exclude_json = json.dumps(list(src.hash_exclude))
        if binding is not None and frozen == 1:
            _, stored_exclude, stored_policy, stored_on_error = binding
            if (
                stored_exclude != exclude_json
                or stored_policy != src.merge_policy
                or stored_on_error != src.on_error
            ):
                raise ValueError(
                    f"frozen contract drift on table {src.table!r} version"
                    f" {src.version!r}: bindings changed after freeze"
                )
        conn.execute(
            "INSERT INTO bindings (table_id, version_id, member, hash_exclude_json,"
            " merge_policy, on_error) VALUES (?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (table_id, version_id) DO UPDATE SET member = excluded.member,"
            " hash_exclude_json = excluded.hash_exclude_json,"
            " merge_policy = excluded.merge_policy, on_error = excluded.on_error",
            (src.table, src.version, src.member, exclude_json, src.merge_policy, src.on_error),
        )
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

        ballast_exclude: list[str] = [src.version, *later_versions]
        placeholders = ", ".join(["?"] * len(ballast_exclude))
        ballast = {
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT source_pk FROM raw WHERE table_id = ?"  # noqa: S608 - allowlisted
                f" AND version_id NOT IN ({placeholders})",
                (src.table, *ballast_exclude),
            )
        }
        seen: set[str] = set()
        pending: list[tuple] = []
        ordinal = 0

        def _flush() -> None:
            if pending:
                conn.executemany(
                    "INSERT INTO raw (table_id, version_id, source_pk, payload,"
                    " payload_hash, ingested_at, last_batch_id)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?)",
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
                        batch_id,
                        src.table,
                        src.version,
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
                    f" version {src.version!r} member {src.member!r}"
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
                        {"table": src.table, "version": src.version, "source_pk": spk},
                    )
                continue
            digest = payload_hash(record, src.hash_exclude)
            if src.merge_policy == "append_only":
                pending.append(
                    (
                        src.table,
                        src.version,
                        spk,
                        canonical_json(dict(record)),
                        digest,
                        now,
                        batch_id,
                    )
                )
                counts["inserted"] += 1
                if len(pending) >= INGEST_BATCH_ROWS:
                    _flush()
                continue
            existing = conn.execute(
                "SELECT raw_id, payload, payload_hash FROM raw WHERE table_id = ?"
                " AND version_id = ? AND source_pk = ? ORDER BY ingested_at DESC,"
                " raw_id DESC LIMIT 1",
                (src.table, src.version, spk),
            ).fetchone()
            if existing is None:
                pending.append(
                    (
                        src.table,
                        src.version,
                        spk,
                        canonical_json(dict(record)),
                        digest,
                        now,
                        batch_id,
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
                    (canonical_json(new), digest, now, batch_id, existing[0]),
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

        # Frozen-version accounting (the scope-frozen short-circuit returns
        # before streaming, so reaching here with frozen == 1 means a
        # mistaken frozen=False scope rejected every row).
        if frozen == 1 and counts["rejected_frozen"] and self._log is not None:
            self._log.warn(
                "FROZEN_WRITE_REJECTED",
                f"rejected {counts['rejected_frozen']} rows for frozen {src.table}/{src.version}",
                {
                    "table": src.table,
                    "version": src.version,
                    "rejected": counts["rejected_frozen"],
                },
            )
        elif frozen == 1 and self._log is not None:
            self._log.info(
                "HASH_IDENTICAL_SKIP",
                "already frozen",
                {"table": src.table, "version": src.version, "reason": "already_frozen"},
            )
        if src.frozen and frozen == 0:
            conn.execute(
                "UPDATE versions SET frozen = 1, frozen_at = ? WHERE table_id = ?"
                " AND version_id = ?",
                (now, src.table, src.version),
            )
        return counts


__all__ = [
    "INGEST_BATCH_ROWS",
    "RawLoad",
    "RawStore",
    "SystemClock",
    "canonical_json",
    "consumable",
    "ensure_schema",
    "ensure_schema_sql",
    "logical_state_hash",
    "payload_hash",
]
