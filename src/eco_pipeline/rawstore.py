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
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import FileSource, MergePolicy, OnError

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
    merge_policy: MergePolicy = "first_version_wins"
    on_error: OnError = "fail"
    hash_exclude: Sequence[str] = field(default_factory=tuple)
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


def logical_state_hash(conn) -> str:
    """Canonical sorted-row hash of staged state (rebuild equivalence)."""
    raise NotImplementedError(_STUB)


def consumable(conn, table_id: str) -> bool:
    """Predicate: newest ok transform batch >= newest ingest batch."""
    raise NotImplementedError(_STUB)


class RawStore:
    """Staged-raw loader over an active connection."""

    def __init__(self, conn, *, clock=None, log=None) -> None:
        raise NotImplementedError(_STUB)

    def load(self, sources: Sequence[RawLoad], batch_detail: dict | None = None):
        """Stream + decode rows per the normative load rule."""
        raise NotImplementedError(_STUB)


__all__ = [
    "INGEST_BATCH_ROWS",
    "RawLoad",
    "RawStore",
    "canonical_json",
    "consumable",
    "ensure_schema",
    "ensure_schema_sql",
    "logical_state_hash",
    "payload_hash",
]
