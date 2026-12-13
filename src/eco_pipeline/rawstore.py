"""RawStore: staged raw layer (Phase 2 target).

Owns the staged-raw tables and the normative load rule. Takes an active
connection (the Pipeline owns ``write_path()``); never publishes alone.

Harness stub: every entry point raises until Phase 2 lands.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from eco_pipeline.interfaces import FileSource, MergePolicy, OnError

INGEST_BATCH_ROWS = 5000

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
    raise NotImplementedError(_STUB)


def payload_hash(payload: Mapping[str, Any], hash_exclude: Sequence[str] = ()) -> str:
    """SHA-256 hex over the canonical payload minus excluded keys."""
    raise NotImplementedError(_STUB)


def ensure_schema(conn) -> None:
    """Apply the canonical DDL (``schema.sql``) idempotently."""
    raise NotImplementedError(_STUB)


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
    "logical_state_hash",
    "payload_hash",
]
