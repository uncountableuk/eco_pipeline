"""Per-machine SQLite step cache with automatic site/config salting."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_CACHE_DDL = """
CREATE TABLE IF NOT EXISTS step_cache (
    step_name   TEXT NOT NULL,
    cache_key   TEXT NOT NULL,
    digest      TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    meta_json   TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (step_name, cache_key)
);
"""


def _encode_item(value: Any) -> Any:
    if value is None:
        return ["none"]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, float):
        return ["float", repr(value)]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, (bytes, bytearray)):
        return ["bytes", hashlib.sha256(bytes(value)).hexdigest()]
    if isinstance(value, Path):
        data = value.read_bytes() if value.is_file() else b""
        return ["path", hashlib.sha256(data).hexdigest()]
    if isinstance(value, Mapping):
        items = sorted(
            ((str(key), _encode_item(item)) for key, item in value.items()),
            key=lambda pair: pair[0],
        )
        return ["map", [[key, encoded] for key, encoded in items]]
    if isinstance(value, (list, tuple)):
        return ["list", [_encode_item(item) for item in value]]
    if isinstance(value, (set, frozenset)):
        encoded = sorted(json.dumps(_encode_item(item), sort_keys=True) for item in value)
        return ["set", encoded]
    return ["repr", type(value).__name__, repr(value)]


class StepCache:
    """Per-step digest cache at ``<data_root>/cache/step_cache[.dev].sqlite``."""

    def __init__(
        self,
        data_root: str | Path,
        *,
        dev_mode: bool = False,
        step_name: str = "",
        salt: str = "",
        no_cache: bool = False,
        verify_output_paths: bool = True,
        clock: Any | None = None,
        log: Any | None = None,
    ) -> None:
        self.data_root = Path(data_root)
        self.dev_mode = bool(dev_mode)
        self.step_name = step_name
        self.salt = salt
        self.no_cache = bool(no_cache)
        self.verify_output_paths = bool(verify_output_paths)
        self._clock = clock
        self._log = log
        filename = "step_cache.dev.sqlite" if self.dev_mode else "step_cache.sqlite"
        self.path = self.data_root / "cache" / filename
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(_CACHE_DDL)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path))
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    @staticmethod
    def digest(*items: Any) -> str:
        """Order-sensitive SHA-256 over canonical JSON, bytes, Path files, primitives."""
        encoded = [_encode_item(item) for item in items]
        payload = json.dumps(encoded, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _scoped(self, salt: str, digest: str) -> str:
        if not salt:
            return digest
        return hashlib.sha256(f"{salt}:{digest}".encode()).hexdigest()

    def today(self) -> str:
        """Current UTC date from the bound clock (system clock when unbound)."""
        if self._clock is not None and callable(getattr(self._clock, "utcnow", None)):
            return str(self._clock.utcnow().date().isoformat())
        return datetime.now(UTC).date().isoformat()

    def _now(self) -> str:
        if self._clock is not None and callable(getattr(self._clock, "utcnow", None)):
            return str(self._clock.utcnow().isoformat())
        return datetime.now(UTC).isoformat()

    def is_fresh(
        self,
        key: str,
        digest: str,
        *,
        required_path: Path | None = None,
    ) -> bool:
        """True iff not no_cache, salted stored digest matches, and output exists."""
        if self.no_cache:
            return False
        with self._connect() as conn:
            row = conn.execute(
                "SELECT digest FROM step_cache WHERE step_name = ? AND cache_key = ?",
                (self.step_name, key),
            ).fetchone()
        if row is None or row[0] != self._scoped(self.salt, digest):
            return False
        return not (
            self.verify_output_paths
            and required_path is not None
            and not Path(required_path).exists()
        )

    def record(
        self,
        key: str,
        digest: str,
        *,
        meta: Mapping[str, Any] | None = None,
    ) -> None:
        """Atomically upsert ``(step_name, key) -> salted digest``."""
        stored = self._scoped(self.salt, digest)
        meta_json = json.dumps(dict(meta or {}), sort_keys=True, separators=(",", ":"))
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO step_cache (step_name, cache_key, digest, updated_at, meta_json)"
                " VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT (step_name, cache_key) DO UPDATE SET"
                " digest = excluded.digest, updated_at = excluded.updated_at,"
                " meta_json = excluded.meta_json",
                (self.step_name, key, stored, self._now(), meta_json),
            )
            conn.commit()

    def prune_missing_keys(self, active_keys: Iterable[str]) -> int:
        """Delete cached keys for this step not present in ``active_keys``."""
        active = set(active_keys)
        with self._connect() as conn:
            existing = {
                row[0]
                for row in conn.execute(
                    "SELECT cache_key FROM step_cache WHERE step_name = ?", (self.step_name,)
                ).fetchall()
            }
            victims = sorted(existing - active)
            for victim in victims:
                conn.execute(
                    "DELETE FROM step_cache WHERE step_name = ? AND cache_key = ?",
                    (self.step_name, victim),
                )
            conn.commit()
        return len(victims)

    def entries(self) -> list[dict[str, Any]]:
        """Return this step's cache rows (diagnostics/tests)."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT cache_key, digest, updated_at, meta_json FROM step_cache"
                " WHERE step_name = ? ORDER BY cache_key",
                (self.step_name,),
            ).fetchall()
        return [
            {"key": key, "digest": digest, "updated_at": updated, "meta": json.loads(meta)}
            for key, digest, updated, meta in rows
        ]


__all__ = ["StepCache"]
