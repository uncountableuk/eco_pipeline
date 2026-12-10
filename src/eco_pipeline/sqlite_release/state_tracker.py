"""Local sidecar state for optimistic conflict detection.

The sidecar (``.{db_id}.state.json`` next to the production database)
records the last synced/published baseline: ``base_released_on``,
``base_git_commit``, ``base_sha256_uncompressed``. ``save()`` compares
the live remote against this baseline to detect a second publisher that
landed between ``sync()`` and ``save()``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path


class _StateTracker:
    """Atomic sidecar reads and writes; all methods are static."""

    @staticmethod
    def read(state_path: Path | str) -> dict[str, str] | None:
        """Return the sidecar mapping, or None when no sidecar exists yet."""
        state_path = Path(state_path)
        if not state_path.exists():
            return None
        try:
            data = json.loads(state_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"corrupt sidecar state {state_path}: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"corrupt sidecar state {state_path}: not a mapping")
        return data

    @staticmethod
    def write(state_path: Path | str, data: dict[str, str]) -> None:
        """Persist the sidecar mapping atomically (tmp file + rename + fsync)."""
        state_path = Path(state_path)
        state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = state_path.with_name(state_path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, state_path)
