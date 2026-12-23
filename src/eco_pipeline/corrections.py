"""Audited frozen-record corrections (W2-1).

Frozen archives stay verbatim and immutable in ``raw``; occasional
data-entry errors are corrected between raw fetch and ``map_fn`` through
declared, reason-bearing records. Live sources are corrected upstream at
source instead, so registering a non-empty correction set on a live source
fails loudly.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


class CorrectionTargetMissingError(ValueError):
    """A correction targets a ``source_pk`` absent from the staged slice."""

    def __init__(self, table_id: str, version: str, missing: Sequence[str]) -> None:
        self.table_id = table_id
        self.version = version
        self.missing = tuple(missing)
        super().__init__(
            f"table {table_id!r} version {version!r} corrections target missing"
            f" source_pks: {list(self.missing)}"
        )


@dataclass(frozen=True)
class PatchRecord:
    """Overlay raw header corrections onto one frozen record before mapping.

    ``reason`` is a mandatory human audit explanation. Patches may only
    overwrite raw keys that already exist unless ``allow_new_keys=True``.
    """

    source_pk: str
    patches: dict[str, Any]
    reason: str
    allow_new_keys: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.source_pk, str) or not self.source_pk.strip():
            raise ValueError("PatchRecord needs a non-empty source_pk")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValueError("PatchRecord needs a non-empty reason")
        if not isinstance(self.patches, Mapping):
            raise ValueError("PatchRecord.patches must be a mapping")
        object.__setattr__(self, "patches", dict(self.patches))


@dataclass(frozen=True)
class DropRecord:
    """Omit one frozen record from ``map_fn`` inputs (raw stays untouched)."""

    source_pk: str
    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.source_pk, str) or not self.source_pk.strip():
            raise ValueError("DropRecord needs a non-empty source_pk")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValueError("DropRecord needs a non-empty reason")


class CorrectionSet:
    """Immutable ordered collection of patch/drop correction records."""

    def __init__(self, items: Sequence[PatchRecord | DropRecord] = ()) -> None:
        validated: list[PatchRecord | DropRecord] = []
        for item in items:
            if not isinstance(item, (PatchRecord, DropRecord)):
                raise TypeError("CorrectionSet items must be PatchRecord or DropRecord")
            validated.append(item)
        self._items: tuple[PatchRecord | DropRecord, ...] = tuple(validated)

    @property
    def items(self) -> tuple[PatchRecord | DropRecord, ...]:
        """Declared corrections in order."""
        return self._items

    def __iter__(self) -> Iterator[PatchRecord | DropRecord]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __bool__(self) -> bool:
        return bool(self._items)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CorrectionSet):
            return NotImplemented
        return self._items == other._items

    def __repr__(self) -> str:
        return f"CorrectionSet({list(self._items)!r})"


__all__ = [
    "CorrectionSet",
    "CorrectionTargetMissingError",
    "DropRecord",
    "PatchRecord",
]
