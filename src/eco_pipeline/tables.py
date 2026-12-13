"""TableSet / Table / DataSource lifecycle (Phase 3 target).

Concrete entry points subclass the ``interfaces`` contracts; every method
raises until Phase 3 lands.
"""

from __future__ import annotations

from typing import Any

from eco_pipeline.interfaces import (
    DataSource as _DataSource,
    Table as _Table,
    TableSet as _TableSet,
)

_STUB = "eco#8 Phase 3: tables implementation"


class TableSet(_TableSet):
    """One database, one lifecycle (concrete)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


class Table(_Table):
    """Versioned sources, explicit order, free-form mapping (concrete)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


class DataSource(_DataSource):
    """One source's binding against one table version (concrete)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


__all__ = ["DataSource", "Table", "TableSet"]
