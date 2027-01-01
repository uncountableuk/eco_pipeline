"""External link resolvers for opaque identifiers (site rules and assets).

The engine never guesses provider URLs in rendering code. Built-in resolvers
cover common Google identifiers; consumers register additional
:class:`~eco_pipeline.interfaces.ExternalLinkResolver` objects on a
``Pipeline`` to make future online ID types clickable too.
"""

from __future__ import annotations

import re
from typing import Any

from eco_pipeline.interfaces import ExternalLinkResolver

_SHEET_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SHEET_URL_PREFIX = "https://docs.google.com/spreadsheets/d/"
_SAFE_URL_PREFIXES = ("http://", "https://")


def is_safe_external_url(value: Any) -> bool:
    """True when ``value`` is an absolute http(s) URL."""
    return isinstance(value, str) and value.startswith(_SAFE_URL_PREFIXES)


class GoogleSheetsLinkResolver:
    """Resolve ``*spreadsheet_id`` / ``*sheet_id`` site rules to sheet URLs."""

    def resolve_url(self, key: str, value: Any, *, dev_mode: bool = False) -> str | None:
        del dev_mode
        if not isinstance(key, str) or not isinstance(value, str):
            return None
        if not key.endswith(("spreadsheet_id", "sheet_id")):
            return None
        candidate = value.strip()
        if not candidate:
            return None
        if candidate.startswith(_SHEET_URL_PREFIX):
            return candidate if is_safe_external_url(candidate) else None
        if _SHEET_ID_RE.fullmatch(candidate) is None:
            return None
        return f"{_SHEET_URL_PREFIX}{candidate}/edit"


def resolve_external_url(
    resolvers: Any,
    key: str,
    value: Any,
    *,
    dev_mode: bool = False,
) -> str | None:
    """Query a resolver sequence in order and return the first safe URL."""
    for resolver in resolvers:
        method = getattr(resolver, "resolve_url", None)
        if not callable(method):
            continue
        try:
            url = method(key, value, dev_mode=dev_mode)
        except Exception:  # noqa: S112 - one broken resolver must not break rendering
            continue
        if is_safe_external_url(url):
            return str(url)
    return None


__all__ = [
    "ExternalLinkResolver",
    "GoogleSheetsLinkResolver",
    "is_safe_external_url",
    "resolve_external_url",
]
