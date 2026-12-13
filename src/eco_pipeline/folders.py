"""Cloud folders + GoogleDrive provider (Phase 6 target).

Harness stub: raises until Phase 6 lands.
"""

from __future__ import annotations

from typing import Any

from eco_pipeline.interfaces import CloudFolder as _CloudFolder, CloudProvider as _CloudProvider

_STUB = "eco#8 Phase 6: folders implementation"


class CloudFolder(_CloudFolder):
    """Registered folder handle (concrete)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


class GoogleDrive(_CloudProvider):
    """User-OAuth Google Drive transport over the ``SyncRunner`` seam."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)

    def sync(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)

    def delete_remote(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError(_STUB)


__all__ = ["CloudFolder", "GoogleDrive"]
