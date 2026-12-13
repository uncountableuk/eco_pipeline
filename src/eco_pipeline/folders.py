"""Cloud folders (Phase 3: handles real; GoogleDrive transport Slice 4).

Clients register folders; the framework executes syncs. Dev routing is
decided here (sibling ``<name>-dev`` tree + required ``dev_remote_id``);
transports (``rclone``) arrive in Slice 4.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import (
    CloudFolder as _CloudFolder,
    CloudProvider as _CloudProvider,
    SyncType,
)


class CloudFolder(_CloudFolder):
    """Registered folder handle: path resolution, dev routing, sync sides."""

    def __init__(
        self,
        provider: _CloudProvider,
        local_dir: str | Path,
        remote_id: str,
        *,
        data_root: str | Path,
        sync_type: SyncType = "twoway",
        dev_remote_id: str | None = None,
        deferred_subdirs: Sequence[str] = (),
        dev_mode: bool = False,
    ) -> None:
        if not remote_id or not isinstance(remote_id, str):
            raise ValueError("register_cloud_folder needs a non-empty remote_id")
        if sync_type not in ("twoway", "push", "pull"):
            raise ValueError(f"unknown sync_type {sync_type!r}")
        resolved = (
            (Path(data_root) / local_dir).resolve() if not Path(local_dir).is_absolute() else None
        )
        if resolved is None:
            raise ValueError(
                f"register_cloud_folder local_dir {local_dir!r} must be project-relative"
            )
        root = Path(data_root).resolve()
        try:
            resolved.relative_to(root)
        except ValueError:
            raise ValueError(
                f"register_cloud_folder local_dir {local_dir!r} escapes the data root"
            ) from None
        if resolved == root / "db" or root / "db" in resolved.parents:
            raise ValueError("register_cloud_folder local_dir cannot address db/")
        if dev_mode and dev_remote_id is None:
            raise ValueError("dev_mode requires dev_remote_id (fail-loud, never prod)")
        if dev_mode and dev_remote_id == remote_id:
            raise ValueError("dev_remote_id must differ from the prod remote")
        self.provider = provider
        self.sync_type = sync_type
        self.deferred_subdirs = tuple(deferred_subdirs)
        self.dev_mode = dev_mode
        if dev_mode:
            assert dev_remote_id is not None
            self.local_dir = resolved.parent / f"{resolved.name}-dev"
            self.remote_id = dev_remote_id
        else:
            self.local_dir = resolved
            self.remote_id = remote_id

    def pull(self) -> None:
        """Start-of-run side: pull for ``twoway``/``pull``, nothing for push-only."""
        if self.sync_type == "push":
            return
        self.local_dir.mkdir(parents=True, exist_ok=True)
        self.provider.sync(self.local_dir, self.remote_id, "pull")

    def push(self, include_deferred: bool = False) -> None:
        """End-of-run side: push (deferred excluded until Slice 4 exclusion lands)."""
        if self.sync_type == "pull":
            return
        self.provider.sync(self.local_dir, self.remote_id, "push")

    def sync(self) -> None:
        """Start-of-run sync (pull side per ``sync_type``)."""
        self.pull()


class GoogleDrive(_CloudProvider):
    """User-OAuth Google Drive transport (Slice 4: rclone via SyncRunner)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("eco#8 Phase 6: GoogleDrive transport")

    def sync(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("eco#8 Phase 6: GoogleDrive transport")

    def delete_remote(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("eco#8 Phase 6: GoogleDrive transport")


__all__ = ["CloudFolder", "GoogleDrive"]
