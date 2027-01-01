"""Google Drive rclone addressing and option profile (provider-owned)."""

from __future__ import annotations

from pathlib import Path

from eco_pipeline.interfaces import RcloneAddress

DEFAULT_REMOTE_NAME = "gdrive"


class GoogleDriveRcloneSpec:
    """Google Drive-specific rclone target addressing and flags."""

    def __init__(self, remote_name: str = DEFAULT_REMOTE_NAME) -> None:
        self.remote_name = remote_name

    def rclone_address(self, remote_id: str, relative_subdir: str) -> RcloneAddress:
        sub = relative_subdir
        if self.remote_name:
            flags = ("--drive-root-folder-id", remote_id) if remote_id else ()
            return RcloneAddress(target=f"{self.remote_name}:{sub}", flags=flags)
        target = str(Path(remote_id) / sub) if sub else remote_id
        return RcloneAddress(target=target, flags=())

    def rclone_flags(self, operation: str) -> tuple[str, ...]:
        return (
            "--drive-acknowledge-abuse=true",
            "--timeout",
            "60s",
            "--retries",
            "3",
            "--low-level-retries",
            "5",
        )

    def rclone_push_flags(self) -> tuple[str, ...]:
        return ("--drive-skip-gdocs",)


__all__ = ["DEFAULT_REMOTE_NAME", "GoogleDriveRcloneSpec"]
