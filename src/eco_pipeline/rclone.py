"""``rclone`` transport seam (Slice 4, folders part).

`RcloneSyncRunner` implements the injectable `SyncRunner` protocol with the
real binary: `copy` both ways (never `sync`/`bisync`), explicit
`deletefile` deletes, per-command `--drive-root-folder-id` scoping.
Timeouts and plain-English errors mirror the legacy `gdrive_sync.sh`;
commands never carry secrets (the token lives in the config file).
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path

REMOTE_NAME = "gdrive"
DEFAULT_CONFIG_PATH = Path.home() / ".config" / "rclone" / "rclone.conf"
COPY_TIMEOUT = 1800
DELETE_TIMEOUT = 300


def _default_run(cmd: list[str], timeout: int) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - single choke point; callers pass list-form only
        cmd, capture_output=True, text=True, timeout=timeout, check=False
    )


class RcloneSyncRunner:
    """Real-``rclone`` `SyncRunner` (local paths when `remote_name=""`)."""

    def __init__(
        self,
        *,
        config_path: str | Path | None = None,
        rclone_bin: str = "rclone",
        remote_name: str = REMOTE_NAME,
        timeout: int = COPY_TIMEOUT,
        run: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    ) -> None:
        self.config_path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
        self.rclone_bin = rclone_bin
        self.remote_name = remote_name
        self.timeout = timeout
        self._run = run or _default_run

    def _address(self, remote_id: str, sub: str) -> tuple[list[str], str]:
        if self.remote_name:
            return (
                ["--drive-root-folder-id", remote_id] if remote_id else [],
                f"{self.remote_name}:{sub}",
            )
        return [], str(Path(remote_id) / sub) if sub else remote_id

    def _flags(self) -> list[str]:
        return [
            "--drive-acknowledge-abuse=true",
            "--timeout",
            "60s",
            "--retries",
            "3",
            "--low-level-retries",
            "5",
        ]

    def _config_flag(self) -> list[str]:
        """Every rclone invocation names its config file (never ambient)."""
        return ["--config", str(self.config_path)]

    def _execute(self, cmd: list[str], what: str, timeout: int | None = None) -> None:
        try:
            completed = self._run(cmd, timeout if timeout is not None else self.timeout)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"rclone {what} timed out: {exc}") from exc
        if completed.returncode != 0:
            log = (completed.stdout or "") + (completed.stderr or "")
            raise RuntimeError(
                f"rclone {what} failed (exit {completed.returncode}):\n{log[-2000:]}"
            )

    def _query(self, cmd: list[str], what: str, timeout: int | None = None) -> str:
        try:
            completed = self._run(cmd, timeout if timeout is not None else self.timeout)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"rclone {what} timed out: {exc}") from exc
        log = (completed.stdout or "") + (completed.stderr or "")
        if completed.returncode != 0:
            if "directory not found" in log:
                return ""
            raise RuntimeError(
                f"rclone {what} failed (exit {completed.returncode}):\n{log[-2000:]}"
            )
        return completed.stdout or ""

    def copy_from_remote(
        self,
        remote_id: str,
        local_root: Path | str,
        excludes: Sequence[str] = (),
        subdirs: Sequence[str] = (),
    ) -> None:
        """`rclone copy` remote → local (pull)."""
        for sub in subdirs or ("",):
            flags, src = self._address(str(remote_id), sub)
            dst = str(Path(local_root) / sub) if sub else str(local_root)
            cmd = [
                self.rclone_bin,
                *self._config_flag(),
                "copy",
                src,
                dst,
                *flags,
                *self._flags(),
                "--create-empty-src-dirs",
                "--exclude",
                ".DS_Store",
            ]
            for pattern in excludes:
                cmd += ["--exclude", pattern]
            self._execute(cmd, f"pull {src} -> {dst}")

    def copy_to_remote(
        self,
        local_root: Path | str,
        remote_id: str,
        excludes: Sequence[str] = (),
        subdirs: Sequence[str] = (),
    ) -> None:
        """`rclone copy` local → remote (push)."""
        for sub in subdirs or ("",):
            flags, dst = self._address(str(remote_id), sub)
            src = str(Path(local_root) / sub) if sub else str(local_root)
            cmd = [
                self.rclone_bin,
                *self._config_flag(),
                "copy",
                src,
                dst,
                *flags,
                *self._flags(),
                "--create-empty-src-dirs",
                "--exclude",
                ".DS_Store",
                "--drive-skip-gdocs",
                "--exclude",
                ".keep_manifest.json",
            ]
            for pattern in excludes:
                cmd += ["--exclude", pattern]
            self._execute(cmd, f"push {src} -> {dst}")

    def delete_remote(self, remote_id: str, rel_path: str) -> None:
        """Explicit remote delete (freeze collapse, log pruning)."""
        flags, target = self._address(str(remote_id), rel_path)
        cmd = [self.rclone_bin, *self._config_flag(), "deletefile", target, *flags, *self._flags()]
        self._execute(cmd, f"delete {target}", DELETE_TIMEOUT)

    def list_remote_files(self, remote_id: str, rel_dir: str) -> list[str]:
        """List remote files under ``rel_dir`` (``rclone lsf``, files only, recursive)."""
        cleaned = (rel_dir or "").strip().strip("/")
        flags, target = self._address(str(remote_id), cleaned)
        cmd = [
            self.rclone_bin,
            *self._config_flag(),
            "lsf",
            target,
            *flags,
            *self._flags(),
            "--files-only",
            "--recursive",
        ]
        out = self._query(cmd, f"list {target}", DELETE_TIMEOUT)
        return [line.strip() for line in out.splitlines() if line.strip()]


__all__ = [
    "COPY_TIMEOUT",
    "DEFAULT_CONFIG_PATH",
    "DELETE_TIMEOUT",
    "REMOTE_NAME",
    "RcloneSyncRunner",
]
