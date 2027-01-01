"""Backend-neutral ``rclone`` transport seam for cloud folders.

`RcloneSyncRunner` implements the injectable `SyncRunner` protocol with the
real binary: `copy` both ways (never `sync`/`bisync`), explicit `deletefile`
deletes. Provider-specific addressing and flags come from the provider's
rclone contract; the runner itself embeds no backend options. Timeouts and
plain-English errors mirror the legacy script; commands never carry secrets
(the token lives in the config file).
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from eco_pipeline.interfaces import RcloneAddress

DEFAULT_CONFIG_PATH = Path.home() / ".config" / "rclone" / "rclone.conf"
COPY_TIMEOUT = 1800
DELETE_TIMEOUT = 300


def _default_run(cmd: list[str], timeout: int) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - single choke point; callers pass list-form only
        cmd, capture_output=True, text=True, timeout=timeout, check=False
    )


class _LocalRcloneSpec:
    """Local-filesystem addressing for ``remote_name=""`` compatibility."""

    def rclone_address(self, remote_id: str, relative_subdir: str) -> RcloneAddress:
        sub = relative_subdir
        target = str(Path(remote_id) / sub) if sub else remote_id
        return RcloneAddress(target=target, flags=())

    def rclone_flags(self, operation: str) -> tuple[str, ...]:
        return ()


class RcloneSyncRunner:
    """Real-``rclone`` `SyncRunner`; provider supplies addressing and flags."""

    def __init__(
        self,
        *,
        config_path: str | Path | None = None,
        rclone_bin: str = "rclone",
        remote_name: str | None = None,
        timeout: int = COPY_TIMEOUT,
        run: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        provider: Any = None,
    ) -> None:
        self.config_path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
        self.rclone_bin = rclone_bin
        self.remote_name = remote_name
        self.timeout = timeout
        self._run = run or _default_run
        self._provider = provider

    def bind_provider(self, provider: Any) -> Any:
        """Attach the default provider contract for direct runner use."""
        self._provider = provider
        return self

    def _spec(self, provider: Any) -> Any:
        if provider is not None:
            return provider
        if self._provider is not None:
            return self._provider
        if self.remote_name == "":
            return _LocalRcloneSpec()
        from eco_pipeline.rclone_drive import DEFAULT_REMOTE_NAME, GoogleDriveRcloneSpec

        return GoogleDriveRcloneSpec(self.remote_name or DEFAULT_REMOTE_NAME)

    def _address(self, provider: Any, remote_id: str, sub: str) -> tuple[tuple[str, ...], str]:
        spec = self._spec(provider)
        method = getattr(spec, "rclone_address", None)
        if not callable(method):
            method = getattr(spec, "rclone_target", None)
        if not callable(method):
            raise RuntimeError(
                f"sync provider {spec!r} has no rclone_address(remote_id, relative_subdir)"
            )
        result = method(remote_id, sub)
        if isinstance(result, RcloneAddress):
            return tuple(result.flags), result.target
        if isinstance(result, tuple) and len(result) == 2:
            first, second = result
            if isinstance(first, str) and second is not None:
                return tuple(str(item) for item in second), first
            if isinstance(second, str):
                return tuple(str(item) for item in (first or ())), second
        raise RuntimeError(f"sync provider {spec!r} rclone_address must return RcloneAddress")

    def _flags(self, provider: Any, operation: str) -> tuple[str, ...]:
        spec = self._spec(provider)
        method = getattr(spec, "rclone_flags", None)
        if not callable(method):
            return ()
        return tuple(str(flag) for flag in method(operation))

    def _push_flags(self, provider: Any) -> tuple[str, ...]:
        spec = self._spec(provider)
        method = getattr(spec, "rclone_push_flags", None)
        if not callable(method):
            return ()
        return tuple(str(flag) for flag in method())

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
        *,
        provider: Any = None,
    ) -> None:
        """`rclone copy` remote → local (pull)."""
        for sub in subdirs or ("",):
            address_flags, src = self._address(provider, str(remote_id), sub)
            dst = str(Path(local_root) / sub) if sub else str(local_root)
            cmd = [
                self.rclone_bin,
                *self._config_flag(),
                "copy",
                src,
                dst,
                *address_flags,
                *self._flags(provider, "pull"),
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
        *,
        provider: Any = None,
    ) -> None:
        """`rclone copy` local → remote (push)."""
        for sub in subdirs or ("",):
            address_flags, dst = self._address(provider, str(remote_id), sub)
            src = str(Path(local_root) / sub) if sub else str(local_root)
            cmd = [
                self.rclone_bin,
                *self._config_flag(),
                "copy",
                src,
                dst,
                *address_flags,
                *self._flags(provider, "push"),
                "--create-empty-src-dirs",
                "--exclude",
                ".DS_Store",
                *self._push_flags(provider),
                "--exclude",
                ".keep_manifest.json",
            ]
            for pattern in excludes:
                cmd += ["--exclude", pattern]
            self._execute(cmd, f"push {src} -> {dst}")

    def delete_remote(self, remote_id: str, rel_path: str, *, provider: Any = None) -> None:
        """Explicit remote delete (freeze collapse, log pruning)."""
        address_flags, target = self._address(provider, str(remote_id), rel_path)
        cmd = [
            self.rclone_bin,
            *self._config_flag(),
            "deletefile",
            target,
            *address_flags,
            *self._flags(provider, "delete"),
        ]
        self._execute(cmd, f"delete {target}", DELETE_TIMEOUT)

    def list_remote_files(self, remote_id: str, rel_dir: str, *, provider: Any = None) -> list[str]:
        """List remote files under ``rel_dir`` (``rclone lsf``, files only, recursive)."""
        cleaned = (rel_dir or "").strip().strip("/")
        address_flags, target = self._address(provider, str(remote_id), cleaned)
        cmd = [
            self.rclone_bin,
            *self._config_flag(),
            "lsf",
            target,
            *address_flags,
            *self._flags(provider, "list"),
            "--files-only",
            "--recursive",
        ]
        out = self._query(cmd, f"list {target}", DELETE_TIMEOUT)
        return [line.strip() for line in out.splitlines() if line.strip()]


__all__ = [
    "COPY_TIMEOUT",
    "DEFAULT_CONFIG_PATH",
    "DELETE_TIMEOUT",
    "RcloneSyncRunner",
]
