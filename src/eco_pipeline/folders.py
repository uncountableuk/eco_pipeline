"""Cloud folders: provider transports, dev routing and sync control.

Clients register folders; the framework executes syncs. Dev routing is
decided here (sibling ``<name>-dev`` tree + required ``dev_remote_id``).
``GoogleDrive`` shells to ``rclone copy`` through the injectable
`SyncRunner` seam (a recording double in tests, `RcloneSyncRunner` live);
``rclone sync`` and ``bisync`` are banned. Deferred subdirs ride the
folder handle and are excluded from every routine sync — only an explicit
publish push includes them.
"""

from __future__ import annotations

import base64
import inspect
import json
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any, cast

from eco_pipeline.interfaces import (
    CloudProvider as _CloudProvider,
    RcloneAddress,
    SyncType,
)
from eco_pipeline.rclone import DEFAULT_CONFIG_PATH


def _clean_rel_path(rel_path: str | Path, *, what: str) -> Path:
    raw = Path(rel_path)
    if raw.is_absolute():
        raise ValueError(f"{what} path {rel_path!r} must be relative")
    if any(part in ("..", "") for part in raw.parts):
        raise ValueError(f"{what} path {rel_path!r} escapes its root")
    cleaned = Path(*raw.parts) if raw.parts else Path(".")
    return cleaned


class _LocalAsset:
    kind = "local_file"

    def __init__(
        self,
        rel_path: str | Path,
        *,
        folder: CloudFolder | None = None,
        data_root: str | Path | None = None,
        dev_mode: bool = False,
        repo_static: str | Path | None = None,
    ) -> None:
        self.rel_path = _clean_rel_path(rel_path, what=self.kind)
        self.folder = folder
        self.data_root = Path(data_root) if data_root is not None else None
        self.dev_mode = bool(dev_mode)
        self.repo_static = Path(repo_static) if repo_static is not None else None
        if self.repo_static is None and self.folder is None and self.data_root is None:
            raise ValueError(f"{self.kind} needs a folder, data_root, or repo_static path")

    @property
    def read_only(self) -> bool:
        """True when resolved from a static repository path."""
        return self.repo_static is not None

    def resolve(self, dev_mode: bool | None = None) -> Path:
        """Resolve the asset path for prod/dev mode."""
        if self.repo_static is not None:
            return self.repo_static
        if self.folder is not None:
            return Path(self.folder.local_dir) / self.rel_path
        if self.data_root is None:
            raise RuntimeError(f"{self.kind} has no resolvable root")
        effective_dev = self.dev_mode if dev_mode is None else bool(dev_mode)
        rel = self.rel_path
        if effective_dev and rel.parts and not rel.parts[0].endswith("-dev"):
            rel = Path(rel.parts[0] + "-dev", *rel.parts[1:])
        return self.data_root / rel

    def __fspath__(self) -> str:
        """Support passing local assets directly to filesystem APIs."""
        return str(self.resolve())

    @property
    def path(self) -> Path:
        """Convenience alias for :meth:`resolve` at the asset's own mode."""
        return self.resolve()

    @property
    def asset_id(self) -> str:
        suffix = self.rel_path.as_posix()
        if self.folder is not None:
            return f"{self.kind}:{Path(self.folder.local_dir).name}/{suffix}"
        if self.repo_static is not None:
            return f"{self.kind}:repo_static/{suffix}"
        return f"{self.kind}:{suffix}"

    @property
    def label(self) -> str:
        prefix = "File" if self.kind == "local_file" else "Directory"
        return f"{prefix}: {self.rel_path.as_posix()}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        lines = [
            f"### {self.label}",
            "",
            f"- **Asset ID:** `{self.asset_id}`",
            f"- **Kind:** `{self.kind}`",
            f"- **Resolved path:** `{self.resolve(dev_mode)}`",
        ]
        if self.repo_static is not None:
            lines.append("- **Source:** repository static (read-only in dev and prod)")
        elif self.folder is not None:
            folder = self.folder
            local_dir_for = getattr(folder, "local_dir_for", None)
            folder_path = local_dir_for(dev_mode) if callable(local_dir_for) else folder.local_dir
            folder_name = Path(folder_path).name
            external_url = getattr(folder, "external_url", None)
            url = external_url(dev_mode=dev_mode) if callable(external_url) else None
            link = f"[`{folder_name}`]({url})" if url else f"`{folder_name}`"
            remote_id_for = getattr(folder, "remote_id_for", None)
            remote_id = (
                remote_id_for(dev_mode)
                if callable(remote_id_for)
                else getattr(folder, "remote_id", "")
            )
            lines.append(f"- **Cloud folder:** {link} (remote `{remote_id}`)")
        return "\n".join(lines)


class LocalFile(_LocalAsset):
    """Local file asset; injected into steps as a resolved ``Path``."""

    kind = "local_file"


class LocalDir(_LocalAsset):
    """Local directory asset; injected into steps as a resolved ``Path``."""

    kind = "local_dir"


class CloudFolder:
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
        self.prod_local_dir = resolved
        self.dev_local_dir = resolved.parent / f"{resolved.name}-dev"
        self.prod_remote_id = remote_id
        self.dev_remote_id = dev_remote_id
        if dev_mode:
            self.local_dir = self.dev_local_dir
            if dev_remote_id is None:
                raise RuntimeError("dev_remote_id vanished after validation")
            self.remote_id = dev_remote_id
        else:
            self.local_dir = self.prod_local_dir
            self.remote_id = self.prod_remote_id

    def local_dir_for(self, dev_mode: bool | None = None) -> Path:
        """Local directory for the requested mode (defaults to the folder's mode)."""
        effective_dev = self.dev_mode if dev_mode is None else bool(dev_mode)
        if effective_dev and self.dev_remote_id is not None:
            return self.dev_local_dir
        return self.prod_local_dir

    def remote_id_for(self, dev_mode: bool | None = None) -> str | None:
        """Remote folder id for the requested mode (None if no dev remote exists)."""
        effective_dev = self.dev_mode if dev_mode is None else bool(dev_mode)
        if effective_dev:
            return self.dev_remote_id
        return self.prod_remote_id

    def external_url(self, *, dev_mode: bool | None = None) -> str | None:
        """Provider-owned public link for this folder's active/requested mode."""
        remote_id = self.remote_id_for(dev_mode)
        if not remote_id:
            return None
        resolver = getattr(self.provider, "external_url", None)
        if not callable(resolver):
            return None
        try:
            url = resolver(remote_id)
        except Exception:
            return None
        if isinstance(url, str) and url.startswith(("http://", "https://")):
            return url
        return None

    def subdir(self, rel_path: str | Path) -> LocalDir:
        """Create a LocalDir asset rooted inside this synced folder."""
        return LocalDir(rel_path, folder=self, dev_mode=self.dev_mode)

    def file(self, rel_path: str | Path) -> LocalFile:
        """Create a LocalFile asset rooted inside this synced folder."""
        return LocalFile(rel_path, folder=self, dev_mode=self.dev_mode)

    def pull(self) -> None:
        """Start-of-run side: pull, deferred excluded (reports stay local)."""
        if self.sync_type == "push":
            return
        self.local_dir.mkdir(parents=True, exist_ok=True)
        self.provider.sync(self.local_dir, self.remote_id, "pull", excludes=self.deferred_subdirs)

    def push(self, include_deferred: bool = False) -> None:
        """End-of-run side: push; deferred only on explicit publish."""
        if self.sync_type == "pull":
            return
        excludes = () if include_deferred else self.deferred_subdirs
        self.provider.sync(self.local_dir, self.remote_id, "push", excludes=excludes)

    def sync(self) -> None:
        """Start-of-run sync (pull side per ``sync_type``)."""
        self.pull()


class GoogleDrive(_CloudProvider):
    """User-OAuth Google Drive transport over the ``SyncRunner`` seam.

    The pipeline binds a runner at registration (`Pipeline` injects its
    ``sync_runner`` or a live `RcloneSyncRunner`); tests inject a recording
    double instead. First live use writes ``rclone.conf`` from
    ``credentials`` when missing (same shape as the legacy setup).
    """

    def __init__(
        self,
        credentials: dict | None = None,
        *,
        auth: Any = None,
        runner: Any = None,
        config_path: str | Path | None = None,
        remote_name: str | None = None,
    ) -> None:
        super().__init__()
        self.credentials = dict(credentials or {})
        self._auth = auth
        self._runner = runner
        self._config_path = Path(config_path) if config_path else None
        self.remote_name = remote_name

    def bind_runner(self, runner: Any = None) -> Any:
        """Attach the transport seam (live default when ``None``)."""
        from eco_pipeline.rclone import RcloneSyncRunner as _Live

        self._runner = runner if runner is not None else _Live()
        return self._runner

    def _config_file(self) -> Path:
        if self._config_path is not None:
            return self._config_path
        runner_path = getattr(self._runner, "config_path", None)
        return Path(runner_path) if runner_path else DEFAULT_CONFIG_PATH

    def _resolved_credentials(self) -> dict[str, Any]:
        """Explicit credentials win; otherwise lazily pull from a GoogleOAuth handle."""
        resolved: dict[str, Any] = dict(self.credentials)
        if self._auth is not None:
            provider_creds = self._auth.rclone_credentials()
            if isinstance(provider_creds, Mapping):
                for key, value in provider_creds.items():
                    resolved.setdefault(key, value)
        return resolved

    def _env_str(self, key: str, credentials: Mapping[str, Any] | None = None) -> str | None:
        source = self.credentials if credentials is None else credentials
        value = source.get(key)
        return value if isinstance(value, str) and value else None

    def _render_config(self) -> str | None:
        """Desired rclone.conf text from current credentials (None when incomplete)."""
        creds = self._resolved_credentials()
        cid = self._env_str("GOOGLE_DRIVE_CLIENT_ID", creds)
        secret = self._env_str("GOOGLE_DRIVE_CLIENT_SECRET", creds)
        token_b64 = self._env_str("GOOGLE_DRIVE_OAUTH_TOKEN_B64", creds)
        token_raw = self._env_str("GOOGLE_DRIVE_OAUTH_TOKEN", creds)
        if not (cid and secret and (token_b64 or token_raw)):
            return None
        token_json = token_raw or base64.b64decode(token_b64 or "").decode("utf-8")
        try:
            token = json.loads(token_json)
        except ValueError:
            raise RuntimeError("rclone not configured (OAuth token is not JSON).") from None
        if not isinstance(token, dict) or "refresh_token" not in token:
            raise RuntimeError("rclone not configured (OAuth token has no refresh_token).")
        token.setdefault("expiry", "2000-01-01T00:00:00Z")
        return (
            "[gdrive]\ntype = drive\nscope = drive\n"
            f"client_id = {cid}\nclient_secret = {secret}\n"
            f"token = {json.dumps(token)}\n"
        )

    def _config_identity(self, text: str) -> tuple[str, str, str] | None:
        """Identity that triggers a rewrite: (client_id, client_secret, refresh_token).

        Returns None when the file is missing or unparseable. rclone refreshes
        the cached access_token/expiry in place on every run — those fields
        must never trigger a rewrite, or we'd clobber rclone's live token
        back to the expired one on every sync.
        """
        cid = re.search(r"^client_id\s*=\s*(.+?)\s*$", text, re.MULTILINE)
        secret = re.search(r"^client_secret\s*=\s*(.+?)\s*$", text, re.MULTILINE)
        token_match = re.search(r"^token\s*=\s*(\{.*\})\s*$", text, re.MULTILINE)
        if not (cid and secret and token_match):
            return None
        try:
            token = json.loads(token_match.group(1))
        except ValueError:
            return None
        refresh = token.get("refresh_token") if isinstance(token, dict) else None
        if not isinstance(refresh, str) or not refresh:
            return None
        return (cid.group(1), secret.group(1), refresh)

    def _ensure_configured(self) -> None:
        path = self._config_file()
        desired = self._render_config()
        if desired is None:
            # No credentials offered (offline/fake runs): reuse what exists.
            if path.exists():
                return
            raise RuntimeError(
                "rclone not configured (OAuth client id/secret/token missing). "
                "Set GOOGLE_DRIVE_CLIENT_ID/_SECRET/_OAUTH_TOKEN_B64 and retry."
            )
        wanted = self._config_identity(desired)
        if wanted is None:  # pragma: no cover - _render_config always yields identity
            raise RuntimeError("rclone not configured (rendered config has no identity).")
        if path.exists():
            try:
                if self._config_identity(path.read_text(encoding="utf-8")) == wanted:
                    return  # same credentials; leave rclone's refreshed token alone
            except OSError:
                pass
        # Missing, corrupt, or rotated credentials: (re)write from the current env.
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(desired, encoding="utf-8")
        with suppress(OSError):
            path.chmod(0o600)

    def _runner_or_raise(self) -> Any:
        if self._runner is None:
            raise RuntimeError("no SyncRunner bound; register through Pipeline")
        return self._runner

    def _needs_config_file(self) -> bool:
        """Config files only drive the live binary; fakes never need one."""
        from eco_pipeline.rclone import RcloneSyncRunner as _Live

        return self._runner is None or isinstance(self._runner, _Live)

    def _drive_rclone_spec(self) -> Any:
        from eco_pipeline.rclone_drive import DEFAULT_REMOTE_NAME, GoogleDriveRcloneSpec

        remote_name = self.remote_name
        if remote_name is None:
            runner_name = getattr(self._runner, "remote_name", None)
            remote_name = runner_name if isinstance(runner_name, str) else DEFAULT_REMOTE_NAME
        return GoogleDriveRcloneSpec(remote_name)

    def external_url(self, remote_id: str) -> str | None:
        """Public Google Drive folder URL for a remote folder id."""
        if not isinstance(remote_id, str) or not remote_id.strip():
            return None
        return f"https://drive.google.com/drive/folders/{remote_id.strip()}"

    def rclone_address(self, remote_id: str, relative_subdir: str) -> RcloneAddress:
        """Google Drive-owned rclone target address and address flags."""
        return cast(
            RcloneAddress, self._drive_rclone_spec().rclone_address(remote_id, relative_subdir)
        )

    def rclone_flags(self, operation: str) -> tuple[str, ...]:
        """Google Drive-owned rclone option flags for one operation."""
        return cast(tuple[str, ...], self._drive_rclone_spec().rclone_flags(operation))

    def rclone_push_flags(self) -> tuple[str, ...]:
        """Google Drive push-only rclone flags."""
        return cast(tuple[str, ...], self._drive_rclone_spec().rclone_push_flags())

    @staticmethod
    def _runner_accepts_provider(runner: Any, method_name: str) -> bool:
        try:
            signature = inspect.signature(getattr(runner, method_name))
        except (TypeError, ValueError):
            return False
        if "provider" in signature.parameters:
            return True
        return any(
            param.kind is inspect.Parameter.VAR_KEYWORD for param in signature.parameters.values()
        )

    def _call_runner(self, method_name: str, *args: Any, **kwargs: Any) -> Any:
        runner = self._runner_or_raise()
        method = getattr(runner, method_name)
        if self._runner_accepts_provider(runner, method_name):
            kwargs["provider"] = self
        return method(*args, **kwargs)

    def sync(
        self, local_dir: Path, remote_id: str, direction: str, excludes: Sequence[str] = ()
    ) -> None:
        """One transport call (``rclone copy``); deferred rides ``excludes``."""
        if direction not in ("push", "pull"):
            raise ValueError(f"direction must be push or pull, got {direction!r}")
        if self._needs_config_file():
            self._ensure_configured()
        if direction == "pull":
            self._call_runner("copy_from_remote", remote_id, local_dir, excludes)
        else:
            self._call_runner("copy_to_remote", local_dir, remote_id, excludes)

    def delete_remote(self, remote_id: str, rel_path: str) -> None:
        """Explicit remote delete (freeze collapse, log pruning)."""
        if self._needs_config_file():
            self._ensure_configured()
        self._call_runner("delete_remote", remote_id, rel_path)

    def list_remote_files(self, remote_id: str, rel_dir: str) -> list[str]:
        """List remote files under ``rel_dir`` (posix rel paths, files only)."""
        if self._needs_config_file():
            self._ensure_configured()
        result: list[str] = self._call_runner("list_remote_files", remote_id, rel_dir)
        return result


__all__ = ["CloudFolder", "GoogleDrive", "LocalDir", "LocalFile"]
