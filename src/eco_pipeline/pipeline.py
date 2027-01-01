"""Pipeline registry + orchestration.

The client constructs ``Pipeline`` with no storage opinions beyond the
local base: tablesets, media archives and cloud folders register here,
then run explicitly (sync → tablesets → reports → publish) or via the
``run_all`` bundle sharing the same code path. Test doubles inject
through the three protocol params — never monkeypatching.
"""

from __future__ import annotations

import hashlib
import re
import shutil
import subprocess
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from eco_pipeline import media as _media
from eco_pipeline.cache import StepCache
from eco_pipeline.config import (
    ConfigRegistrationError,
    ConfigStore,
    MissingRequiredConfigError,
    SiteConfig,
    StepConfig,
    UnknownConfigKeyError,
    ensure_config_field_compatible,
    resolve_config_value,
)
from eco_pipeline.database import Database
from eco_pipeline.folders import CloudFolder, LocalDir, LocalFile
from eco_pipeline.google_auth import GoogleOAuth
from eco_pipeline.interfaces import (
    AssetResolver,
    Clock,
    CloudProvider,
    ExternalLinkResolver,
    MediaSourceAdapter,
    ReleaseAdapter,
    ReleaseAdapterFactory,
    SyncRunner,
    SyncType,
)
from eco_pipeline.links import GoogleSheetsLinkResolver, resolve_external_url
from eco_pipeline.local_adapter import LocalReleaseAdapter
from eco_pipeline.rawstore import SystemClock
from eco_pipeline.resolvers import default_asset_resolvers
from eco_pipeline.runlog import RunLog, retention_split
from eco_pipeline.tables import TableSet

_DB_ID_RE = re.compile(r"^[a-z0-9-]+$")
_DEFAULT_DB_SUBDIR = "db"
_PIPELINE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


def _validate_pipeline_id(pipeline_id: str) -> str:
    if not isinstance(pipeline_id, str) or not _PIPELINE_ID_RE.match(pipeline_id):
        raise ValueError(f"invalid pipeline_id {pipeline_id!r}: must match ^[a-z0-9][a-z0-9_-]*$")
    return pipeline_id


def _git_head(code_repo_path: str | Path | None) -> str | None:
    """Best-effort consumer commit for batch provenance (None when unknown)."""
    if code_repo_path is None:
        return None
    git = shutil.which("git")
    if git is None:
        return None
    with suppress(Exception):
        out = subprocess.run(  # noqa: S603 - list-form, trusted fixed args, resolved binary
            [git, "-C", str(code_repo_path), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        return out.stdout.strip() or None
    return None


def _require_clean_tree(code_repo_path: str | Path | None, owner: str) -> None:
    """Fail fast on dirty checkouts before any network or Drive work.

    Prod-only guard: publishing from a dirty tree would stamp releases with
    an unrepeatable state. Skipped for dev mode and injected (test) factories
    at the call sites — only real ``_ConnectFactory`` publishes reach here.
    """

    from eco_pipeline.sqlite_release.exceptions import DirtyGitRepoError
    from eco_pipeline.sqlite_release.git_inspector import _GitInspector

    if not _GitInspector(code_repo_path or ".").is_clean():
        raise DirtyGitRepoError(
            f"refusing to register {owner} with publish_to_github=True from"
            f" {code_repo_path or '.'}: dirty tree (commit or stash first)"
        )


class _ConnectFactory:
    """Production factory: resolve-or-create per db; presence is local-only.

    Handles are memoized per ``db_id`` so repeated opens (per-photo probes,
    per-parcel serves) share one adapter — sync TTL and hash caches live on
    the shared instance instead of re-syncing and re-hashing per handle.
    """

    def __init__(
        self,
        data_root: Path,
        github_repo: str,
        github_token: str,
        code_repo_path: Path | str,
        dev_mode: bool,
        *,
        log: Any = None,
        sync_ttl_seconds: float = 300.0,
        gzip_level: int = 6,
        content_hash_fn: Callable[[Path], str] | None = None,
        can_publish_fn: Callable[[Path], bool] | None = None,
        snapshot_cadence_days: int | None = 7,
        api_base: str | None = None,
    ) -> None:
        self._data_root = data_root
        self._github_repo = github_repo
        self._github_token = github_token
        self._code_repo_path = code_repo_path
        self._dev_mode = dev_mode
        self._log = log
        self._sync_ttl_seconds = sync_ttl_seconds
        self._gzip_level = gzip_level
        self._content_hash_fn = content_hash_fn
        self._can_publish_fn = can_publish_fn
        self._snapshot_cadence_days = snapshot_cadence_days
        self._api_base = api_base
        self._handles: dict[str, ReleaseAdapter] = {}

    def _db_path(self, db_id: str) -> Path:
        return self._data_root / _DEFAULT_DB_SUBDIR / f"{db_id}.sqlite"

    def __call__(self, db_id: str) -> ReleaseAdapter:
        if db_id not in self._handles:
            from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter

            self._handles[db_id] = SQLiteReleaseAdapter.connect(
                self._db_path(db_id),
                self._github_repo,
                db_id,
                min_days_between_releases=self._snapshot_cadence_days,
                github_token=self._github_token,
                code_repo_path=self._code_repo_path or ".",
                dev_mode=self._dev_mode,
                create_if_missing=True,
                api_base=self._api_base,
                log=self._log,
                sync_ttl_seconds=self._sync_ttl_seconds,
                gzip_level=self._gzip_level,
                content_hash_fn=self._content_hash_fn,
                can_publish_fn=self._can_publish_fn,
            )
        return self._handles[db_id]

    def exists(self, db_id: str) -> bool:
        """Local presence only: never creates files, never touches the network."""
        from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter

        probe = SQLiteReleaseAdapter(
            db_path=self._db_path(db_id),
            github_repo=self._github_repo,
            db_id=db_id,
            github_token=self._github_token,
            code_repo_path=self._code_repo_path or ".",
            dev_mode=self._dev_mode,
        )
        if self._dev_mode:
            return probe.sandbox_path.exists() or probe.db_path.exists()
        return probe.db_path.exists()

    def remote_exists(self, db_id: str) -> bool:
        """Network probe for blank-index shard discovery only (never in `exists`).

        Transport-level failures (no network, DNS, reset; ``status == 0``)
        report False so an offline machine keeps working; GitHub API errors
        (401/403/503) fail fast when publishing rather than silently
        misreading an outage as "no remote shards". Dev mode never probes.
        """
        if self._dev_mode:
            return False
        from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter
        from eco_pipeline.sqlite_release.exceptions import GitHubAPIError

        probe = SQLiteReleaseAdapter(
            db_path=self._db_path(db_id),
            github_repo=self._github_repo,
            db_id=db_id,
            github_token=self._github_token,
            code_repo_path=self._code_repo_path or ".",
            dev_mode=self._dev_mode,
            api_base=self._api_base,
            log=self._log,
        )
        try:
            return probe._client().get_release_by_tag(probe.rolling_tag) is not None
        except GitHubAPIError as exc:
            if exc.status == 0:
                return False
            raise
        except Exception:
            return False


class _LocalFactory:
    """Local-only factory: plain files under the data root (dev-sandbox aware)."""

    def __init__(self, data_root: Path, *, dev_mode: bool = False) -> None:
        self._data_root = data_root
        self._dev_mode = dev_mode

    def _db_path(self, db_id: str) -> Path:
        return self._data_root / _DEFAULT_DB_SUBDIR / f"{db_id}.sqlite"

    def _sandbox_path(self, db_id: str, db_path: Path) -> Path:
        return db_path.parent / ".dev_sandbox" / f"{db_id}.dev.sqlite"

    def __call__(self, db_id: str) -> ReleaseAdapter:
        return LocalReleaseAdapter(self._db_path(db_id), db_id=db_id, dev_mode=self._dev_mode)

    def exists(self, db_id: str) -> bool:
        db_path = self._db_path(db_id)
        if self._dev_mode:
            return self._sandbox_path(db_id, db_path).exists() or db_path.exists()
        return db_path.exists()

    def remote_exists(self, db_id: str) -> bool:
        """Local-only factory: nothing is ever published, so nothing is remote."""
        return False


class Pipeline:
    """Rooted object graph: register tablesets, archives, folders; run."""

    def __init__(
        self,
        data_root: str | Path,
        *,
        dev_mode: bool = False,
        run_label: str = "pipeline",
        secrets_to_redact: Sequence[str] = (),
        release_adapter_factory: ReleaseAdapterFactory | None = None,
        sync_runner: SyncRunner | None = None,
        clock: Clock | None = None,
        logs_dir: str | Path | None = None,
        pipeline_id: str | None = None,
    ) -> None:
        self._data_root = Path(data_root)
        self.pipeline_id = _validate_pipeline_id(pipeline_id) if pipeline_id is not None else None
        self._dev_mode = dev_mode
        self._factory = release_adapter_factory
        self._sync_runner = sync_runner
        self._clock = clock
        self._run_label = run_label
        self._secrets_to_redact = tuple(secrets_to_redact)
        self._explicit_logs_dir = logs_dir is not None
        self._state_root = self._compute_state_root()
        self._log = self._make_log(logs_dir)
        self._tablesets: dict[str, TableSet] = {}
        self._databases: dict[str, Database] = {}
        self._order: list[str] | None = None
        self._folders: list[CloudFolder] = []
        self._archives: dict[str, _media.MediaArchive] = {}
        self._google_auths: dict[str, GoogleOAuth] = {}
        self._site_config: SiteConfig | None = None
        self._workflows: dict[str, Any] = {}
        self._steps: dict[str, Any] = {}
        self._step_fields: dict[str, Any] = {}
        self._config_store: ConfigStore | None = None
        self._dashboard_tabs: dict[str, Any] = {}
        self._asset_resolvers: list[AssetResolver] = default_asset_resolvers(self)
        self._link_resolvers: list[Any] = [GoogleSheetsLinkResolver()]

    def _compute_state_root(self) -> Path:
        if self.pipeline_id is None:
            return self._data_root
        return self._data_root / "pipelines" / self.pipeline_id

    def _make_log(self, logs_dir: str | Path | None) -> RunLog:
        # Logs default dev-aware (never mix dev runs into the prod tree).
        # To ride the exit_sync upload, pass a dir under a synced folder
        # (e.g. logs_dir="gdrive/logs" — auto-rerouted to "gdrive-dev/logs"
        # in dev, same "-dev" convention as folders).
        if logs_dir is None:
            default_logs = "logs-dev" if self._dev_mode else "logs"
            resolved_logs = self._state_root / default_logs
        else:
            resolved_logs = Path(logs_dir)
            if self._dev_mode and not resolved_logs.is_absolute():
                parts = resolved_logs.parts
                if parts and not parts[0].endswith("-dev"):
                    resolved_logs = Path(parts[0] + "-dev", *parts[1:])
            if not resolved_logs.is_absolute():
                resolved_logs = self._data_root / resolved_logs
        root = self._data_root.resolve()
        try:
            resolved_logs.resolve().relative_to(root)
        except ValueError:
            raise ValueError(
                f"logs_dir {str(logs_dir)!r} escapes the data root {str(self._data_root)!r}"
            ) from None
        return RunLog(
            resolved_logs,
            self._run_label,
            secrets=self._secrets_to_redact,
            clock=self._clock,
        )

    @property
    def state_root(self) -> Path:
        """Root for engine-owned mutable control state (namespaced when identified)."""
        return self._state_root

    def _apply_pipeline_id(self, pipeline_id: str) -> None:
        """Attach/validate pipeline identity and re-root control state when needed."""
        pipeline_id = _validate_pipeline_id(pipeline_id)
        if self.pipeline_id is not None:
            if self.pipeline_id != pipeline_id:
                raise ValueError(
                    f"pipeline identity mismatch: built {self.pipeline_id!r},"
                    f" registered as {pipeline_id!r}"
                )
            return
        self.pipeline_id = pipeline_id
        self._state_root = self._compute_state_root()
        self._config_store = None
        if not self._explicit_logs_dir:
            self._log.close()
            self._log = self._make_log(None)

    def register_dashboard_tab(self, tab: Any) -> Any:
        """Register a per-pipeline custom DashboardTab (unique id and at most one default)."""
        from eco_pipeline.dashboard.blocks import DashboardTab

        if not isinstance(tab, DashboardTab):
            raise ValueError("register_dashboard_tab expects a DashboardTab instance")
        if tab.tab_id in self._dashboard_tabs:
            raise ValueError(f"dashboard tab {tab.tab_id!r} already registered on this pipeline")
        if tab.default and any(
            getattr(existing, "default", False) for existing in self._dashboard_tabs.values()
        ):
            raise ValueError("at most one default dashboard tab may be registered")
        self._dashboard_tabs[tab.tab_id] = tab
        return tab

    def dashboard_tab(self, tab_id: str) -> Any:
        """Public lookup for a registered custom DashboardTab (fail-loud)."""
        try:
            return self._dashboard_tabs[tab_id]
        except KeyError:
            known = sorted(self._dashboard_tabs) or ["<none registered>"]
            raise ValueError(f"unknown dashboard tab {tab_id!r}: registered: {known}") from None

    @property
    def dashboard_tabs(self) -> dict[str, Any]:
        """Registered custom dashboard tabs keyed by id (snapshot)."""
        return dict(self._dashboard_tabs)

    @property
    def log(self) -> RunLog:
        """This run's log (the AI reads its JSONL, never the DB)."""
        return self._log

    @property
    def data_root(self) -> Path:
        """Resolved local data root for this pipeline."""
        return self._data_root

    @property
    def tablesets(self) -> dict[str, TableSet]:
        """Registered TableSets keyed by name (snapshot)."""
        return dict(self._tablesets)

    def register_asset_resolver(self, resolver: AssetResolver) -> AssetResolver:
        """Register a custom asset resolver (newest resolver takes precedence)."""
        for method_name in ("handles", "resolve_handle", "missing_reason", "touched_databases"):
            if not callable(getattr(resolver, method_name, None)):
                raise TypeError(f"asset resolver must implement {method_name}()")
        self._asset_resolvers.insert(0, resolver)
        return resolver

    def asset_resolver_for(self, asset: Any) -> AssetResolver | None:
        """Return the first resolver that handles ``asset`` (or None)."""
        for resolver in self._asset_resolvers:
            if resolver.handles(asset):
                return resolver
        return None

    @property
    def asset_resolvers(self) -> tuple[AssetResolver, ...]:
        """Registered resolver chain (snapshot, highest precedence first)."""
        return tuple(self._asset_resolvers)

    def register_link_resolver(self, resolver: ExternalLinkResolver) -> ExternalLinkResolver:
        """Register an external-identifier URL resolver (newest takes precedence)."""
        if not callable(getattr(resolver, "resolve_url", None)):
            raise TypeError("link resolver must implement resolve_url()")
        self._link_resolvers.insert(0, resolver)
        return resolver

    @property
    def link_resolvers(self) -> tuple[ExternalLinkResolver, ...]:
        """Registered external-link resolvers (snapshot, highest precedence first)."""
        return tuple(self._link_resolvers)

    def resolve_external_url(
        self,
        key: str,
        value: Any,
        *,
        dev_mode: bool | None = None,
    ) -> str | None:
        """Resolve an engine/provider identifier to a clickable external URL."""
        effective_dev = self._dev_mode if dev_mode is None else bool(dev_mode)
        return resolve_external_url(
            self._link_resolvers,
            key,
            value,
            dev_mode=effective_dev,
        )

    def tableset(self, name: str) -> TableSet:
        """Public lookup: the registered tableset (fail-loud on unknown)."""
        try:
            return self._tablesets[name]
        except KeyError:
            known = sorted(self._tablesets) or ["<none registered>"]
            raise ValueError(f"unknown tableset {name!r}: registered: {known}") from None

    def media_archive(self, archive_id: str) -> _media.MediaArchive:
        """Public lookup: the registered media archive (fail-loud on unknown)."""
        try:
            return self._archives[archive_id]
        except KeyError:
            known = sorted(self._archives) or ["<none registered>"]
            raise ValueError(f"unknown media archive {archive_id!r}: registered: {known}") from None

    @property
    def cloud_folders(self) -> list[CloudFolder]:
        """Registered folders in registration order (read-only snapshot)."""
        return list(self._folders)

    def cloud_folder(self, local_name: str) -> CloudFolder:
        """Public lookup by folder dir name (dev-aware, e.g. ``gdrive-dev``)."""
        for folder in self._folders:
            if Path(folder.local_dir).name == local_name:
                return folder
        known = [Path(f.local_dir).name for f in self._folders] or ["<none registered>"]
        raise ValueError(f"unknown cloud folder {local_name!r}: registered: {known}")

    @property
    def dev_mode(self) -> bool:
        """Dev routing switch (local-only everywhere when True)."""
        return self._dev_mode

    def register_site_config(self, site_config: SiteConfig) -> SiteConfig:
        """Register the frozen sitewide identity/rules object."""
        if not isinstance(site_config, SiteConfig):
            raise ValueError("register_site_config expects a SiteConfig instance")
        self._site_config = site_config
        return site_config

    @property
    def site_config(self) -> SiteConfig:
        """Registered SiteConfig, or a minimal default when none is registered."""
        if self._site_config is not None:
            return self._site_config
        return SiteConfig(org_name="eco_pipeline", client_repo="local/local")

    def get_client_repo_name(self) -> str:
        """Registered client repo slug (raises when SiteConfig is unregistered)."""
        if self._site_config is None:
            raise RuntimeError("SiteConfig is not registered; call register_site_config first")
        return self._site_config.client_repo

    def get_eco_pipeline_repo_name(self) -> str:
        """Engine repo slug from SiteConfig (defaults to canonical upstream)."""
        if self._site_config is not None:
            return self._site_config.eco_pipeline_repo
        return "uncountableuk/eco_pipeline"

    def _check_tableset_name_free(self, name: str) -> None:
        if name in self._tablesets:
            raise ValueError(f"tableset {name!r} already registered")

    def _note_tableset(self, tableset: TableSet) -> None:
        if tableset.name in self._tablesets:
            raise ValueError(f"tableset {tableset.name!r} already registered")
        self._tablesets[tableset.name] = tableset
        self._order = None

    def database(self, name: str) -> Database:
        """Public lookup for a registered Database."""
        try:
            return self._databases[name]
        except KeyError:
            known = sorted(self._databases) or ["<none registered>"]
            raise ValueError(f"unknown database {name!r}: registered: {known}") from None

    @property
    def databases(self) -> dict[str, Database]:
        """Registered Databases by name (snapshot)."""
        return dict(self._databases)

    def local_file(
        self, rel_path: str | Path, *, repo_static: Path | str | None = None
    ) -> LocalFile:
        """Declare a purely local file asset (or read-only repo static file)."""
        return LocalFile(
            rel_path,
            data_root=self._data_root,
            dev_mode=self._dev_mode,
            repo_static=repo_static,
        )

    def local_dir(self, rel_path: str | Path, *, repo_static: Path | str | None = None) -> LocalDir:
        """Declare a purely local directory asset (or read-only repo static dir)."""
        return LocalDir(
            rel_path,
            data_root=self._data_root,
            dev_mode=self._dev_mode,
            repo_static=repo_static,
        )

    def _factory_for(
        self,
        *,
        publish: bool,
        github_repo: str | None,
        github_token: str | None,
        code_repo_path: str | Path | None,
        owner: str,
        gzip_level: int = 6,
        content_hash_fn: Callable[[Path], str] | None = None,
        can_publish_fn: Callable[[Path], bool] | None = None,
        snapshot_cadence_days: int | None = 7,
    ) -> ReleaseAdapterFactory:
        """Factory for one lifecycle: injected seam wins, else the production fallback.

        Mirrors the tableset rule so media shards behave identically: publishing
        needs repo + token (fail loudly otherwise), non-publishing stays local.
        Media archives pass ``gzip_level=1`` (JPEG blobs) and
        ``snapshot_cadence_days=None`` (rolling release only).
        """
        if self._factory is not None:
            return self._factory
        if publish:
            if not github_repo or not github_token:
                raise ValueError(
                    f"{owner} sets publish_to_github=True: github_repo"
                    " and github_token are required"
                )
            from eco_pipeline.rawstore import default_can_publish, default_content_hash

            return _ConnectFactory(
                self._data_root,
                github_repo,
                github_token,
                code_repo_path or ".",
                self._dev_mode,
                log=self._log,
                gzip_level=gzip_level,
                content_hash_fn=content_hash_fn
                if content_hash_fn is not None
                else default_content_hash,
                can_publish_fn=can_publish_fn
                if can_publish_fn is not None
                else default_can_publish,
                snapshot_cadence_days=snapshot_cadence_days,
            )
        return _LocalFactory(self._data_root, dev_mode=self._dev_mode)

    def _build_handle(
        self,
        db_id: str,
        *,
        publish: bool,
        github_repo: str | None,
        github_token: str | None,
        code_repo_path: str | Path | None,
    ) -> ReleaseAdapter:
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        return self._factory_for(
            publish=publish,
            github_repo=github_repo,
            github_token=github_token,
            code_repo_path=code_repo_path,
            owner=f"tableset db_id {db_id!r}",
        )(db_id)

    def register_database(
        self,
        name: str,
        *,
        db_id: str,
        publish_to_github: bool = False,
        github_repo: str | None = None,
        github_token: str | None = None,
        code_repo_path: str | Path | None = None,
        media_archive: _media.MediaArchive | None = None,
    ) -> Database:
        """Register a physical database lifecycle; TableSets register inside it."""
        if name in self._databases:
            raise ValueError(f"database {name!r} already registered")
        if publish_to_github and github_repo is None and self._site_config is not None:
            github_repo = self.get_client_repo_name()
        if publish_to_github and not self._dev_mode and self._factory is None:
            _require_clean_tree(code_repo_path, f"database {name!r}")
        handle = self._build_handle(
            db_id,
            publish=publish_to_github,
            github_repo=github_repo,
            github_token=github_token,
            code_repo_path=code_repo_path,
        )
        database = Database(
            name,
            db_id,
            handle,
            clock=self._clock or SystemClock(),
            log=self._log,
            code_commit=_git_head(code_repo_path),
            media_archive=media_archive,
            publish_to_github=publish_to_github,
            github_repo=github_repo,
            github_token=github_token,
            code_repo_path=code_repo_path,
            factory_injected=self._factory is not None,
            pipeline=self,
        )
        self._databases[name] = database
        return database

    def register_tableset(
        self,
        name: str,
        *,
        db_id: str,
        publish_to_github: bool = False,
        github_repo: str | None = None,
        github_token: str | None = None,
        code_repo_path: str | Path | None = None,
        media_archive: _media.MediaArchive | None = None,
    ) -> TableSet:
        """Legacy flat registration: one TableSet backed by its own Database."""
        if name in self._tablesets:
            raise ValueError(f"tableset {name!r} already registered")
        if publish_to_github and github_repo is None and self._site_config is not None:
            github_repo = self.get_client_repo_name()
        if publish_to_github and not self._dev_mode and self._factory is None:
            _require_clean_tree(code_repo_path, f"tableset {name!r}")
        handle = self._build_handle(
            db_id,
            publish=publish_to_github,
            github_repo=github_repo,
            github_token=github_token,
            code_repo_path=code_repo_path,
        )
        database = Database(
            name,
            db_id,
            handle,
            clock=self._clock or SystemClock(),
            log=self._log,
            code_commit=_git_head(code_repo_path),
            media_archive=media_archive,
            publish_to_github=publish_to_github,
            github_repo=github_repo,
            github_token=github_token,
            code_repo_path=code_repo_path,
            factory_injected=self._factory is not None,
            pipeline=self,
        )
        self._databases[name] = database
        tableset = cast(TableSet, database._register_legacy_tableset(name))
        self._tablesets[name] = tableset
        self._order = None
        return tableset

    def register_media_archive(
        self,
        archive_id: str,
        *,
        publish_to_github: bool = False,
        source_adapter: MediaSourceAdapter | None = None,
        placeholders_dir: str | Path | None = None,
        default_placeholder: str | None = None,
        max_archive_bytes: int = 1_000_000_000,
        github_repo: str | None = None,
        github_token: str | None = None,
        code_repo_path: str | Path | None = None,
        release_adapter_factory: ReleaseAdapterFactory | None = None,
    ) -> _media.MediaArchive:
        """Declare a size-rolling blob archive."""
        if archive_id in self._archives:
            raise ValueError(f"media archive {archive_id!r} already registered")
        if not _DB_ID_RE.match(archive_id):
            raise ValueError(
                f"invalid archive_id {archive_id!r}: use lowercase letters, digits, dashes"
            )
        if publish_to_github and github_repo is None and self._site_config is not None:
            github_repo = self.get_client_repo_name()
        if (
            publish_to_github
            and not self._dev_mode
            and self._factory is None
            and release_adapter_factory is None
        ):
            _require_clean_tree(code_repo_path, f"media archive {archive_id!r}")
        if placeholders_dir is not None and not Path(placeholders_dir).is_absolute():
            if self._dev_mode:
                parts = Path(placeholders_dir).parts
                if parts and not parts[0].endswith("-dev"):
                    placeholders_dir = Path(parts[0] + "-dev", *parts[1:])
            placeholders_dir = self._data_root / placeholders_dir
        if release_adapter_factory is None:
            release_adapter_factory = self._factory_for(
                publish=publish_to_github,
                github_repo=github_repo,
                github_token=github_token,
                code_repo_path=code_repo_path,
                owner=f"media archive {archive_id!r}",
                gzip_level=1,  # JPEG blobs barely compress; don't burn CPU on level 9
                snapshot_cadence_days=None,  # shards are append-only: rolling release only
            )
        archive = _media.MediaArchive(
            archive_id,
            publish_to_github=publish_to_github,
            source_adapter=source_adapter,
            placeholders_dir=placeholders_dir,
            default_placeholder=default_placeholder,
            max_archive_bytes=max_archive_bytes,
            release_adapter_factory=release_adapter_factory,
        )
        archive.code_repo_path = code_repo_path
        archive.github_repo = github_repo
        archive.github_token = github_token
        archive.factory_injected = release_adapter_factory is not None or self._factory is not None
        self._archives[archive_id] = archive
        return archive

    def register_cloud_folder(
        self,
        provider: CloudProvider,
        local_dir: str | Path,
        remote_id: str,
        *,
        sync_type: SyncType = "twoway",
        dev_remote_id: str | None = None,
        deferred_subdirs: Sequence[str] = (),
    ) -> CloudFolder:
        """Register a synced tree; paths resolve under the data root."""
        folder = CloudFolder(
            provider,
            local_dir,
            remote_id,
            data_root=self._data_root,
            sync_type=sync_type,
            dev_remote_id=dev_remote_id,
            deferred_subdirs=deferred_subdirs,
            dev_mode=self._dev_mode,
        )
        binder = getattr(provider, "bind_runner", None)
        if binder is not None:
            binder(self._sync_runner)
        self._folders.append(folder)
        return folder

    def register_google_auth(
        self,
        name: str,
        *,
        client_id: str = "",
        client_secret: str = "",
        oauth_token_b64: str = "",
        oauth_token: str = "",
    ) -> GoogleOAuth:
        """Register a named GoogleOAuth handle bound to this run's log/clock."""
        if not name:
            raise ValueError("register_google_auth needs a non-empty name")
        if name in self._google_auths:
            raise ValueError(f"google auth {name!r} already registered")
        auth = GoogleOAuth(
            client_id=client_id,
            client_secret=client_secret,
            oauth_token_b64=oauth_token_b64,
            oauth_token=oauth_token,
            log=self._log,
            clock=self._clock,
        )
        self._google_auths[name] = auth
        return auth

    def google_auth(self, name: str) -> GoogleOAuth:
        """Public lookup for a registered GoogleOAuth handle (fail-loud)."""
        try:
            return self._google_auths[name]
        except KeyError:
            known = sorted(self._google_auths) or ["<none registered>"]
            raise ValueError(f"unknown google auth {name!r}: registered: {known}") from None

    @property
    def google_auths(self) -> dict[str, GoogleOAuth]:
        """Registered GoogleOAuth handles keyed by registration name."""
        return dict(self._google_auths)

    def set_tableset_order(self, *names: str) -> None:
        """Pin execution order; default is registration order."""
        unknown = [name for name in names if name not in self._tablesets]
        if unknown:
            raise ValueError(f"unknown tableset(s) in order: {unknown}")
        if set(names) != set(self._tablesets):
            raise ValueError("tableset order must list every registered tableset exactly once")
        self._order = list(names)

    def _ordered_tablesets(self) -> list[TableSet]:
        if self._order is None:
            return list(self._tablesets.values())
        return [self._tablesets[name] for name in self._order]

    # -- configuration, steps and workflows -------------------------------

    def _store(self) -> ConfigStore:
        if self._config_store is None:
            self._config_store = ConfigStore(self._state_root, dev_mode=self._dev_mode)
        return self._config_store

    def _now_iso(self) -> str:
        clock = self._clock or SystemClock()
        return clock.utcnow().isoformat()

    def _index_step(self, step: Any) -> None:
        for field_name, field_spec in step.config.items():
            existing = self._step_fields.get(field_name)
            if existing is not None:
                ensure_config_field_compatible(existing, field_spec)
            else:
                self._step_fields[field_name] = field_spec
        existing_step = self._steps.get(step.name)
        if existing_step is not None and existing_step is not step:
            raise ConfigRegistrationError(f"step {step.name!r} already registered")
        self._steps[step.name] = step

    def register_step(self, step: Any) -> Any:
        """Register a standalone Step and enforce global config-key consistency."""
        self._index_step(step)
        return step

    def register_workflow(self, workflow: Any) -> Any:
        """Register a Workflow, flattening and validating its config schema."""
        from eco_pipeline.workflow import Workflow

        if not isinstance(workflow, Workflow):
            raise ValueError("register_workflow expects a Workflow instance")
        if workflow.name in self._workflows:
            raise ConfigRegistrationError(f"workflow {workflow.name!r} already registered")
        for step in workflow.steps:
            self._index_step(step)
        self._workflows[workflow.name] = workflow
        object.__setattr__(workflow, "_pipeline", self)
        return workflow

    def workflow(self, name: str) -> Any:
        """Public lookup for a registered Workflow (fail-loud)."""
        try:
            return self._workflows[name]
        except KeyError:
            known = sorted(self._workflows) or ["<none registered>"]
            raise ValueError(f"unknown workflow {name!r}: registered: {known}") from None

    @property
    def workflows(self) -> dict[str, Any]:
        """Registered Workflows keyed by name (snapshot)."""
        return dict(self._workflows)

    @property
    def steps(self) -> dict[str, Any]:
        """Registered Steps keyed by name (snapshot)."""
        return dict(self._steps)

    def _scope_steps(self, workflow: str | None = None) -> list[Any]:
        if workflow is None:
            return list(self._steps.values())
        return list(self.workflow(workflow).steps)

    def _parse_config_keys(
        self, updates: Mapping[str, Any], scope_steps: Sequence[Any]
    ) -> list[tuple[Any, str, Any]]:
        by_name = {step.name: step for step in scope_steps}
        targets: list[tuple[Any, str, Any]] = []
        for key, raw in updates.items():
            if not isinstance(key, str) or not key:
                raise UnknownConfigKeyError(f"invalid config key {key!r}")
            if "." in key:
                step_name, field_name = key.split(".", 1)
                step = by_name.get(step_name)
                if step is None:
                    raise UnknownConfigKeyError(f"unknown step {step_name!r} in config key {key!r}")
                if field_name not in step.config:
                    raise UnknownConfigKeyError(f"unknown config key {key!r} on step {step_name!r}")
                targets.append((step, field_name, raw))
                continue
            declaring = [step for step in scope_steps if key in step.config]
            if not declaring:
                raise UnknownConfigKeyError(f"unknown config key {key!r}")
            for step in declaring:
                targets.append((step, key, raw))
        return targets

    def _resolve_step_config(
        self,
        step: Any,
        store_values: Mapping[tuple[str, str], Any],
        overrides: Mapping[tuple[str, str], Any],
    ) -> StepConfig:
        clock = self._clock or SystemClock()
        values: dict[str, Any] = {}
        for field_name, field_spec in step.config.items():
            value = resolve_config_value(field_spec, field_spec.default, clock=clock)
            pair = (step.name, field_name)
            if pair in store_values:
                value = resolve_config_value(field_spec, store_values[pair], clock=clock)
            if pair in overrides:
                value = resolve_config_value(field_spec, overrides[pair], clock=clock)
            values[field_name] = value
        return StepConfig(step.name, values, schema=step.config)

    def _resolve_workflow_configs(
        self,
        workflow: Any,
        overrides: Mapping[str, Any] | None = None,
    ) -> dict[str, StepConfig]:
        store_values = self._store().raw_values()
        targets = self._parse_config_keys(overrides or {}, list(workflow.steps))
        override_map = {(step.name, key): raw for step, key, raw in targets}
        return {
            step.name: self._resolve_step_config(step, store_values, override_map)
            for step in workflow.steps
        }

    def _missing_required(self, workflow: Any, configs: Mapping[str, StepConfig]) -> list[str]:
        missing: list[str] = []
        for step in workflow.steps:
            cfg = configs[step.name]
            for field_name, field_spec in step.config.items():
                value = cfg[field_name]
                if field_spec.required and (value is None or value == "" or value == ()):
                    missing.append(f"{step.name}.{field_name}")
        return missing

    def get_config(self, workflow: str | None = None) -> dict[str, dict[str, Any]]:
        """Effective resolved config values per step (overrides not applied)."""
        steps = self._scope_steps(workflow)
        store_values = self._store().raw_values()
        return {
            step.name: dict(self._resolve_step_config(step, store_values, {})) for step in steps
        }

    def set_config(self, updates: Mapping[str, Any]) -> None:
        """Validate and persist operator config overrides in ConfigStore."""
        targets = self._parse_config_keys(updates, list(self._steps.values()))
        clock = self._clock or SystemClock()
        pending: dict[tuple[str, str], Any] = {}
        for step, field_name, raw in targets:
            field_spec = step.config[field_name]
            date_token = (
                raw.strip().lower() if field_spec.type == "date" and isinstance(raw, str) else None
            )
            if date_token in ("today", "start_of_year"):
                value: Any = date_token
            else:
                value = resolve_config_value(field_spec, raw, clock=clock)
            if field_spec.required and (value is None or value == "" or value == ()):
                raise MissingRequiredConfigError(
                    f"required config {step.name}.{field_name} cannot be empty"
                )
            pending[(step.name, field_name)] = value
        if not pending:
            return
        self._store().set_values(pending, updated_at=self._now_iso())
        updated = sorted(f"{step_name}.{key}" for step_name, key in pending)
        self._log.info(
            "CONFIG_UPDATED",
            f"updated {len(updated)} config value(s)",
            {"updated": updated},
        )

    def reset_config(self, *keys: str, all: bool = False) -> None:
        """Clear persisted overrides (specific keys or every stored row)."""
        store = self._store()
        if all:
            removed = store.clear()
            self._log.info(
                "CONFIG_UPDATED",
                f"reset {removed} config value(s)",
                {"reset": "all", "removed": removed},
            )
            return
        if not keys:
            raise ValueError("reset_config needs at least one key or all=True")
        scope_steps = list(self._steps.values())
        step_names = {step.name for step in scope_steps}
        stored = store.raw_values()
        victims: list[tuple[str, str]] = []
        for key in keys:
            if "." in key:
                step_name, field_name = key.split(".", 1)
                if step_name not in step_names:
                    raise UnknownConfigKeyError(f"unknown step {step_name!r} in config key {key!r}")
                victims.append((step_name, field_name))
                continue
            declaring = [step for step in scope_steps if key in step.config]
            stale_steps = [pair for pair in stored if pair[1] == key]
            if not declaring and not stale_steps:
                raise UnknownConfigKeyError(f"unknown config key {key!r}")
            for step in declaring:
                victims.append((step.name, key))
            victims.extend(stale_steps)
        unique = list(dict.fromkeys(victims))
        removed = store.delete_keys(unique)
        self._log.info(
            "CONFIG_UPDATED",
            f"reset {removed} config value(s)",
            {"reset": sorted(keys), "removed": removed},
        )

    def _step_cache(
        self,
        step: Any,
        config: StepConfig,
        *,
        no_cache: bool,
        ephemeral_outputs: bool,
    ) -> StepCache:
        site = self.site_config
        salt = hashlib.sha256(f"{site.digest()}:{config.digest()}".encode()).hexdigest()
        return StepCache(
            self._state_root,
            dev_mode=self._dev_mode,
            step_name=step.name,
            salt=salt,
            no_cache=no_cache,
            verify_output_paths=not ephemeral_outputs,
            clock=self._clock,
            log=self._log,
        )

    def run_workflow(
        self,
        name: str,
        *,
        overrides: Mapping[str, Any] | None = None,
        no_cache: bool = False,
        ephemeral_outputs: bool = False,
        strict_quarantine: bool = False,
        summary_out: str | Path | None = None,
    ) -> dict[str, Any]:
        """Execute a registered Workflow through the six-phase runner."""
        from eco_pipeline.workflow import WorkflowRunner

        workflow = self.workflow(name)
        runner = WorkflowRunner(self, workflow)
        return cast(
            dict[str, Any],
            runner.run(
                overrides=overrides,
                no_cache=no_cache,
                ephemeral_outputs=ephemeral_outputs,
                strict_quarantine=strict_quarantine,
                summary_out=summary_out,
            ),
        )

    def sync_cloud_folders(self) -> None:
        """Pull side at run start, per folder."""
        with self._log.span("sync"):
            for folder in self._folders:
                folder.pull()

    def _push_routine(self, include_deferred: bool) -> None:
        for folder in self._folders:
            folder.push(include_deferred=include_deferred)

    def run_all(self, tablesets: Sequence[str] | None = None) -> None:
        """Optional bundle sharing the explicit code path: sync → tablesets → sync."""
        self.sync_cloud_folders()
        try:
            if tablesets is None:
                selected = self._ordered_tablesets()
            else:
                unknown = [n for n in tablesets if n not in self._tablesets]
                if unknown:
                    raise ValueError(f"unknown tableset(s): {unknown}")
                selected = [self._tablesets[name] for name in tablesets]
            for tableset in selected:
                tableset.load_all()
        finally:
            try:
                with self._log.span("exit_sync"):
                    self._push_routine(include_deferred=False)
            except Exception:  # noqa: S110 - span_error recorded above; never mask the original
                pass

    def publish_outputs(self) -> None:
        """Guarded publish: every tableset consumable, then push incl. deferred."""
        bad = sorted(name for name, ts in self._tablesets.items() if not ts.is_consumable())
        if bad:
            raise ValueError(f"refusing to publish: tableset(s) not consumable: {bad}")
        self._push_routine(include_deferred=True)

    def prune_remote_logs(
        self, *, retention_days: int | None = None, retention_runs: int | None = None
    ) -> list[str]:
        """Delete remote log files beyond the retention window; return deleted rel paths.

        Only logs under a registered synced folder can be pruned remotely —
        otherwise fail loudly (misconfiguration, never silent local-only).
        Mirrors ``RunLog.prune`` victims so both ends apply the same rule.
        """
        logs_dir = self._log.logs_dir
        holder = next(
            (
                folder
                for folder in self._folders
                if logs_dir == folder.local_dir or folder.local_dir in logs_dir.parents
            ),
            None,
        )
        if holder is None:
            raise ValueError(
                f"cannot prune remote logs: {logs_dir} is under no registered cloud folder"
            )
        names = sorted(p.name for p in logs_dir.glob("*.jsonl"))
        clock_now = self._clock.utcnow() if self._clock is not None else None
        now = clock_now if clock_now is not None else datetime.now(UTC)
        _survivors, victims = retention_split(
            names,
            now,
            retention_days if retention_days is not None else self._log.retention_days,
            retention_runs if retention_runs is not None else self._log.retention_runs,
        )
        deleted = []
        for victim in victims:
            rel = (logs_dir / victim).relative_to(holder.local_dir).as_posix()
            holder.provider.delete_remote(holder.remote_id, rel)
            deleted.append(rel)
        if deleted:
            self._log.info("LOG_PRUNED", f"pruned {len(deleted)} remote logs", {"deleted": deleted})
        return deleted

    def prune_remote_dir(self, folder: Any, rel_subdir: str, keep: Sequence[str]) -> list[str]:
        """Prune a published output subdir to match local (copy never deletes).

        ``rel_subdir`` is folder-relative (e.g. ``output/record_office_data``);
        ``keep`` holds posix rel paths under it (basenames for flat dirs).
        Returns folder-relative deleted paths. Never touches local files.
        """
        cleaned = (rel_subdir or "").strip().strip("/")
        if not cleaned or cleaned in (".", "/"):
            raise ValueError(f"refusing to prune drive root: {rel_subdir!r}")
        parts = cleaned.split("/")
        if not all(part not in ("", ".", "..") for part in parts):
            raise ValueError(f"refusing to prune unsafe subdir: {rel_subdir!r}")
        resolved = (Path(folder.local_dir) / cleaned).resolve()
        try:
            resolved.relative_to(Path(folder.local_dir).resolve())
        except ValueError:
            raise ValueError(
                f"cannot prune {rel_subdir!r}: escapes folder {folder.local_dir}"
            ) from None
        keep_set = {k.strip().lstrip("./").replace("\\", "/") for k in keep if k.strip()}
        if any(not k or k in (".", "/") or ".." in k.split("/") for k in keep_set):
            raise ValueError("refusing to prune with unsafe keep entry")
        remote = folder.provider.list_remote_files(folder.remote_id, cleaned)
        victims = sorted(n for n in remote if n not in keep_set)
        deleted = []
        for victim in victims:
            if not victim or victim in (".", "/") or ".." in victim.split("/"):
                continue
            rel = f"{cleaned}/{victim}"
            folder.provider.delete_remote(folder.remote_id, rel)
            deleted.append(rel)
        if deleted:
            self._log.info(
                "PRUNE_REMOTE",
                f"pruned {len(deleted)} stale files from {cleaned}",
                {"deleted": deleted},
            )
        return deleted

    def is_consumable(self) -> bool:
        """All tablesets consumable."""
        return all(ts.is_consumable() for ts in self._tablesets.values())

    def describe(self, dev_mode: bool | None = None, *, dashboard_base: str | None = None) -> str:
        """Deterministic Markdown + Mermaid topology description."""
        from eco_pipeline.describe import describe_pipeline

        return describe_pipeline(self, dev_mode=dev_mode, dashboard_base=dashboard_base)


__all__ = ["Pipeline"]
