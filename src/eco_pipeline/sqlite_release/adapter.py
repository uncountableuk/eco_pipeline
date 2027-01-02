"""SQLite Release Adapter: facade over Git-tracked GitHub Releases sync.

``SQLiteReleaseAdapter.connect(...)`` is the sole public entry point.
``__init__`` does pure attribute wiring only — no disk, Git, or network
I/O — so every side effect lives in an explicit lifecycle method and is
testable in isolation.
"""

from __future__ import annotations

import contextlib
import json
import re
import shutil
import sqlite3
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .exceptions import (
    ChecksumMismatchError,
    DatabaseNotFoundError,
    DevModeError,
    DevModeRequiredError,
    DirtyGitRepoError,
    RemoteConflictError,
    StaleCodeError,
)
from .file_archive import _FileArchiveManager
from .git_inspector import _GitInspector
from .github_client import _GitHubReleaseClient
from .state_tracker import _StateTracker
from .types import AdapterStatus, ReleaseInfo, ReleaseMetadata

_DB_ID_RE = re.compile(r"^[a-z0-9-]+$")
_SNAPSHOT_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")


def _utc_now_iso() -> str:
    """Current UTC time as ISO-8601 with ``+00:00`` offset (spec §2)."""
    return datetime.now(UTC).isoformat()


def _parse_released_on(value: str) -> datetime:
    """Parse a manifest timestamp (tolerates a trailing ``Z``)."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class SQLiteReleaseAdapter:
    """Durable local SQLite database synced via GitHub Releases."""

    def __init__(
        self,
        *,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int | None = 7,
        github_token: str,
        code_repo_path: Path | str,
        dev_mode: bool = False,
        api_base: str | None = None,
        log: Any = None,
        sync_ttl_seconds: float = 300.0,
        gzip_level: int = 6,
        content_hash_fn: Callable[[Path], str] | None = None,
        can_publish_fn: Callable[[Path], bool] | None = None,
    ) -> None:
        """Wire attributes and collaborators; performs no I/O.

        ``api_base`` is a test-only seam (points the client at a fake
        server); production leaves it None (``https://api.github.com``).
        ``log`` (a ``RunLog``-shaped sink) receives upload/download and
        deferral events; ``sync_ttl_seconds`` coalesces repeated syncs.
        ``content_hash_fn`` computes the snapshot-gating content hash
        (defaults to the full-DB hash); ``can_publish_fn`` gates
        publishing (defaults to always). ``min_days_between_releases=None``
        disables dated snapshots (rolling release only).
        """
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        if min_days_between_releases is not None and min_days_between_releases < 0:
            raise ValueError("min_days_between_releases must be >= 0")
        self.db_path = Path(db_path)
        self.github_repo = github_repo
        self.db_id = db_id
        self.min_days_between_releases = min_days_between_releases
        self.github_token = github_token
        self.code_repo_path = Path(code_repo_path)
        self.dev_mode = dev_mode
        self.api_base = api_base or "https://api.github.com"
        self.git = _GitInspector(self.code_repo_path)
        self.files = _FileArchiveManager()
        self.state = _StateTracker()
        self._log = log
        self._sync_ttl_seconds = sync_ttl_seconds
        self._gzip_level = gzip_level
        self._content_hash_fn = content_hash_fn
        self._can_publish_fn = can_publish_fn
        self._last_synced_monotonic: float | None = None
        self._synced_etag: str | None = None
        self._hash_cache: dict[tuple[str, int, int], str] = {}
        self._gh_client: _GitHubReleaseClient | None = None
        self._deferred_pre_sha: str | None = None
        self._pending_bootstrap = False
        self._pending_create_if_missing = False

    @property
    def rolling_tag(self) -> str:
        """Rolling release tag holding the newest state (``{db_id}-latest``)."""
        return f"{self.db_id}-latest"

    @property
    def gz_asset_name(self) -> str:
        """Compressed database asset name (``{db_id}.sqlite.gz``)."""
        return f"{self.db_id}.sqlite.gz"

    @property
    def metadata_asset_name(self) -> str:
        """Manifest asset name (``{db_id}.metadata.json``)."""
        return f"{self.db_id}.metadata.json"

    @property
    def sidecar_path(self) -> Path:
        """Local sync-baseline file (``.{db_id}.state.json`` by the database)."""
        return self.db_path.parent / f".{self.db_id}.state.json"

    @property
    def sandbox_path(self) -> Path:
        """Dev-mode database copy (never published, never synced)."""
        return self.db_path.parent / ".dev_sandbox" / f"{self.db_id}.dev.sqlite"

    @property
    def active_db_path(self) -> Path:
        """Path the context managers yield: sandbox in dev, production otherwise."""
        return self.sandbox_path if self.dev_mode else self.db_path

    def snapshot_tag(self, date_str: str) -> str:
        """Immutable snapshot tag for a ``YYYY-MM-DD`` date (``{db_id}-{date}``)."""
        if not _SNAPSHOT_DATE_RE.match(date_str):
            raise ValueError(f"invalid snapshot date {date_str!r}: want YYYY-MM-DD")
        return f"{self.db_id}-{date_str}"

    def _client(self) -> _GitHubReleaseClient:
        """Shared transport for the adapter lifetime (pool persists across calls)."""
        if self._gh_client is None:
            self._gh_client = _GitHubReleaseClient(
                self.github_repo, self.github_token, self.api_base, log=self._log
            )
        return self._gh_client

    def close(self) -> None:
        """Drop pooled connections (releases TLS sockets held by the client)."""
        client, self._gh_client = self._gh_client, None
        if client is not None:
            for conn in list(client._pool.values()):
                with contextlib.suppress(Exception):
                    conn.close()
            client._pool.clear()

    def _log_event(self, code: str, message: str, data: dict[str, Any] | None = None) -> None:
        """Emit an engine log event when a RunLog is bound (silent otherwise)."""
        log = self._log
        if log is None:
            return
        level = "WARN" if code.endswith("RECOVERED") or "RATE_LIMIT" in code else "INFO"
        if level == "WARN":
            log.warn(code, message, data or {})
        else:
            log.info(code, message, data or {})

    def _sha_cached(self, path: Path | str) -> str:
        """SHA-256 with an (mtime_ns, size) cache: unchanged files are never re-hashed."""
        target = Path(path)
        try:
            stat = target.stat()
        except OSError:
            return self.files.sha256_file(target)
        key = (str(target), stat.st_mtime_ns, stat.st_size)
        digest = self._hash_cache.get(key)
        if digest is None:
            digest = self.files.sha256_file(target)
            self._hash_cache[key] = digest
        return digest

    @staticmethod
    def _asset_download_url(release: dict[str, object], name: str) -> str | None:
        """Download URL for a named asset (prefers the API ``url``).

        The API URL with ``Accept: application/octet-stream`` streams the
        bytes (following the signed redirect); ``browser_download_url``
        is the fallback. Both need the token on private repos.
        """
        assets = release.get("assets")
        if not isinstance(assets, list):
            return None
        for asset in assets:
            if isinstance(asset, dict) and asset.get("name") == name:
                url = asset.get("url") or asset.get("browser_download_url")
                return str(url) if url is not None else None
        return None

    def _fetch_metadata(
        self, client: _GitHubReleaseClient, release: dict[str, object]
    ) -> ReleaseMetadata:
        """Download and parse a release's manifest (``RemoteConflictError`` if absent)."""
        url = self._asset_download_url(release, self.metadata_asset_name)
        tag = release.get("tag_name", "?")
        if url is None:
            raise RemoteConflictError(f"remote release {tag} has no metadata manifest")
        with tempfile.TemporaryDirectory(prefix="eco-meta-") as tmpdir:
            dest = Path(tmpdir) / self.metadata_asset_name
            client.download_to(url, dest)
            return ReleaseMetadata.from_dict(json.loads(dest.read_text(encoding="utf-8")))

    def _fetch_db_to(
        self,
        dest: Path,
        client: _GitHubReleaseClient,
        release: dict[str, object],
        metadata: ReleaseMetadata,
    ) -> None:
        """Fetch, verify, and atomically install a release database at ``dest``."""
        gz_name = metadata.gz_asset or self.gz_asset_name
        url = self._asset_download_url(release, gz_name)
        if url is None:
            raise RemoteConflictError(
                f"remote release {release.get('tag_name', '?')} has no database {gz_name!r}"
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        # Stage beside `dest` (not system temp): `dest` may live on a different
        # volume (e.g. a data mount), and the final `os.replace` is only valid
        # — and atomic — within one filesystem.
        with tempfile.TemporaryDirectory(prefix="eco-dl-", dir=dest.parent) as tmpdir:
            gz_tmp = Path(tmpdir) / gz_name
            db_tmp = Path(tmpdir) / dest.name
            started = time.monotonic()
            client.download_to(url, gz_tmp)
            if self.files.sha256_file(gz_tmp) != metadata.sha256_compressed:
                raise ChecksumMismatchError(
                    f"compressed payload for {self.db_id} failed verification"
                )
            self.files.gunzip_file(gz_tmp, db_tmp)
            self.files.atomic_replace_with_verify(db_tmp, dest, metadata.sha256_uncompressed)
            tag = release.get("tag_name", "?")
            self._log_event(
                "RELEASE_DOWNLOADED",
                f"fetched {tag} ({gz_name})",
                {
                    "db_id": self.db_id,
                    "tag": tag if isinstance(tag, str) else "?",
                    "asset": gz_name,
                    "bytes": gz_tmp.stat().st_size,
                    "duration_ms": int((time.monotonic() - started) * 1000),
                },
            )

    def _download_release_db(
        self,
        client: _GitHubReleaseClient,
        release: dict[str, object],
        metadata: ReleaseMetadata,
    ) -> None:
        """Fetch, verify, and atomically install a release's database + sidecar."""
        self._fetch_db_to(self.db_path, client, release, metadata)
        self._write_sidecar(metadata)

    def _write_sidecar(self, metadata: ReleaseMetadata) -> None:
        """Record the synced/published baseline for conflict detection."""
        self.state.write(
            self.sidecar_path,
            {
                "base_released_on": metadata.released_on,
                "base_git_commit": metadata.git_commit,
                "base_sha256_uncompressed": metadata.sha256_uncompressed,
            },
        )

    def _publish_rolling(
        self,
        client: _GitHubReleaseClient,
        release: dict[str, object] | None,
        gz_path: Path | str,
        metadata: ReleaseMetadata,
    ) -> dict[str, object]:
        """Upload-first asset swap on the rolling release (never manifest-less).

        The new payload uploads under a content-hash name while the old assets
        stay readable; only then is the manifest swapped and superseded
        payloads pruned — a failed upload can never leave ``latest`` pointing
        at nothing.
        """
        started = time.monotonic()
        if release is None:
            release = client.create_release(
                self.rolling_tag,
                f"{self.db_id} latest snapshot",
                f"Rolling snapshot. SHA-256: {metadata.sha256_uncompressed}",
            )
        upload_url = str(release["upload_url"])
        gz_name = metadata.gz_asset or self.gz_asset_name
        client.upload_asset(upload_url, gz_name, gz_path, "application/gzip")
        with tempfile.TemporaryDirectory(prefix="eco-meta-") as tmpdir:
            meta_tmp = Path(tmpdir) / self.metadata_asset_name
            meta_tmp.write_text(json.dumps(metadata.to_dict(), indent=2) + "\n", encoding="utf-8")
            for asset in self._release_assets(release):
                if asset.get("name") == self.metadata_asset_name:
                    client.delete_asset(asset["id"])
            client.upload_asset(upload_url, self.metadata_asset_name, meta_tmp, "application/json")
            self._log_event(
                "RELEASE_UPLOADED",
                f"published {self.rolling_tag} ({gz_name})",
                {
                    "db_id": self.db_id,
                    "tag": self.rolling_tag,
                    "asset": gz_name,
                    "bytes": Path(gz_path).stat().st_size,
                    "duration_ms": int((time.monotonic() - started) * 1000),
                },
            )
        release = client.get_release_by_tag(self.rolling_tag) or release
        for asset in self._release_assets(release):
            name = asset.get("name")
            if (
                isinstance(asset.get("id"), int)
                and isinstance(name, str)
                and name.endswith(".sqlite.gz")
                and name != gz_name
            ):
                client.delete_asset(asset["id"])
        updated = client.get_release_by_tag(self.rolling_tag)
        return updated if updated is not None else release

    @staticmethod
    def _release_assets(release: dict[str, object]) -> list[dict[str, Any]]:
        assets = release.get("assets")
        if not isinstance(assets, list):
            return []
        return [a for a in assets if isinstance(a, dict)]

    def _maybe_snapshot(
        self,
        client: _GitHubReleaseClient,
        gz_path: Path | str,
        metadata: ReleaseMetadata,
    ) -> str | None:
        """Cut an immutable ``{db_id}-YYYY-MM-DD`` release when due; else None.

        Skips when the cadence has not elapsed AND when the content hash is
        identical to the newest dated snapshot (no change ⇒ no snapshot;
        falls back to full-DB comparison when either side lacks the hash).
        Only the newest dated tag is inspected. Never clobbers an existing
        tag. ``None`` cadence disables dated snapshots (rolling release only).
        """
        if self.min_days_between_releases is None:
            return None
        now = _parse_released_on(metadata.released_on)
        newest: str | None = None
        newest_release: dict[str, object] | None = None
        for release in client.list_releases():
            tag = release.get("tag_name")
            if (
                not isinstance(tag, str)
                or not tag.startswith(f"{self.db_id}-")
                or not _SNAPSHOT_DATE_RE.match(tag[len(self.db_id) + 1 :])
            ):
                continue
            if newest is None or tag > newest:
                newest = tag
                newest_release = release
        if newest is not None:
            last_meta: ReleaseMetadata | None = None
            if newest_release is not None:
                try:
                    last_meta = self._fetch_metadata(client, newest_release)
                except RemoteConflictError:
                    last_meta = None
            if last_meta is not None:
                if (now - _parse_released_on(last_meta.released_on)).days < (
                    self.min_days_between_releases or 0
                ):
                    return None
                local_hash = metadata.content_sha256
                remote_hash = last_meta.content_sha256
                if local_hash is not None and remote_hash is not None:
                    if local_hash == remote_hash:
                        return None
                elif last_meta.sha256_uncompressed == metadata.sha256_uncompressed:
                    return None
        tag = self.snapshot_tag(now.date().isoformat())
        if client.get_release_by_tag(tag) is not None:
            return None
        snapshot = client.create_release(
            tag,
            f"{self.db_id} snapshot {now.date().isoformat()}",
            f"SHA-256: {metadata.sha256_uncompressed}",
        )
        with tempfile.TemporaryDirectory(prefix="eco-meta-") as tmpdir:
            meta_tmp = Path(tmpdir) / self.metadata_asset_name
            meta_tmp.write_text(json.dumps(metadata.to_dict(), indent=2) + "\n", encoding="utf-8")
            upload_url = str(snapshot["upload_url"])
            snapshot_gz = metadata.gz_asset or self.gz_asset_name
            client.upload_asset(upload_url, snapshot_gz, gz_path, "application/gzip")
            client.upload_asset(upload_url, self.metadata_asset_name, meta_tmp, "application/json")
        return tag

    def _code_is_in_current_history(
        self,
        remote_commit: str,
        client: _GitHubReleaseClient,
    ) -> bool:
        """Check direct ancestry or provenance through an integrated merged PR."""
        if self.git.is_ancestor(remote_commit):
            return True
        for pull_request in client.list_pull_requests_for_commit(remote_commit):
            merged_at = pull_request.get("merged_at")
            merge_commit = pull_request.get("merge_commit_sha")
            if (
                isinstance(merged_at, str)
                and merged_at
                and isinstance(merge_commit, str)
                and self.git.is_ancestor(merge_commit)
            ):
                return True
        return False

    def _check_ancestry(
        self,
        remote_commit: str,
        tag: str,
        client: _GitHubReleaseClient,
    ) -> None:
        """Enforce production provenance without downloading on failure."""
        if not self._code_is_in_current_history(remote_commit, client):
            raise StaleCodeError(
                f"Local analysis repository at `{self.code_repo_path}` does not contain "
                f"release `{tag}` code commit `{remote_commit}` directly or through an "
                "associated merged PR in its HEAD history. Fetch the merged PR's base "
                "branch or check out a branch containing its merge commit; `git pull` "
                "on an unrelated/current feature branch may not resolve this."
            )

    # -- entry point -----------------------------------------------------

    @classmethod
    def connect(
        cls,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int | None = 7,
        github_token: str = "",
        code_repo_path: Path | str = ".",
        dev_mode: bool = False,
        create_if_missing: bool = False,
        api_base: str | None = None,
        log: Any = None,
        sync_ttl_seconds: float = 300.0,
        gzip_level: int = 6,
        content_hash_fn: Callable[[Path], str] | None = None,
        can_publish_fn: Callable[[Path], bool] | None = None,
    ) -> SQLiteReleaseAdapter:
        """Connect to a database, bootstrapping or syncing as needed.

        Production with a local database returns immediately (sync is
        deferred to ``read_path``/``read``/``write_path``/``write`` or an
        explicit ``sync()``). Production without one downloads
        ``{db_id}-latest`` (after the ancestry gate) or — with
        ``create_if_missing=True`` — creates a fresh empty database locally;
        the first ``save()`` with real changes publishes it.
        Dev mode resolves a semi-permanent sandbox copy and never touches
        the network for Git checks or publishing.
        """
        adapter = cls(
            db_path=db_path,
            github_repo=github_repo,
            db_id=db_id,
            min_days_between_releases=min_days_between_releases,
            github_token=github_token,
            code_repo_path=code_repo_path,
            dev_mode=dev_mode,
            api_base=api_base,
            log=log,
            sync_ttl_seconds=sync_ttl_seconds,
            gzip_level=gzip_level,
            content_hash_fn=content_hash_fn,
            can_publish_fn=can_publish_fn,
        )
        adapter._bootstrap(create_if_missing)
        return adapter

    @classmethod
    def lazy_connect(
        cls,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int | None = 7,
        github_token: str = "",
        code_repo_path: Path | str = ".",
        dev_mode: bool = False,
        create_if_missing: bool = False,
        api_base: str | None = None,
        log: Any = None,
        sync_ttl_seconds: float = 300.0,
        gzip_level: int = 6,
        content_hash_fn: Callable[[Path], str] | None = None,
        can_publish_fn: Callable[[Path], bool] | None = None,
    ) -> SQLiteReleaseAdapter:
        """Build a deferred adapter: no I/O until a real path/publish operation."""
        adapter = cls(
            db_path=db_path,
            github_repo=github_repo,
            db_id=db_id,
            min_days_between_releases=min_days_between_releases,
            github_token=github_token,
            code_repo_path=code_repo_path,
            dev_mode=dev_mode,
            api_base=api_base,
            log=log,
            sync_ttl_seconds=sync_ttl_seconds,
            gzip_level=gzip_level,
            content_hash_fn=content_hash_fn,
            can_publish_fn=can_publish_fn,
        )
        adapter._pending_bootstrap = True
        adapter._pending_create_if_missing = create_if_missing
        return adapter

    def _bootstrap(self, create_if_missing: bool) -> None:
        """Resolve local state: seed/copy in dev, download/bootstrap in prod."""
        if self.dev_mode:
            self._connect_dev(create_if_missing)
            return
        if self.db_path.exists():
            return
        client = self._client()
        release = client.get_release_by_tag(self.rolling_tag)
        if release is None:
            if not create_if_missing:
                raise DatabaseNotFoundError(
                    f"no local database at {self.db_path} and no remote "
                    f"release `{self.rolling_tag}` in {self.github_repo}"
                )
            if not self.git.is_clean():
                raise DirtyGitRepoError(
                    f"refusing to bootstrap from {self.code_repo_path}: dirty tree"
                )
            # Silent local create only: the first save() with real changes
            # publishes. Publishing an empty DB here would spam a release
            # per touched shard on every fresh backfill.
            self.files.create_empty_db(self.db_path)
            return
        metadata = self._fetch_metadata(client, release)
        self._check_ancestry(metadata.git_commit, self.rolling_tag, client)
        self._download_release_db(client, release, metadata)
        self._last_synced_monotonic = time.monotonic()
        try:
            _, etag = client.get_release_with_etag(self.rolling_tag)
            self._synced_etag = etag
        except Exception:
            self._synced_etag = None

    def _ensure_bootstrapped(self) -> None:
        if not self._pending_bootstrap:
            return
        create = self._pending_create_if_missing
        self._pending_bootstrap = False
        try:
            self._bootstrap(create)
        except Exception:
            self._pending_bootstrap = True
            raise

    def _connect_dev(self, create_if_missing: bool) -> None:
        """Resolve the sandbox copy (no Git checks, no network for ancestry)."""
        if self.sandbox_path.exists():
            return
        self.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
        if self.db_path.exists():
            shutil.copy2(self.db_path, self.sandbox_path)
            return
        client = self._client()
        release = client.get_release_by_tag(self.rolling_tag)
        if release is not None:
            metadata = self._fetch_metadata(client, release)
            self._fetch_db_to(self.sandbox_path, client, release, metadata)
            return
        if not create_if_missing:
            raise DatabaseNotFoundError(
                f"no sandbox at {self.sandbox_path}, no local database at "
                f"{self.db_path}, and no remote release `{self.rolling_tag}`"
            )
        self.files.create_empty_db(self.sandbox_path)

    # -- explicit sync & save (production only) ----------------------------

    def sync(self) -> bool:
        """Pull the rolling release when the remote is newer; else False.

        Never destroys unpublished local work: when the remote is not
        newer than the sync baseline, the local file is left untouched.
        Repeat syncs within the TTL window are free (no calls); afterwards
        a conditional GET skips bodies on 304. A manifest-less remote is
        treated as unusable (warn + local-only) — ``save()`` repairs it.
        """
        if self.dev_mode:
            raise DevModeError("sync() is production-only; the sandbox never syncs")
        self._ensure_bootstrapped()
        now = time.monotonic()
        if (
            self._last_synced_monotonic is not None
            and now - self._last_synced_monotonic < self._sync_ttl_seconds
        ):
            return False
        client = self._client()
        if self._synced_etag is not None:
            release, etag = client.get_release_with_etag(
                self.rolling_tag, if_none_match=self._synced_etag
            )
            if release is None and etag is not None:
                # 304: remote unchanged since our baseline.
                self._last_synced_monotonic = now
                return False
            if etag is not None:
                self._synced_etag = etag
        else:
            release, etag = client.get_release_with_etag(self.rolling_tag)
            if etag is not None:
                self._synced_etag = etag
        if release is None:
            self._last_synced_monotonic = now
            return False
        if self._asset_download_url(release, self.metadata_asset_name) is None:
            orphan_gz = False
            for _asset in self._release_assets(release):
                if str(_asset.get("name", "")).endswith(".sqlite.gz"):
                    orphan_gz = True
                    break
            if not self.db_path.exists() and orphan_gz:
                raise RemoteConflictError(
                    f"remote {self.rolling_tag} has orphan payload assets and no "
                    "manifest; refusing to overwrite with a blank database"
                )
            self._log_event(
                "RELEASE_RECOVERED",
                f"remote {self.rolling_tag} has no manifest; syncing local-only",
                {"tag": self.rolling_tag},
            )
            self._last_synced_monotonic = now
            return False
        metadata = self._fetch_metadata(client, release)
        self._check_ancestry(metadata.git_commit, self.rolling_tag, client)
        if not self.db_path.exists():
            self._download_release_db(client, release, metadata)
            self._last_synced_monotonic = time.monotonic()
            return True
        if self._sha_cached(self.db_path) == metadata.sha256_uncompressed:
            self._write_sidecar(metadata)
            self._last_synced_monotonic = time.monotonic()
            return False
        sidecar = self.state.read(self.sidecar_path)
        if sidecar is not None:
            base_on = sidecar.get("base_released_on", "")
            if base_on and metadata.released_on <= base_on:
                self._last_synced_monotonic = time.monotonic()
                return False
        else:
            local_mtime = datetime.fromtimestamp(self.db_path.stat().st_mtime, tz=UTC)
            if metadata.released_on and _parse_released_on(metadata.released_on) <= local_mtime:
                self._last_synced_monotonic = time.monotonic()
                return False
        backup = self.db_path.with_name(self.db_path.name + ".bak")
        shutil.copy2(self.db_path, backup)
        self._download_release_db(client, release, metadata)
        self._last_synced_monotonic = time.monotonic()
        return True

    def save(self) -> ReleaseMetadata:
        """Checkpoint, publish the rolling release, and snapshot when due.

        Defers (no publish) while an ok=0 managed-unreceipted marker row is
        present — publishing it would expose a state the consumable predicate
        rejects. Recovers a manifest-less remote instead of bricking on it.
        """
        if self.dev_mode:
            raise DevModeError("save() is production-only; the sandbox never publishes")
        self._ensure_bootstrapped()
        if not self.git.is_clean():
            raise DirtyGitRepoError(f"refusing to publish from {self.code_repo_path}: dirty tree")
        if not self.db_path.exists():
            raise DatabaseNotFoundError(f"no local database at {self.db_path}")
        if self._can_publish_fn is not None and not self._can_publish_fn(self.db_path):
            self._log_event(
                "PUBLISH_DEFERRED",
                f"deferred publish of {self.db_id}: ok=0 managed write unreceipted",
                {"db_id": self.db_id},
            )
            return ReleaseMetadata(
                db_id=self.db_id,
                released_on=_utc_now_iso(),
                git_commit=self.git.head_commit(),
                sha256_uncompressed=self._sha_cached(self.db_path),
                sha256_compressed="",
                content_sha256=None,
            )
        self.files.wal_checkpoint(self.db_path)
        sha = self._sha_cached(self.db_path)
        content_hash = self._content_hash_fn(self.db_path) if self._content_hash_fn else None
        client = self._client()
        gz_name = f"{self.db_id}-{sha[:12]}.sqlite.gz"
        with tempfile.TemporaryDirectory(prefix="eco-save-") as tmpdir:
            gz_tmp = Path(tmpdir) / gz_name
            self.files.gzip_file(self.db_path, gz_tmp, level=self._gzip_level)
            metadata = ReleaseMetadata(
                db_id=self.db_id,
                released_on=_utc_now_iso(),
                git_commit=self.git.head_commit(),
                sha256_uncompressed=sha,
                sha256_compressed=self._sha_cached(gz_tmp),
                gz_asset=gz_name,
                content_sha256=content_hash,
            )
            remote = client.get_release_by_tag(self.rolling_tag)
            if (
                remote is not None
                and self._asset_download_url(remote, self.metadata_asset_name) is None
            ):
                self._recover_manifest_less(client, remote, gz_tmp, metadata)
            else:
                if remote is not None:
                    remote_meta = self._fetch_metadata(client, remote)
                    self._check_ancestry(remote_meta.git_commit, self.rolling_tag, client)
                    if remote_meta.released_on >= metadata.released_on:
                        raise RemoteConflictError(
                            f"remote `{self.rolling_tag}` ({remote_meta.released_on}) is not "
                            f"older than this save ({metadata.released_on}): clock skew or "
                            "a concurrent publisher"
                        )
                    sidecar = self.state.read(self.sidecar_path)
                    if (
                        sidecar is not None
                        and sidecar.get("base_sha256_uncompressed")
                        and sidecar["base_sha256_uncompressed"] != remote_meta.sha256_uncompressed
                    ):
                        raise RemoteConflictError(
                            f"remote `{self.rolling_tag}` changed since the last sync; "
                            "run sync() before save()"
                        )
                self._publish_rolling(client, remote, gz_tmp, metadata)
                self._maybe_snapshot(client, gz_tmp, metadata)
        self._write_sidecar(metadata)
        self._last_synced_monotonic = time.monotonic()
        try:
            _remote, _etag = client.get_release_with_etag(self.rolling_tag)
            if _etag is not None:
                self._synced_etag = _etag
        except Exception:
            self._synced_etag = None
        return metadata

    def _recover_manifest_less(
        self,
        client: _GitHubReleaseClient,
        remote: dict[str, object],
        gz_tmp: Path,
        metadata: ReleaseMetadata,
    ) -> None:
        """Repair a manifest-less ``{db_id}-latest`` shell instead of bricking on it.

        Uploads the fresh payload + manifest and prunes everything else on the
        release. Only runs when the local database exists (a publisher that
        crashed mid-upload); with no local file there is nothing trustworthy
        to repair from.
        """
        tag = remote.get("tag_name", "?")
        self._log_event(
            "RELEASE_RECOVERED",
            f"remote {tag} has no manifest; re-publishing cleanly",
            {"tag": tag, "db_id": self.db_id},
        )
        self._publish_rolling(client, remote, gz_tmp, metadata)
        self._maybe_snapshot(client, gz_tmp, metadata)

    def publish(self) -> ReleaseMetadata | None:
        """Explicit publish seam used by the workflow guarded publish phase.

        Dev mode never publishes (safe no-op). A deferred write session records
        its pre-write SHA; publishing skips the upload when the checkpointed
        file bytes are unchanged.
        """
        if self.dev_mode:
            return None
        self._ensure_bootstrapped()
        if self._deferred_pre_sha is not None:
            pre_sha = self._deferred_pre_sha
            self._deferred_pre_sha = None
            if not self.db_path.exists():
                return None
            self.files.wal_checkpoint(self.db_path)
            post_sha = self._sha_cached(self.db_path)
            sidecar = self.state.read(self.sidecar_path)
            base_sha = sidecar.get("base_sha256_uncompressed") if sidecar else None
            if post_sha == pre_sha and (base_sha is None or post_sha == base_sha):
                return None
        return self.save()

    # -- path layers (tool-agnostic) --------------------------------------

    @contextmanager
    def read_path(self, sync: bool = True) -> Iterator[Path]:
        """Yield the database path for reading (never publishes on exit).

        Production syncs first unless ``sync=False`` (offline reads).
        Dev mode yields the sandbox path; a deferred dev adapter only seeds it
        when a sync-enabled read is requested, so offline probes stay side-effect free.
        """
        if self.dev_mode:
            if sync:
                self._ensure_bootstrapped()
            yield self.sandbox_path
            return
        if sync:
            self._ensure_bootstrapped()
            self.sync()
        yield self.db_path

    @contextmanager
    def write_path(self, *, defer_publish: bool = False) -> Iterator[Path]:
        """Yield the database path for writing (publishes when bytes changed).

        The caller MUST close every database handle opened on the yielded
        path (e.g. ``engine.dispose()``) before exiting the block: open
        handles block the WAL checkpoint and hashing. Production
        fail-fasts on a dirty tree, syncs (ancestry gate included), then
        saves when the post-write bytes differ from the pre-write bytes.
        Publishing defers while an ok=0 managed-unreceipted marker row is
        present. Exceptions propagate with no publish. Dev mode yields the
        sandbox and never publishes. ``defer_publish=True`` suppresses the
        automatic save (workflow callers publish once in the guarded publish phase).
        """
        if self.dev_mode:
            self._ensure_bootstrapped()
            self.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
            yield self.sandbox_path
            if self.sandbox_path.exists():
                self.files.wal_checkpoint(self.sandbox_path)
            return
        if defer_publish:
            self._ensure_bootstrapped()
            if not self.git.is_clean():
                raise DirtyGitRepoError(
                    f"refusing to open write path from {self.code_repo_path}: dirty tree"
                )
            self.sync()
            self._deferred_pre_sha = (
                self._sha_cached(self.db_path) if self.db_path.exists() else None
            )
            try:
                yield self.db_path
            except Exception:
                self._deferred_pre_sha = None
                raise
            self.files.wal_checkpoint(self.db_path)
            return
        self._ensure_bootstrapped()
        if not self.git.is_clean():
            raise DirtyGitRepoError(
                f"refusing to open write path from {self.code_repo_path}: dirty tree"
            )
        self.sync()
        pre_sha = self._sha_cached(self.db_path) if self.db_path.exists() else None
        yield self.db_path
        self.files.wal_checkpoint(self.db_path)
        post_sha = self._sha_cached(self.db_path)
        if post_sha == pre_sha:
            sidecar = self.state.read(self.sidecar_path)
            base_sha = sidecar.get("base_sha256_uncompressed") if sidecar else None
            if base_sha is None or post_sha == base_sha:
                return
        self.save()

    # -- sqlite3 convenience layers -----------------------------------------

    @contextmanager
    def read(self, sync: bool = True) -> Iterator[sqlite3.Connection]:
        """Yield a read-only ``sqlite3`` connection (built on ``read_path``)."""
        with self.read_path(sync=sync) as path:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                yield conn
            finally:
                conn.close()

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """Yield a writable ``sqlite3`` connection (built on ``write_path``).

        Commits on clean exit (publication handled by ``write_path``);
        rolls back and re-raises on exception so no partial work publishes.
        """
        with self.write_path() as path:
            conn = sqlite3.connect(str(path))
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()
            finally:
                conn.close()

    # -- dev lifecycle --------------------------------------------------------

    def resync(self) -> None:
        """Reset the sandbox from production (or the remote release)."""
        if not self.dev_mode:
            raise DevModeRequiredError("resync() is dev-only; production is never deleted")
        self._purge_sandbox_files()
        if self.db_path.exists():
            shutil.copy2(self.db_path, self.sandbox_path)
            return
        client = self._client()
        release = client.get_release_by_tag(self.rolling_tag)
        if release is None:
            raise DatabaseNotFoundError(
                f"nothing to resync from: no local database and no `{self.rolling_tag}`"
            )
        self._fetch_db_to(self.sandbox_path, client, release, self._fetch_metadata(client, release))

    def purge(self) -> None:
        """Delete the sandbox database (never touches production)."""
        if not self.dev_mode:
            raise DevModeRequiredError("purge() is dev-only; production is never deleted")
        self._purge_sandbox_files()

    def _purge_sandbox_files(self) -> None:
        """Remove the sandbox ``.sqlite`` plus any ``-wal``/``-shm`` companions."""
        for suffix in ("", "-wal", "-shm", "-journal"):
            Path(str(self.sandbox_path) + suffix).unlink(missing_ok=True)

    # -- inspection & recovery --------------------------------------------------

    def status(self) -> AdapterStatus:
        """Summarize local vs remote state, Git cleanliness, and code freshness."""
        try:
            local_commit = self.git.head_commit()
        except RuntimeError:
            local_commit = None
        try:
            clean = self.git.is_clean()
        except RuntimeError:
            clean = None
        if self.active_db_path.exists():
            local_sha = self.files.sha256_file(self.active_db_path)
        else:
            local_sha = None
        remote_sha: str | None = None
        remote_on: str | None = None
        remote_commit: str | None = None
        client: _GitHubReleaseClient | None = None
        if not self.dev_mode:
            client = self._client()
            release = client.get_release_by_tag(self.rolling_tag)
            if release is not None:
                try:
                    meta = self._fetch_metadata(client, release)
                except RemoteConflictError:
                    meta = None
                if meta is not None:
                    remote_sha = meta.sha256_uncompressed
                    remote_on = meta.released_on
                    remote_commit = meta.git_commit
        up_to_date = None
        if remote_commit is not None and local_commit is not None and client is not None:
            up_to_date = self._code_is_in_current_history(remote_commit, client)
        return AdapterStatus(
            db_id=self.db_id,
            dev_mode=self.dev_mode,
            active_db_path=str(self.active_db_path),
            local_sha256=local_sha,
            remote_sha256=remote_sha,
            remote_released_on=remote_on,
            local_git_commit=local_commit,
            remote_git_commit=remote_commit,
            is_git_clean=clean,
            is_code_up_to_date=up_to_date,
        )

    def list_releases(self) -> list[ReleaseInfo]:
        """List rolling plus formal releases (newest tag first, no asset downloads)."""
        client = self._client()
        infos: list[ReleaseInfo] = []
        for release in client.list_releases():
            tag = release.get("tag_name")
            if not isinstance(tag, str) or not (
                tag == self.rolling_tag or tag.startswith(f"{self.db_id}-")
            ):
                continue
            published = release.get("published_at") or release.get("created_at")
            released_on = str(published) if isinstance(published, str) else None
            infos.append(ReleaseInfo(tag=tag, released_on=released_on))
        return infos

    def restore_snapshot(self, tag: str, dest_path: Path | str) -> Path:
        """Download a historical release to ``dest_path`` (production untouched)."""
        client = self._client()
        release = client.get_release_by_tag(tag)
        if release is None:
            raise DatabaseNotFoundError(f"no release `{tag}` in {self.github_repo}")
        metadata = self._fetch_metadata(client, release)
        dest = Path(dest_path)
        self._fetch_db_to(dest, client, release, metadata)
        return dest
