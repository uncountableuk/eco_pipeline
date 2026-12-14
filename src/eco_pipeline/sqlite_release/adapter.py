"""SQLite Release Adapter: facade over Git-tracked GitHub Releases sync.

``SQLiteReleaseAdapter.connect(...)`` is the sole public entry point.
``__init__`` does pure attribute wiring only — no disk, Git, or network
I/O — so every side effect lives in an explicit lifecycle method and is
testable in isolation.
"""

from __future__ import annotations

import json
import re
import shutil
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path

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
        min_days_between_releases: int = 7,
        github_token: str,
        code_repo_path: Path | str,
        dev_mode: bool = False,
        api_base: str | None = None,
    ) -> None:
        """Wire attributes and collaborators; performs no I/O.

        ``api_base`` is a test-only seam (points the client at a fake
        server); production leaves it None (``https://api.github.com``).
        """
        if not _DB_ID_RE.match(db_id):
            raise ValueError(f"invalid db_id {db_id!r}: use lowercase letters, digits, dashes")
        if min_days_between_releases < 0:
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
        """Build the transport for one operation (stateless, no pooling)."""
        return _GitHubReleaseClient(self.github_repo, self.github_token, self.api_base)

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
        url = self._asset_download_url(release, self.gz_asset_name)
        if url is None:
            raise RemoteConflictError(
                f"remote release {release.get('tag_name', '?')} has no database"
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        # Stage beside `dest` (not system temp): `dest` may live on a different
        # volume (e.g. a data mount), and the final `os.replace` is only valid
        # — and atomic — within one filesystem.
        with tempfile.TemporaryDirectory(prefix="eco-dl-", dir=dest.parent) as tmpdir:
            gz_tmp = Path(tmpdir) / self.gz_asset_name
            db_tmp = Path(tmpdir) / dest.name
            client.download_to(url, gz_tmp)
            if self.files.sha256_file(gz_tmp) != metadata.sha256_compressed:
                raise ChecksumMismatchError(
                    f"compressed payload for {self.db_id} failed verification"
                )
            self.files.gunzip_file(gz_tmp, db_tmp)
            self.files.atomic_replace_with_verify(db_tmp, dest, metadata.sha256_uncompressed)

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
        """Create-or-clobber the rolling release with a database + manifest."""
        if release is None:
            release = client.create_release(
                self.rolling_tag,
                f"{self.db_id} latest snapshot",
                f"Rolling snapshot. SHA-256: {metadata.sha256_uncompressed}",
            )
        else:
            assets = release.get("assets")
            if isinstance(assets, list):
                for asset in assets:
                    if (
                        isinstance(asset, dict)
                        and asset.get("name") in (self.gz_asset_name, self.metadata_asset_name)
                        and isinstance(asset.get("id"), int)
                    ):
                        client.delete_asset(asset["id"])
        with tempfile.TemporaryDirectory(prefix="eco-meta-") as tmpdir:
            meta_tmp = Path(tmpdir) / self.metadata_asset_name
            meta_tmp.write_text(json.dumps(metadata.to_dict(), indent=2) + "\n", encoding="utf-8")
            upload_url = str(release["upload_url"])
            client.upload_asset(upload_url, self.gz_asset_name, gz_path, "application/gzip")
            client.upload_asset(upload_url, self.metadata_asset_name, meta_tmp, "application/json")
        updated = client.get_release_by_tag(self.rolling_tag)
        return updated if updated is not None else release

    def _maybe_snapshot(
        self,
        client: _GitHubReleaseClient,
        gz_path: Path | str,
        metadata: ReleaseMetadata,
    ) -> str | None:
        """Cut an immutable ``{db_id}-YYYY-MM-DD`` release when due; else None.

        Skips when the cadence has not elapsed AND when the current bytes
        are identical to the last snapshot (no change ⇒ no snapshot).
        Never clobbers an existing tag.
        """
        formals: list[tuple[str, ReleaseMetadata]] = []
        for release in client.list_releases():
            tag = release.get("tag_name")
            if not isinstance(tag, str) or not tag.startswith(f"{self.db_id}-"):
                continue
            if not _SNAPSHOT_DATE_RE.match(tag[len(self.db_id) + 1 :]):
                continue
            try:
                formals.append((tag, self._fetch_metadata(client, release)))
            except RemoteConflictError:
                continue
        now = _parse_released_on(metadata.released_on)
        if formals:
            last_meta = max(formals, key=lambda item: item[1].released_on)[1]
            last_date = _parse_released_on(last_meta.released_on)
            if (now - last_date).days < self.min_days_between_releases:
                return None
            if last_meta.sha256_uncompressed == metadata.sha256_uncompressed:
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
            client.upload_asset(upload_url, self.gz_asset_name, gz_path, "application/gzip")
            client.upload_asset(upload_url, self.metadata_asset_name, meta_tmp, "application/json")
        return tag

    def _check_ancestry(self, remote_commit: str, tag: str) -> None:
        """Enforce the production integrity gate (no download on failure)."""
        if not self.git.is_ancestor(remote_commit):
            raise StaleCodeError(
                f"Local analysis repository at `{self.code_repo_path}` is behind "
                f"remote release `{tag}` (commit `{remote_commit}`). "
                "Run `git pull` before accessing production data."
            )

    # -- entry point -----------------------------------------------------

    @classmethod
    def connect(
        cls,
        db_path: Path | str,
        github_repo: str,
        db_id: str,
        min_days_between_releases: int = 7,
        github_token: str = "",
        code_repo_path: Path | str = ".",
        dev_mode: bool = False,
        create_if_missing: bool = False,
        api_base: str | None = None,
    ) -> SQLiteReleaseAdapter:
        """Connect to a database, bootstrapping or syncing as needed.

        Production with a local database returns immediately (sync is
        deferred to ``read_path``/``read``/``write_path``/``write`` or an
        explicit ``sync()``). Production without one downloads
        ``{db_id}-latest`` (after the ancestry gate) or — with
        ``create_if_missing=True`` — publishes a fresh empty database.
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
        )
        if dev_mode:
            adapter._connect_dev(create_if_missing)
            return adapter
        if adapter.db_path.exists():
            return adapter
        client = adapter._client()
        release = client.get_release_by_tag(adapter.rolling_tag)
        if release is None:
            if not create_if_missing:
                raise DatabaseNotFoundError(
                    f"no local database at {adapter.db_path} and no remote "
                    f"release `{adapter.rolling_tag}` in {github_repo}"
                )
            if not adapter.git.is_clean():
                raise DirtyGitRepoError(f"refusing to bootstrap from {code_repo_path}: dirty tree")
            adapter.files.create_empty_db(adapter.db_path)
            adapter._publish_new_database(client)
            return adapter
        metadata = adapter._fetch_metadata(client, release)
        adapter._check_ancestry(metadata.git_commit, adapter.rolling_tag)
        adapter._download_release_db(client, release, metadata)
        return adapter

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

    def _publish_new_database(self, client: _GitHubReleaseClient) -> None:
        """Hash, describe, and publish a freshly bootstrapped database."""
        self.files.wal_checkpoint(self.db_path)
        sha = self.files.sha256_file(self.db_path)
        with tempfile.TemporaryDirectory(prefix="eco-new-") as tmpdir:
            gz_tmp = Path(tmpdir) / self.gz_asset_name
            self.files.gzip_file(self.db_path, gz_tmp)
            metadata = ReleaseMetadata(
                db_id=self.db_id,
                released_on=_utc_now_iso(),
                git_commit=self.git.head_commit(),
                sha256_uncompressed=sha,
                sha256_compressed=self.files.sha256_file(gz_tmp),
            )
            self._publish_rolling(client, None, gz_tmp, metadata)
        self._write_sidecar(metadata)

    # -- explicit sync & save (production only) ----------------------------

    def sync(self) -> bool:
        """Pull the rolling release when the remote is newer; else False.

        Never destroys unpublished local work: when the remote is not
        newer than the sync baseline, the local file is left untouched.
        """
        if self.dev_mode:
            raise DevModeError("sync() is production-only; the sandbox never syncs")
        client = self._client()
        release = client.get_release_by_tag(self.rolling_tag)
        if release is None:
            return False
        metadata = self._fetch_metadata(client, release)
        self._check_ancestry(metadata.git_commit, self.rolling_tag)
        if not self.db_path.exists():
            self._download_release_db(client, release, metadata)
            return True
        if self.files.sha256_file(self.db_path) == metadata.sha256_uncompressed:
            self._write_sidecar(metadata)
            return False
        sidecar = self.state.read(self.sidecar_path)
        if sidecar is not None:
            base_on = sidecar.get("base_released_on", "")
            if base_on and metadata.released_on <= base_on:
                return False
        else:
            local_mtime = datetime.fromtimestamp(self.db_path.stat().st_mtime, tz=UTC)
            if metadata.released_on and _parse_released_on(metadata.released_on) <= local_mtime:
                return False
        backup = self.db_path.with_name(self.db_path.name + ".bak")
        shutil.copy2(self.db_path, backup)
        self._download_release_db(client, release, metadata)
        return True

    def save(self) -> ReleaseMetadata:
        """Checkpoint, publish the rolling release, and snapshot when due."""
        if self.dev_mode:
            raise DevModeError("save() is production-only; the sandbox never publishes")
        if not self.git.is_clean():
            raise DirtyGitRepoError(f"refusing to publish from {self.code_repo_path}: dirty tree")
        if not self.db_path.exists():
            raise DatabaseNotFoundError(f"no local database at {self.db_path}")
        self.files.wal_checkpoint(self.db_path)
        sha = self.files.sha256_file(self.db_path)
        client = self._client()
        with tempfile.TemporaryDirectory(prefix="eco-save-") as tmpdir:
            gz_tmp = Path(tmpdir) / self.gz_asset_name
            self.files.gzip_file(self.db_path, gz_tmp)
            metadata = ReleaseMetadata(
                db_id=self.db_id,
                released_on=_utc_now_iso(),
                git_commit=self.git.head_commit(),
                sha256_uncompressed=sha,
                sha256_compressed=self.files.sha256_file(gz_tmp),
            )
            remote = client.get_release_by_tag(self.rolling_tag)
            if remote is not None:
                remote_meta = self._fetch_metadata(client, remote)
                self._check_ancestry(remote_meta.git_commit, self.rolling_tag)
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
        return metadata

    # -- path layers (tool-agnostic) --------------------------------------

    @contextmanager
    def read_path(self, sync: bool = True) -> Iterator[Path]:
        """Yield the database path for reading (never publishes on exit).

        Production syncs first unless ``sync=False`` (offline reads).
        Dev mode ignores ``sync`` and yields the sandbox path.
        """
        if self.dev_mode:
            yield self.sandbox_path
            return
        if sync:
            self.sync()
        yield self.db_path

    @contextmanager
    def write_path(self) -> Iterator[Path]:
        """Yield the database path for writing (publishes when bytes changed).

        The caller MUST close every database handle opened on the yielded
        path (e.g. ``engine.dispose()``) before exiting the block: open
        handles block the WAL checkpoint and hashing. Production
        fail-fasts on a dirty tree, syncs (ancestry gate included), then
        diffs the pre/post SHA-256 and calls ``save()`` only on change.
        Exceptions propagate with no publish. Dev mode yields the sandbox
        and never publishes.
        """
        if self.dev_mode:
            self.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
            yield self.sandbox_path
            if self.sandbox_path.exists():
                self.files.wal_checkpoint(self.sandbox_path)
            return
        if not self.git.is_clean():
            raise DirtyGitRepoError(
                f"refusing to open write path from {self.code_repo_path}: dirty tree"
            )
        self.sync()
        pre_sha = self.files.sha256_file(self.db_path) if self.db_path.exists() else None
        yield self.db_path
        self.files.wal_checkpoint(self.db_path)
        post_sha = self.files.sha256_file(self.db_path)
        if post_sha != pre_sha:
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
        up_to_date = (
            self.git.is_ancestor(remote_commit)
            if (remote_commit is not None and local_commit is not None)
            else None
        )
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
        """List rolling plus formal releases (newest tag first)."""
        client = self._client()
        infos: list[ReleaseInfo] = []
        for release in client.list_releases():
            tag = release.get("tag_name")
            if not isinstance(tag, str) or not (
                tag == self.rolling_tag or tag.startswith(f"{self.db_id}-")
            ):
                continue
            released_on: str | None = None
            with suppress(RemoteConflictError):
                released_on = self._fetch_metadata(client, release).released_on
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
