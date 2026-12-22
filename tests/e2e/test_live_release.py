"""Live GitHub Releases proof (opt-in, self-cleaning).

Run: ``GH_TOKEN="$ECO_PIPELINE_TOKEN" make e2e``. Publishes throwaway
``e2e-probe-*`` releases with tiny synthetic databases, round-trips
them, then deletes every release/tag/asset it created and verifies the
repo is clean. Fails fast without a token (never silently skips).
"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from eco_pipeline import SQLiteReleaseAdapter
from eco_pipeline.sqlite_release.exceptions import GitHubAPIError
from eco_pipeline.sqlite_release.github_client import _GitHubReleaseClient

pytestmark = pytest.mark.e2e

REPO = os.environ.get("ECO_PIPELINE_E2E_REPO", "uncountableuk/eco_pipeline")


def _token() -> str:
    token = (
        os.environ.get("ECO_PIPELINE_TOKEN")
        or os.environ.get("GH_TOKEN")
        or os.environ.get("GITHUB_TOKEN")
    )
    if not token:
        raise RuntimeError("E2E needs ECO_PIPELINE_TOKEN (or GH_TOKEN) in the environment")
    return token


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(  # noqa: S603 - test-local git, fixed args
        ["git", *args],  # noqa: S607 - test-local git binary
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout.strip()


@pytest.fixture
def code_repo(tmp_path):
    repo = tmp_path / "code"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "e2e@example.com")
    _git(repo, "config", "user.name", "E2E")
    (repo / "note.txt").write_text("e2e\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "e2e base")
    return repo


def _cleanup(client: _GitHubReleaseClient, db_id: str) -> None:
    """Delete every release/tag/asset for ``db_id``; assert none remain.

    Deletes are re-issued while matches persist: a DELETE round can
    occasionally report success without taking effect server-side
    (observed live — a release survived a full delete-then-poll cycle),
    so the loop deletes-then-verifies instead of assuming one shot
    worked. Takes a built client (never the raw token) so failure
    tracebacks can't echo the secret. Verification uses both the
    listing and a direct tag fetch.
    """
    rolling = f"{db_id}-latest"
    for _ in range(6):
        matches = [
            r
            for r in client.list_releases()
            if isinstance(r.get("tag_name"), str)
            and (r["tag_name"] == rolling or str(r["tag_name"]).startswith(f"{db_id}-"))
        ]
        if not matches and client.get_release_by_tag(rolling) is None:
            return
        for release in matches:
            client.delete_release(release["id"])  # type: ignore[arg-type]
            client.delete_tag(str(release["tag_name"]))
        time.sleep(5)
    leftovers = [
        r.get("tag_name")
        for r in client.list_releases()
        if isinstance(r.get("tag_name"), str)
        and (r["tag_name"] == rolling or str(r["tag_name"]).startswith(f"{db_id}-"))
    ]
    assert leftovers == []
    assert client.get_release_by_tag(rolling) is None


def test_live_round_trip(tmp_path, code_repo):
    token = _token()
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    db_id = f"e2e-probe-{stamp}-{os.getpid()}"
    head = _git(code_repo, "rev-parse", "HEAD")
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "work" / "master.sqlite",
        REPO,
        db_id,
        github_token=token,
        code_repo_path=code_repo,
        create_if_missing=True,
    )
    try:
        with adapter.write() as conn:
            conn.execute("CREATE TABLE t (v TEXT)")
            conn.execute("INSERT INTO t VALUES ('one')")
        with adapter.read() as conn:
            assert conn.execute("SELECT v FROM t").fetchall() == [("one",)]

        snapper = SQLiteReleaseAdapter.connect(
            adapter.db_path,
            REPO,
            db_id,
            min_days_between_releases=0,
            github_token=token,
            code_repo_path=code_repo,
        )
        with snapper.write() as conn:
            conn.execute("INSERT INTO t VALUES ('two')")

        tags = {info.tag for info in adapter.list_releases()}
        assert f"{db_id}-latest" in tags
        dated = [tag for tag in tags if tag != f"{db_id}-latest"]
        assert len(dated) == 1

        dest = tmp_path / "audit.sqlite"
        adapter.restore_snapshot(dated[0], dest)
        check = sqlite3.connect(str(dest))
        try:
            # The dated snapshot is the point-in-time bytes from the first
            # save (one row); rolling has since moved on to both rows.
            assert check.execute("SELECT v FROM t ORDER BY v").fetchall() == [("one",)]
        finally:
            check.close()
        with adapter.read(sync=False) as conn:
            assert conn.execute("SELECT v FROM t ORDER BY v").fetchall() == [
                ("one",),
                ("two",),
            ]

        status = adapter.status()
        assert status.local_sha256 == status.remote_sha256
        assert status.remote_git_commit == head
        assert status.is_code_up_to_date is True
    finally:
        _cleanup(_GitHubReleaseClient(REPO, token), db_id)


def test_live_etag_conditional(tmp_path, code_repo):
    """Live 304 + TTL coalescing: conditional GETs skip the body; repeat syncs are free."""
    token = _token()
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    db_id = f"e2e-probe-etag-{stamp}-{os.getpid()}"
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "work" / "master.sqlite",
        REPO,
        db_id,
        github_token=token,
        code_repo_path=code_repo,
        create_if_missing=True,
    )
    try:
        with adapter.write() as conn:
            conn.execute("CREATE TABLE t (v TEXT)")
            conn.execute("INSERT INTO t VALUES ('one')")

        tag = f"{db_id}-latest"
        client = _GitHubReleaseClient(REPO, token)
        release, etag = client.get_release_with_etag(tag)
        assert release is not None and etag

        # Conditional GET against live GitHub: 304, no body downloaded.
        cached, echoed = client.get_release_with_etag(tag, if_none_match=etag)
        assert cached is None and echoed == etag
        fresh, kept = client.release_not_modified(tag, etag)
        assert fresh is True and kept == etag

        # TTL coalescing: save() refreshed the baseline, so an immediate
        # sync is free (no GETs at all).
        assert adapter.sync() is False

        # A TTL-free handle proves the adapter 304 path live: the first sync
        # takes the 200 (already in sync, so False), the second hits 304.
        polling = SQLiteReleaseAdapter.connect(
            adapter.db_path,
            REPO,
            db_id,
            github_token=token,
            code_repo_path=code_repo,
            sync_ttl_seconds=0,
        )
        assert polling.sync() is False
        assert polling.sync() is False
    finally:
        _cleanup(_GitHubReleaseClient(REPO, token), db_id)


def test_live_missing_and_idempotent_deletes(tmp_path, code_repo):
    """404 paths: missing tags read as None; deletes of missing objects are no-ops."""
    token = _token()
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    db_id = f"e2e-probe-missing-{stamp}-{os.getpid()}"
    client = _GitHubReleaseClient(REPO, token)
    assert client.get_release_by_tag(f"{db_id}-latest") is None
    assert client.release_not_modified(f"{db_id}-latest", "stale-etag") == (False, None)
    # Idempotent deletes never raise on 404 (would otherwise fail cleanup paths).
    client.delete_asset(999999999)
    client.delete_release(999999999)
    client.delete_tag(f"{db_id}-latest")
    # Factory probe maps "no remote" to False (never raises, never creates).
    from eco_pipeline.pipeline import _ConnectFactory

    factory = _ConnectFactory(tmp_path / "data", REPO, token, code_repo, dev_mode=False)
    assert factory.remote_exists(db_id) is False


def test_live_auth_failure_surfaces():
    """A bad token must raise (never parse as a release, never probe-storm)."""
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    tag = f"e2e-probe-auth-{stamp}-{os.getpid()}-latest"
    bad = _GitHubReleaseClient(REPO, "e2e-bogus-token")
    with pytest.raises(GitHubAPIError) as excinfo:
        bad.get_release_by_tag(tag)
    assert excinfo.value.status == 401


def test_live_create_idempotent():
    """Double create returns the existing release (422 path) instead of raising."""
    token = _token()
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    db_id = f"e2e-probe-create-{stamp}-{os.getpid()}"
    client = _GitHubReleaseClient(REPO, token)
    tag = f"{db_id}-latest"
    try:
        first = client.create_release(tag, f"{db_id} probe", "e2e duplicate-create probe")
        second = client.create_release(tag, f"{db_id} probe", "e2e duplicate-create probe")
        assert first["id"] == second["id"]
        assert second["tag_name"] == tag
    finally:
        _cleanup(_GitHubReleaseClient(REPO, token), db_id)
