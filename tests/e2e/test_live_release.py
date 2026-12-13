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
from datetime import UTC, datetime
from pathlib import Path

import pytest

from eco_pipeline import SQLiteReleaseAdapter
from eco_pipeline.sqlite_release.github_client import _GitHubReleaseClient

pytestmark = pytest.mark.e2e

REPO = "connectedblue/eco_pipeline"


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


def _cleanup(token: str, db_id: str) -> None:
    """Delete every release/tag/asset for ``db_id``; assert none remain."""
    client = _GitHubReleaseClient(REPO, token)
    for release in client.list_releases():
        tag = release.get("tag_name")
        if isinstance(tag, str) and (tag == f"{db_id}-latest" or tag.startswith(f"{db_id}-")):
            client.delete_release(release["id"])
            client.delete_tag(tag)
    leftovers = [
        r.get("tag_name")
        for r in client.list_releases()
        if isinstance(r.get("tag_name"), str)
        and (r["tag_name"] == f"{db_id}-latest" or r["tag_name"].startswith(f"{db_id}-"))
    ]
    assert leftovers == []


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
        _cleanup(token, db_id)
