"""Tests for read_path/write_path/read/write, dev lifecycle, and inspection."""

from __future__ import annotations

import sqlite3
import subprocess
from pathlib import Path

import pytest
from fake_github import FakeGitHub

from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter
from eco_pipeline.sqlite_release.exceptions import (
    DatabaseNotFoundError,
    DevModeRequiredError,
    DirtyGitRepoError,
)

DB_ID = "probe"
REPO = "o/r"
OLD_ON = "2020-01-01T00:00:00+00:00"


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
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "note.txt").write_text("one\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "first")
    return repo


@pytest.fixture
def fake():
    server = FakeGitHub().start()
    yield server
    server.stop()


def _head(repo: Path) -> str:
    return _git(repo, "rev-parse", "HEAD")


def _write_db(path: Path, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS t (v TEXT)")
        conn.executemany("INSERT INTO t VALUES (?)", [(r,) for r in rows])
        conn.commit()
    finally:
        conn.close()


def _read_db(path: Path) -> list[str]:
    conn = sqlite3.connect(str(path))
    try:
        return [row[0] for row in conn.execute("SELECT v FROM t ORDER BY v")]
    finally:
        conn.close()


def _make(tmp_path, fake, code_repo, **overrides):
    kwargs = {
        "db_path": tmp_path / "data" / "master.sqlite",
        "github_repo": REPO,
        "db_id": DB_ID,
        "github_token": "dummy",
        "code_repo_path": code_repo,
        "api_base": fake.api_base,
    }
    kwargs.update(overrides)
    return SQLiteReleaseAdapter(**kwargs)


def _methods(fake: FakeGitHub) -> list[str]:
    return [method for method, _ in fake.calls]


# -- read_path / write_path ----------------------------------------------------


def test_read_path_syncs_then_yields(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.read_path() as path:
        assert path == adapter.db_path
        assert _read_db(path) == ["a"]
    assert ("GET", f"/repos/{REPO}/releases/tags/{DB_ID}-latest") in fake.calls


def test_read_path_offline_skips_network(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.read_path(sync=False) as path:
        assert _read_db(path) == ["a"]
    assert fake.calls == []


def test_read_path_never_publishes(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    with _make(tmp_path, fake, code_repo).read_path(sync=False):
        pass
    assert "POST" not in _methods(fake)


def test_write_path_no_change_no_publish(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.write_path():
        pass
    assert "POST" not in _methods(fake)


def test_write_path_external_handle_publishes(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.write_path() as path:
        conn = sqlite3.connect(str(path))  # simulates an ORM engine
        try:
            conn.execute("INSERT INTO t VALUES ('b')")
            conn.commit()
        finally:
            conn.close()  # handles must close before the block exits
    assert _read_db(adapter.db_path) == ["a", "b"]
    assert f"{DB_ID}-latest" in fake.releases


def test_write_path_exception_never_publishes(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with pytest.raises(RuntimeError, match="boom"), adapter.write_path():
        raise RuntimeError("boom")
    assert "POST" not in _methods(fake)
    assert _read_db(adapter.db_path) == ["a"]


def test_write_path_dirty_tree_fails_fast(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    (code_repo / "dirty.txt").write_text("dirty\n", encoding="utf-8")
    with pytest.raises(DirtyGitRepoError), _make(tmp_path, fake, code_repo).write_path():
        pass
    assert fake.calls == []


def test_write_path_dev_never_touches_network_or_production(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["prod"])
    adapter = _make(tmp_path, fake, code_repo, dev_mode=True)
    with adapter.write_path() as path:
        assert path == adapter.sandbox_path
        _write_db(path, ["dev"])
    assert fake.calls == []
    assert _read_db(tmp_path / "data" / "master.sqlite") == ["prod"]
    assert f"{DB_ID}-latest" not in fake.releases


# -- read / write ---------------------------------------------------------------


def test_read_returns_rows(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    with _make(tmp_path, fake, code_repo).read(sync=False) as conn:
        assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1


def test_read_is_read_only(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.read(sync=False) as conn, pytest.raises(sqlite3.OperationalError):
        conn.execute("INSERT INTO t VALUES ('b')")


def test_write_commits_and_publishes(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.write() as conn:
        conn.execute("INSERT INTO t VALUES ('b')")
    assert _read_db(adapter.db_path) == ["a", "b"]
    assert f"{DB_ID}-latest" in fake.releases


def test_write_rolls_back_on_exception(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with pytest.raises(RuntimeError, match="boom"), adapter.write() as conn:
        conn.execute("INSERT INTO t VALUES ('b')")
        raise RuntimeError("boom")
    assert _read_db(adapter.db_path) == ["a"]
    assert "POST" not in _methods(fake)


# -- dev lifecycle -----------------------------------------------------------------


def test_purge_removes_sandbox_only(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["prod"])
    adapter = _make(tmp_path, fake, code_repo, dev_mode=True)
    _write_db(adapter.sandbox_path, ["dev"])
    adapter.purge()
    assert not adapter.sandbox_path.exists()
    assert _read_db(tmp_path / "data" / "master.sqlite") == ["prod"]


def test_resync_restores_from_production(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["prod"])
    adapter = _make(tmp_path, fake, code_repo, dev_mode=True)
    _write_db(adapter.sandbox_path, ["dev"])
    adapter.resync()
    assert _read_db(adapter.sandbox_path) == ["prod"]


def test_resync_from_remote_without_production(tmp_path, fake, code_repo):
    raw_conn_path = tmp_path / "seed.sqlite"
    _write_db(raw_conn_path, ["remote"])
    fake.seed_release(
        DB_ID, f"{DB_ID}-latest", raw_conn_path.read_bytes(), _head(code_repo), OLD_ON
    )
    adapter = _make(tmp_path, fake, code_repo, dev_mode=True)
    adapter.resync()
    assert _read_db(adapter.sandbox_path) == ["remote"]
    assert not adapter.db_path.exists()


def test_resync_and_purge_require_dev_mode(tmp_path, fake, code_repo):
    adapter = _make(tmp_path, fake, code_repo)
    with pytest.raises(DevModeRequiredError):
        adapter.resync()
    with pytest.raises(DevModeRequiredError):
        adapter.purge()


# -- inspection & recovery ------------------------------------------------------------


def test_status_reports_synced_state(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    adapter.save()
    status = adapter.status()
    assert status.db_id == DB_ID
    assert status.dev_mode is False
    assert status.local_sha256 == status.remote_sha256
    assert status.local_git_commit == _head(code_repo) == status.remote_git_commit
    assert status.is_git_clean is True
    assert status.is_code_up_to_date is True


def test_status_without_remote(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    status = _make(tmp_path, fake, code_repo).status()
    assert status.remote_sha256 is None
    assert status.is_code_up_to_date is None


def test_status_flags_stale_code(tmp_path, fake, code_repo):
    raw_path = tmp_path / "seed.sqlite"
    _write_db(raw_path, ["r"])
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw_path.read_bytes(), "0" * 40, OLD_ON)
    status = _make(tmp_path, fake, code_repo).status()
    assert status.is_code_up_to_date is False
    assert status.remote_git_commit == "0" * 40


def test_status_recognizes_squash_merged_release_commit(tmp_path, fake, code_repo):
    base_branch = _git(code_repo, "branch", "--show-current")
    _git(code_repo, "checkout", "-b", "release-source")
    (code_repo / "release.txt").write_text("released code\n", encoding="utf-8")
    _git(code_repo, "add", ".")
    _git(code_repo, "commit", "-m", "source branch commit")
    source_commit = _head(code_repo)

    _git(code_repo, "checkout", base_branch)
    (code_repo / "release.txt").write_text("released code\n", encoding="utf-8")
    _git(code_repo, "add", ".")
    _git(code_repo, "commit", "-m", "squash merge")
    squash_commit = _head(code_repo)

    _write_db(tmp_path / "data" / "master.sqlite", ["local"])
    remote_db = tmp_path / "remote.sqlite"
    _write_db(remote_db, ["remote"])
    fake.seed_release(
        DB_ID,
        f"{DB_ID}-latest",
        remote_db.read_bytes(),
        source_commit,
        OLD_ON,
    )
    fake.pull_requests_by_commit[source_commit] = [
        {
            "number": 12,
            "state": "closed",
            "merged_at": "2026-12-15T00:00:00Z",
            "merge_commit_sha": squash_commit,
        }
    ]

    status = _make(tmp_path, fake, code_repo).status()

    assert status.is_code_up_to_date is True


def test_list_releases_reports_tags(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo, min_days_between_releases=0)
    adapter.save()
    tags = {info.tag for info in adapter.list_releases()}
    assert f"{DB_ID}-latest" in tags
    assert len(tags) == 2
    dated = next(info for info in adapter.list_releases() if info.tag != f"{DB_ID}-latest")
    assert dated.released_on is not None


def test_restore_snapshot_detaches_from_production(tmp_path, fake, code_repo):
    old_path = tmp_path / "old.sqlite"
    _write_db(old_path, ["old"])
    fake.seed_release(DB_ID, f"{DB_ID}-2020-05-01", old_path.read_bytes(), _head(code_repo), OLD_ON)
    _write_db(tmp_path / "data" / "master.sqlite", ["current"])
    adapter = _make(tmp_path, fake, code_repo)
    dest = adapter.restore_snapshot(f"{DB_ID}-2020-05-01", tmp_path / "audit.sqlite")
    assert _read_db(dest) == ["old"]
    assert _read_db(adapter.db_path) == ["current"]


def test_restore_missing_tag_raises(tmp_path, fake, code_repo):
    with pytest.raises(DatabaseNotFoundError):
        _make(tmp_path, fake, code_repo).restore_snapshot("nope-2000-01-01", tmp_path / "x.sqlite")


def test_package_exports_real_api():
    import eco_pipeline

    assert eco_pipeline.SQLiteReleaseAdapter is SQLiteReleaseAdapter
    assert "hello_world" not in dir(eco_pipeline)


def test_deferred_publish_no_change_no_upload(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.write_path(defer_publish=True):
        pass
    assert adapter.publish() is None
    assert "POST" not in _methods(fake)


def test_deferred_publish_with_change_uploads_once(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    with adapter.write_path(defer_publish=True) as path:
        conn = sqlite3.connect(str(path))
        try:
            conn.execute("INSERT INTO t VALUES ('b')")
            conn.commit()
        finally:
            conn.close()
    result = adapter.publish()
    assert result is not None
    assert f"{DB_ID}-latest" in fake.releases
    assert _read_db(adapter.db_path) == ["a", "b"]
