"""Lifecycle tests for connect/sync/save against the fake GitHub server."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from datetime import UTC
from pathlib import Path

import pytest
from fake_github import FakeGitHub, sha256_hex

from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter
from eco_pipeline.sqlite_release.exceptions import (
    ChecksumMismatchError,
    DatabaseNotFoundError,
    DevModeError,
    DirtyGitRepoError,
    RemoteConflictError,
    StaleCodeError,
)
from eco_pipeline.sqlite_release.github_client import _GitHubReleaseClient

DB_ID = "probe"
REPO = "o/r"
OLD_ON = "2020-01-01T00:00:00+00:00"
NEWER_ON = "2021-06-01T00:00:00+00:00"
FUTURE_ON = "2099-01-01T00:00:00+00:00"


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


def _db_bytes(rows: list[str], tmp_path: Path, name: str = "seed.sqlite") -> bytes:
    path = tmp_path / name
    _write_db(path, rows)
    return path.read_bytes()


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


# -- connect ------------------------------------------------------------


def test_connect_local_returns_without_network(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        api_base=fake.api_base,
    )
    assert adapter.db_path.exists()
    assert fake.calls == []


def test_connect_missing_everything_raises(tmp_path, fake, code_repo):
    with pytest.raises(DatabaseNotFoundError):
        SQLiteReleaseAdapter.connect(
            tmp_path / "data" / "master.sqlite",
            REPO,
            DB_ID,
            github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
            code_repo_path=code_repo,
            api_base=fake.api_base,
        )


def test_connect_downloads_remote(tmp_path, fake, code_repo):
    raw = _db_bytes(["a", "b"], tmp_path)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), OLD_ON)
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        api_base=fake.api_base,
    )
    assert _read_db(adapter.db_path) == ["a", "b"]
    sidecar = json.loads(adapter.sidecar_path.read_text(encoding="utf-8"))
    assert sidecar["base_sha256_uncompressed"] == sha256_hex(raw)
    assert sidecar["base_git_commit"] == _head(code_repo)


def test_connect_stale_code_downloads_nothing(tmp_path, fake, code_repo):
    raw = _db_bytes(["a"], tmp_path)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, "0" * 40, OLD_ON)
    with pytest.raises(StaleCodeError, match="git pull"):
        SQLiteReleaseAdapter.connect(
            tmp_path / "data" / "master.sqlite",
            REPO,
            DB_ID,
            github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
            code_repo_path=code_repo,
            api_base=fake.api_base,
        )
    assert not (tmp_path / "data" / "master.sqlite").exists()


def test_connect_tampered_payload_raises(tmp_path, fake, code_repo):
    raw = _db_bytes(["a"], tmp_path)
    release = fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), OLD_ON)
    for asset in release["assets"].values():
        if asset["name"] == f"{DB_ID}.sqlite.gz":
            asset["content"] = b"tampered"
    with pytest.raises(ChecksumMismatchError):
        SQLiteReleaseAdapter.connect(
            tmp_path / "data" / "master.sqlite",
            REPO,
            DB_ID,
            github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
            code_repo_path=code_repo,
            api_base=fake.api_base,
        )
    assert not (tmp_path / "data" / "master.sqlite").exists()


def test_connect_bootstrap_publishes_empty_db(tmp_path, fake, code_repo):
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        create_if_missing=True,
        api_base=fake.api_base,
    )
    assert adapter.db_path.exists()
    release = fake.releases[f"{DB_ID}-latest"]
    assert {a["name"] for a in release["assets"].values()} == {
        f"{DB_ID}.sqlite.gz",
        f"{DB_ID}.metadata.json",
    }
    assert adapter.sidecar_path.exists()


def test_connect_bootstrap_dirty_tree_refuses(tmp_path, fake, code_repo):
    (code_repo / "dirty.txt").write_text("dirty\n", encoding="utf-8")
    with pytest.raises(DirtyGitRepoError):
        SQLiteReleaseAdapter.connect(
            tmp_path / "data" / "master.sqlite",
            REPO,
            DB_ID,
            github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
            code_repo_path=code_repo,
            create_if_missing=True,
            api_base=fake.api_base,
        )
    assert f"{DB_ID}-latest" not in fake.releases


# -- dev mode ------------------------------------------------------------


def test_dev_copies_production_and_skips_network(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["prod"])
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        dev_mode=True,
        api_base=fake.api_base,
    )
    assert _read_db(adapter.sandbox_path) == ["prod"]
    assert fake.calls == []


def test_dev_reuses_existing_sandbox(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["prod"])
    first = _make(tmp_path, fake, code_repo, dev_mode=True)
    first.sandbox_path.parent.mkdir(parents=True, exist_ok=True)
    _write_db(first.sandbox_path, ["sandbox"])
    (tmp_path / "data" / "master.sqlite").unlink()
    second = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        dev_mode=True,
        api_base=fake.api_base,
    )
    assert _read_db(second.sandbox_path) == ["sandbox"]


def test_dev_downloads_remote_without_ancestry_check(tmp_path, fake, code_repo):
    raw = _db_bytes(["r"], tmp_path)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, "0" * 40, OLD_ON)
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        dev_mode=True,
        api_base=fake.api_base,
    )
    assert _read_db(adapter.sandbox_path) == ["r"]


def test_dev_bootstrap_creates_only_sandbox(tmp_path, fake, code_repo):
    adapter = SQLiteReleaseAdapter.connect(
        tmp_path / "data" / "master.sqlite",
        REPO,
        DB_ID,
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=code_repo,
        dev_mode=True,
        create_if_missing=True,
        api_base=fake.api_base,
    )
    assert adapter.sandbox_path.exists()
    assert not (tmp_path / "data" / "master.sqlite").exists()
    assert "POST" not in _methods(fake)


def test_dev_missing_everything_raises(tmp_path, fake, code_repo):
    with pytest.raises(DatabaseNotFoundError):
        SQLiteReleaseAdapter.connect(
            tmp_path / "data" / "master.sqlite",
            REPO,
            DB_ID,
            github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
            code_repo_path=code_repo,
            dev_mode=True,
            api_base=fake.api_base,
        )


# -- sync ------------------------------------------------------------------


def test_sync_no_remote_is_false(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    assert _make(tmp_path, fake, code_repo).sync() is False


def test_sync_matching_hash_is_false_and_refreshes_sidecar(tmp_path, fake, code_repo):
    raw = _db_bytes(["a"], tmp_path, "local.sqlite")
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "master.sqlite").write_bytes(raw)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), OLD_ON)
    assert _make(tmp_path, fake, code_repo).sync() is False
    sidecar = json.loads((tmp_path / "data" / ".probe.state.json").read_text(encoding="utf-8"))
    assert sidecar["base_sha256_uncompressed"] == sha256_hex(raw)


def test_sync_newer_remote_replaces_and_backs_up(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["v1"])
    adapter = _make(tmp_path, fake, code_repo)
    old_sha = adapter.files.sha256_file(adapter.db_path)
    adapter.state.write(
        adapter.sidecar_path,
        {
            "base_released_on": OLD_ON,
            "base_git_commit": _head(code_repo),
            "base_sha256_uncompressed": old_sha,
        },
    )
    raw = _db_bytes(["v2"], tmp_path, "remote.sqlite")
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), NEWER_ON)
    assert adapter.sync() is True
    assert _read_db(adapter.db_path) == ["v2"]
    assert _read_db(tmp_path / "data" / "master.sqlite.bak") == ["v1"]


def test_sync_leaves_unpublished_local_work_alone(tmp_path, fake, code_repo):
    raw = _db_bytes(["remote"], tmp_path, "remote.sqlite")
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), OLD_ON)
    adapter = _make(tmp_path, fake, code_repo)
    adapter.state.write(
        adapter.sidecar_path,
        {
            "base_released_on": OLD_ON,
            "base_git_commit": _head(code_repo),
            "base_sha256_uncompressed": sha256_hex(raw),
        },
    )
    _write_db(tmp_path / "data" / "master.sqlite", ["local-edit"])
    assert adapter.sync() is False
    assert _read_db(adapter.db_path) == ["local-edit"]


def test_sync_missing_local_downloads(tmp_path, fake, code_repo):
    raw = _db_bytes(["r"], tmp_path)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, _head(code_repo), OLD_ON)
    assert _make(tmp_path, fake, code_repo).sync() is True
    assert _read_db(tmp_path / "data" / "master.sqlite") == ["r"]


def test_sync_stale_code_raises(tmp_path, fake, code_repo):
    raw = _db_bytes(["r"], tmp_path)
    fake.seed_release(DB_ID, f"{DB_ID}-latest", raw, "0" * 40, OLD_ON)
    with pytest.raises(StaleCodeError):
        _make(tmp_path, fake, code_repo).sync()


def test_sync_dev_mode_raises(tmp_path, fake, code_repo):
    with pytest.raises(DevModeError):
        _make(tmp_path, fake, code_repo, dev_mode=True).sync()


# -- save --------------------------------------------------------------------


def test_save_publishes_rolling(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo)
    metadata = adapter.save()
    assert metadata.git_commit == _head(code_repo)
    release = fake.releases[f"{DB_ID}-latest"]
    assert {a["name"] for a in release["assets"].values()} == {
        f"{DB_ID}.sqlite.gz",
        f"{DB_ID}.metadata.json",
    }
    sidecar = json.loads(adapter.sidecar_path.read_text(encoding="utf-8"))
    assert sidecar["base_sha256_uncompressed"] == metadata.sha256_uncompressed


def test_save_dirty_tree_raises(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    (code_repo / "dirty.txt").write_text("dirty\n", encoding="utf-8")
    with pytest.raises(DirtyGitRepoError):
        _make(tmp_path, fake, code_repo).save()
    assert f"{DB_ID}-latest" not in fake.releases


def test_save_dev_mode_raises(tmp_path, fake, code_repo):
    with pytest.raises(DevModeError):
        _make(tmp_path, fake, code_repo, dev_mode=True).save()


def test_save_detects_concurrent_publisher(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["local"])
    adapter = _make(tmp_path, fake, code_repo)
    adapter.state.write(
        adapter.sidecar_path,
        {
            "base_released_on": OLD_ON,
            "base_git_commit": _head(code_repo),
            "base_sha256_uncompressed": "0" * 64,
        },
    )
    other = _db_bytes(["other"], tmp_path, "other.sqlite")
    fake.seed_release(DB_ID, f"{DB_ID}-latest", other, _head(code_repo), NEWER_ON)
    with pytest.raises(RemoteConflictError, match="since the last sync"):
        adapter.save()


def test_save_rejects_clock_skew(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["local"])
    other = _db_bytes(["other"], tmp_path, "other.sqlite")
    fake.seed_release(DB_ID, f"{DB_ID}-latest", other, _head(code_repo), FUTURE_ON)
    with pytest.raises(RemoteConflictError, match="clock skew"):
        _make(tmp_path, fake, code_repo).save()


def test_save_cuts_snapshot_when_due(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    adapter = _make(tmp_path, fake, code_repo, min_days_between_releases=0)
    adapter.save()
    dated = [tag for tag in fake.releases if tag not in (f"{DB_ID}-latest",)]
    assert len(dated) == 1


def test_save_skips_snapshot_when_recent(tmp_path, fake, code_repo):
    _write_db(tmp_path / "data" / "master.sqlite", ["a"])
    other = _db_bytes(["other"], tmp_path, "other.sqlite")
    fake.seed_release(
        DB_ID, f"{DB_ID}-2026-12-09", other, _head(code_repo), "2026-12-09T00:00:00+00:00"
    )
    adapter = _make(tmp_path, fake, code_repo)
    adapter.save()
    assert f"{DB_ID}-2026-12-09" in fake.releases
    assert len(fake.releases) == 2  # rolling + the seeded formal only


def test_save_skips_snapshot_when_bytes_unchanged(tmp_path, fake, code_repo):
    raw = _db_bytes(["same"], tmp_path, "same.sqlite")
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "master.sqlite").write_bytes(raw)
    fake.seed_release(DB_ID, f"{DB_ID}-2020-01-01", raw, _head(code_repo), OLD_ON)
    adapter = _make(tmp_path, fake, code_repo, min_days_between_releases=0)
    adapter.save()
    assert f"{DB_ID}-2020-01-01" in fake.releases
    assert len(fake.releases) == 2


def test_save_never_clobbers_existing_dated_tag(tmp_path, fake, code_repo):
    from datetime import datetime

    today = datetime.now(UTC).date().isoformat()
    _write_db(tmp_path / "data" / "master.sqlite", ["new"])
    other = _db_bytes(["old"], tmp_path, "old.sqlite")
    seeded = fake.seed_release(DB_ID, f"{DB_ID}-{today}", other, _head(code_repo), OLD_ON)
    before = {aid: a["content"] for aid, a in seeded["assets"].items()}
    adapter = _make(tmp_path, fake, code_repo, min_days_between_releases=0)
    adapter.save()
    after = {aid: a["content"] for aid, a in fake.releases[f"{DB_ID}-{today}"]["assets"].items()}
    assert before == after


# -- client -------------------------------------------------------------------


def test_client_create_is_idempotent_on_422(fake):
    client = _GitHubReleaseClient(REPO, "dummy", fake.api_base)
    first = client.create_release("x-latest", "x", "body")
    second = client.create_release("x-latest", "x", "body")
    assert first["id"] == second["id"]


def test_client_delete_missing_asset_is_quiet(fake):
    _GitHubReleaseClient(REPO, "dummy", fake.api_base).delete_asset(999999)


def test_client_missing_release_is_none(fake):
    assert _GitHubReleaseClient(REPO, "dummy", fake.api_base).get_release_by_tag("nope") is None


def test_client_list_follows_pagination(fake):
    for i in range(3):
        fake.seed_release(DB_ID, f"{DB_ID}-2020-01-0{i + 1}", b"raw", "c" * 40, OLD_ON)
    releases = _GitHubReleaseClient(REPO, "dummy", fake.api_base).list_releases(per_page=1)
    assert len(releases) == 3
