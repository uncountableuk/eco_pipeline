"""GitHub transport hardening: pooling, ETag, rate limits, retries, redirects."""

from __future__ import annotations

import pytest

from eco_pipeline.sqlite_release.exceptions import GitHubAPIError
from eco_pipeline.sqlite_release.github_client import _GitHubReleaseClient
from tests.fake_github import FakeGitHub
from tests.fakes import FakeLog

REPO = "o/r"
TOKEN = "test-token"  # noqa: S105 - fake credential for in-process doubles


@pytest.fixture
def fake():
    server = FakeGitHub().start()
    try:
        yield server
    finally:
        server.stop()


def _client(fake, **kwargs):
    kwargs.setdefault("api_base", fake.api_base)
    return _GitHubReleaseClient(REPO, TOKEN, **kwargs)


def test_list_releases_paginates(fake):
    for i in range(3):
        fake.seed_release(f"db-{i}", f"db-{i}-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
    client = _client(fake)
    assert len(client.list_releases(per_page=1)) == 3


def test_list_pull_requests_for_commit_paginates(fake):
    sha = "a" * 40
    expected = [
        {"number": 12, "merged_at": "2026-12-15T00:00:00Z", "merge_commit_sha": "b" * 40},
        {"number": 13, "merged_at": None, "merge_commit_sha": None},
    ]
    fake.pull_requests_by_commit[sha] = expected

    actual = _client(fake).list_pull_requests_for_commit(sha, per_page=1)

    assert actual == expected
    assert fake.calls == [
        ("GET", f"/repos/o/r/commits/{sha}/pulls"),
        ("GET", f"/repos/o/r/commits/{sha}/pulls"),
    ]


def test_list_pull_requests_for_commit_rejects_bad_sha_before_network(fake):
    client = _client(fake)

    with pytest.raises(ValueError, match="40- or 64-character hexadecimal"):
        client.list_pull_requests_for_commit("../release")

    assert fake.calls == []


def test_list_pull_requests_for_commit_surfaces_api_failure(fake):
    sha = "a" * 40
    fake.fail_plan.append(
        {
            "method": "GET",
            "path": f"/repos/o/r/commits/{sha}/pulls",
            "status": 403,
            "body": {"message": "insufficient permission"},
        }
    )

    with pytest.raises(GitHubAPIError, match="insufficient permission"):
        _client(fake).list_pull_requests_for_commit(sha)


def test_list_pull_requests_for_commit_rejects_malformed_response(fake):
    sha = "a" * 40
    fake.fail_plan.append(
        {
            "method": "GET",
            "path": f"/repos/o/r/commits/{sha}/pulls",
            "status": 200,
            "body": {"not": "a list"},
        }
    )

    with pytest.raises(GitHubAPIError, match="response was not a list of objects"):
        _client(fake).list_pull_requests_for_commit(sha)


def test_list_pull_requests_for_commit_rejects_invalid_page_size(fake):
    with pytest.raises(ValueError, match="per_page must be between 1 and 100"):
        _client(fake).list_pull_requests_for_commit("a" * 40, per_page=101)

    assert fake.calls == []


def test_etag_round_trip_and_304(fake):
    fake.seed_release("db", "db-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
    client = _client(fake)
    data, etag = client.get_release_with_etag("db-latest")
    assert data is not None and etag
    assert client.release_not_modified("db-latest", etag) == (True, etag)
    assert client.release_not_modified("db-latest", '"stale"')[0] is False
    assert client.release_not_modified("db-latest", None) == (False, None)


def test_rate_limit_backs_off_and_logs(fake):
    log = FakeLog()
    client = _client(fake, log=log)
    fake.fail_plan.append(
        {"method": "GET", "status": 429, "headers": {"Retry-After": "0"}, "body": {}}
    )
    fake.seed_release("db", "db-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
    assert client.get_release_by_tag("db-latest") is not None
    assert log.codes("WARN") == ["GITHUB_RATE_LIMITED"]


def test_upload_retries_ghost_422_then_succeeds(fake, tmp_path):
    release = fake.seed_release("db", "db-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
    client = _client(fake)
    target = tmp_path / "db.sqlite.gz"
    target.write_bytes(b"payload-bytes")
    fake.fail_plan.append(
        {"method": "POST", "path": "/uploads", "status": 422, "body": {"message": "exists"}}
    )
    rid = release["id"]
    template = f"{fake.api_base}/uploads/repos/o/r/releases/{rid}/assets{{?name,label}}"
    out = client.upload_asset(template, "f.sqlite.gz", target, "application/gzip")
    assert out["name"] == "f.sqlite.gz"


def test_pooled_reconnect_after_server_side_close(fake):
    client = _client(fake)
    fake.seed_release("db", "db-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
    assert client.get_release_by_tag("db-latest") is not None
    # Drop every pooled socket without closing cleanly: next call reconnects.
    for key in list(client._pool):
        client._drop_connection(client._pool, key)
    assert client.get_release_by_tag("db-latest") is not None


def test_cross_host_redirect_strips_authorization(fake, tmp_path, monkeypatch):
    # Force the pooled path: proxies would route around it.
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.delenv("http_proxy", raising=False)
    server_b = FakeGitHub().start()
    try:
        seeded = server_b.seed_release(
            "other", "other-latest", b"data-bytes", "c" * 40, "2026-01-01T00:00:00+00:00"
        )
        bid = next(iter(seeded["assets"]))
        # Point a same-host asset at server B with an absolute redirect.
        release = fake.seed_release("db", "db-latest", b"x", "c" * 40, "2026-01-01T00:00:00+00:00")
        aid = next(iter(release["assets"]))
        server_b_url = f"{server_b.api_base}/raw/{bid}"
        fake.releases["db-latest"]["assets"][aid]["redirect_abs"] = server_b_url
        client = _client(fake)
        dest = tmp_path / "cross.bin"
        client.download_to(f"{fake.api_base}/dl/{aid}", str(dest))
        import gzip as _gzip

        assert _gzip.decompress(dest.read_bytes()) == b"data-bytes"
        assert server_b.auth_seen and server_b.auth_seen[-1] is None
    finally:
        server_b.stop()


def test_use_pool_respects_proxy_env(monkeypatch):
    from eco_pipeline.sqlite_release import github_client as mod

    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.setenv("https_proxy", "http://127.0.0.1:9")
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.delenv("NO_PROXY", raising=False)
    assert mod._GitHubReleaseClient._use_pool("https://api.github.com/x") is False
    monkeypatch.setenv("no_proxy", "*")
    assert mod._GitHubReleaseClient._use_pool("https://api.github.com/x") is True
