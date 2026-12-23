"""Epicollect transport: stubbed sessions only, zero live calls."""

from __future__ import annotations

import zipfile
from typing import Any

import pytest

from eco_pipeline.epicollect import (
    EpicollectCredentials,
    EpicollectExport,
    EpicollectProject,
    EpicollectPullSpec,
)

SURVEY_CSV = "ec5_uuid,created_at,2_Site_Name\nuuid-1,2026-05-20T10:00:00.000+0000,Meadow\n"
BRANCH_CSV = (
    "ec5_branch_owner_uuid,ec5_branch_uuid,created_at\nuuid-1,quad-1,2026-05-20T10:00:00.000+0000\n"
)


class _Response:
    def __init__(self, status=200, text="", json_data=None, content=b""):
        self.status_code = status
        self.text = text
        self._json = json_data if json_data is not None else {}
        self.content = content

    def json(self):
        return self._json


def _spec() -> EpicollectPullSpec:
    return EpicollectPullSpec(
        entries=(
            EpicollectExport("form", "main-ref", "survey.csv"),
            EpicollectExport("branch", "branch-ref", "branch.csv"),
        ),
        from_date="2026-05-01",
        end_date="2026-05-31",
    )


class _Session:
    """Scriptable stub: token POSTs counted, GETs dispatched by URL."""

    def __init__(self, get_handler=None, token="tok-123", media=None):  # noqa: S107 - stub defaults, not credentials
        self._get_handler = get_handler or (lambda url, headers: _Response(text=SURVEY_CSV))
        self._token = token
        self._media = media
        self.posts: list[str] = []
        self.gets: list[str] = []

    def post(self, url, data=None, timeout=None):
        self.posts.append(url)
        return _Response(json_data={"access_token": self._token})

    def get(self, url, headers=None, timeout=None):
        self.gets.append(url)
        if self._media is not None and "export/media" in url:
            name = url.rsplit("name=", 1)[-1]
            if name in self._media:
                return _Response(content=self._media[name])
            return _Response(status=404)
        return self._get_handler(url, headers)


def _entries_session(**kwargs: Any) -> _Session:
    def handle(url: str, headers: Any) -> _Response:
        if "branch_ref=" in url:
            return _Response(text=BRANCH_CSV)
        return _Response(text=SURVEY_CSV)

    return _Session(get_handler=handle, **kwargs)


def _creds(secret: str = "s3cret") -> EpicollectCredentials:  # noqa: S107 - stub default, not a credential
    return EpicollectCredentials(client_id="cid", client_secret=secret, project_slug="test-slug")


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    """Neutralise rate-limit backoff: production sleeps stay verbatim, tests run fast."""
    import time as _time

    monkeypatch.setattr(_time, "sleep", lambda seconds: None)


def test_construction_is_offline_safe_without_secret():
    project = EpicollectProject(_creds(secret=""))
    assert project.pull_adapter(_spec()).spec.entries[0].filename == "survey.csv"


def test_missing_session_fails_loudly(tmp_path):
    project = EpicollectProject(_creds())
    with pytest.raises(RuntimeError, match="needs a session"):
        project.pull_adapter(_spec()).get_zip(tmp_path / "o.zip")


def test_missing_secret_fails_at_fetch_not_build(tmp_path):
    project = EpicollectProject(_creds(secret=""), _entries_session())
    with pytest.raises(RuntimeError, match="secret"):
        project.pull_adapter(_spec()).get_zip(tmp_path / "out.zip")
    with pytest.raises(RuntimeError, match="secret"):
        project.download("a.jpg", tmp_path / "a.jpg")


def test_token_and_zip_round_trip_shares_one_token(tmp_path):
    session = _entries_session()
    project = EpicollectProject(_creds(), session)
    out = tmp_path / "nested" / "package.zip"
    project.pull_adapter(_spec()).get_zip(out)
    with zipfile.ZipFile(out) as bundle:
        assert set(bundle.namelist()) == {"survey.csv", "branch.csv"}
        assert "uuid-1" in bundle.read("survey.csv").decode()
        assert "quad-1" in bundle.read("branch.csv").decode()
    assert session.posts == ["https://five.epicollect.net/api/oauth/token"]
    project.download("photo.jpg", tmp_path / "photo.jpg")
    assert len(session.posts) == 1  # token cached across records + media


def test_get_zip_sends_date_filter_and_refs(tmp_path):
    session = _entries_session()
    project = EpicollectProject(_creds(), session)
    project.pull_adapter(_spec()).get_zip(tmp_path / "out.zip")
    assert any("form_ref=main-ref" in url for url in session.gets)
    assert any("branch_ref=branch-ref" in url for url in session.gets)
    assert any(
        "filter_from=2026-05-01" in url and "filter_to=2026-05-31" in url for url in session.gets
    )


def test_pagination_assembles_pages(tmp_path):
    page1 = "h1,h2\n" + "\n".join(f"r{i},x" for i in range(500))
    calls = {"n": 0}

    def handle(url: str, headers: Any) -> _Response:
        calls["n"] += 1
        if "page=1" in url:
            return _Response(text=page1)
        return _Response(text="h1,h2\nlast,x")

    project = EpicollectProject(_creds(), _Session(get_handler=handle))
    text = project.export_csv(EpicollectExport("form", "r", "f.csv"), "2026-05-01", "2026-05-31")
    assert len(text.strip().splitlines()) == 1 + 500 + 1
    assert calls["n"] == 2


def test_429_then_success(tmp_path):
    attempts = {"n": 0}

    def handle(url: str, headers: Any) -> _Response:
        attempts["n"] += 1
        if attempts["n"] == 1:
            return _Response(status=429)
        return _Response(text=SURVEY_CSV)

    project = EpicollectProject(_creds(), _Session(get_handler=handle))
    assert "uuid-1" in project.export_csv(
        EpicollectExport("form", "r", "f.csv"), "2026-05-01", "2026-05-31"
    )


def test_429_exhausted_raises():
    project = EpicollectProject(
        _creds(), _Session(get_handler=lambda url, headers: _Response(status=429))
    )
    with pytest.raises(RuntimeError, match="max retries"):
        project.export_csv(EpicollectExport("form", "r", "f.csv"), "2026-05-01", "2026-05-31")


def test_export_non200_raises():
    project = EpicollectProject(
        _creds(), _Session(get_handler=lambda url, headers: _Response(status=500))
    )
    with pytest.raises(RuntimeError, match="API request failed"):
        project.export_csv(EpicollectExport("form", "r", "f.csv"), "2026-05-01", "2026-05-31")


def test_fetch_forms_round_trip():
    forms = [{"ref": "main-ref", "inputs": [{"type": "branch", "ref": "b1"}]}]

    def handle(url: str, headers: Any) -> _Response:
        assert "export/project/test-slug" in url
        return _Response(json_data={"data": {"project": {"forms": forms}}})

    assert EpicollectProject(_creds(), _Session(get_handler=handle)).fetch_forms() == forms


def test_fetch_forms_empty_and_error():
    empty = EpicollectProject(
        _creds(),
        _Session(
            get_handler=lambda url, headers: _Response(
                json_data={"data": {"project": {"forms": []}}}
            )
        ),
    )
    with pytest.raises(RuntimeError, match="No forms"):
        empty.fetch_forms()
    broken = EpicollectProject(
        _creds(), _Session(get_handler=lambda url, headers: _Response(status=503))
    )
    with pytest.raises(RuntimeError, match="project structure"):
        broken.fetch_forms()


def test_media_download_and_404(tmp_path):
    session = _Session(
        get_handler=lambda url, headers: (
            _Response(status=404) if "missing" in url else _Response(content=b"bytes")
        )
    )
    project = EpicollectProject(_creds(), session)
    dest = tmp_path / "p.jpg"
    assert project.download("p.jpg", dest) is True
    assert dest.read_bytes() == b"bytes"
    assert project.download("missing.jpg", tmp_path / "m.jpg") is False


def test_media_401_refreshes_once(tmp_path):
    calls = {"n": 0}

    def handle(url: str, headers: Any) -> _Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return _Response(status=401)
        return _Response(content=b"img")

    session = _Session(get_handler=handle)
    project = EpicollectProject(_creds(), session)
    assert project.download("p.jpg", tmp_path / "p.jpg") is True
    assert len(session.posts) == 2  # initial token + post-401 refresh
    assert (tmp_path / "p.jpg").read_bytes() == b"img"


def test_media_persistent_failure_raises(tmp_path):
    project = EpicollectProject(
        _creds(), _Session(get_handler=lambda url, headers: _Response(status=500))
    )
    with pytest.raises(RuntimeError, match="media fetch failed"):
        project.download("p.jpg", tmp_path / "p.jpg")


def test_token_response_without_token_raises(tmp_path):
    session = _entries_session(token=None)
    session.post = lambda url, data=None, timeout=None: _Response(json_data={})
    with pytest.raises(RuntimeError, match="access_token"):
        EpicollectProject(_creds(), session).pull_adapter(_spec()).get_zip(tmp_path / "o.zip")


class _FakeLog:
    """RunLog double: records (level, code, message, data)."""

    def __init__(self):
        self.records = []

    def info(self, code, message="", data=None, **ctx):
        self.records.append(("INFO", code, message, {**(data or {}), **ctx}))

    def warn(self, code, message="", data=None, **ctx):
        self.records.append(("WARN", code, message, {**(data or {}), **ctx}))


def _logged_project(session, log=None):
    from eco_pipeline.epicollect import EpicollectCredentials, EpicollectProject

    log = log if log is not None else _FakeLog()
    project = EpicollectProject(
        EpicollectCredentials("cid", "s3cret", "test-slug"), session=session, log=log
    )
    return project, log


def test_unbound_project_stays_silent(tmp_path):
    from eco_pipeline.epicollect import EpicollectProject

    project = EpicollectProject(_creds(), session=_entries_session(media={"a.jpg": b"b"}))
    project.pull_adapter(_spec()).get_zip(tmp_path / "o.zip")
    assert project.download("a.jpg", tmp_path / "a.jpg") is True


def test_every_call_emits_through_the_run_log(tmp_path):
    session = _entries_session(media={"a.jpg": b"bytes"})
    project, log = _logged_project(session)
    project.pull_adapter(_spec()).get_zip(tmp_path / "o.zip")
    assert project.download("a.jpg", tmp_path / "a.jpg") is True
    assert project.download("gone.jpg", tmp_path / "g.jpg") is False
    codes = [code for _, code, _, _ in log.records]
    assert codes.count("EPICOLLECT_TOKEN_REFRESHED") == 1  # shared token, one fetch
    assert codes.count("EPICOLLECT_EXPORT_FETCHED") == 2  # one per spec entry
    assert codes.count("EPICOLLECT_PULL_PACKED") == 1
    assert codes.count("EPICOLLECT_MEDIA_FETCHED") == 1
    assert codes.count("EPICOLLECT_MEDIA_MISSING") == 1
    packed = next(d for _, c, _, d in log.records if c == "EPICOLLECT_PULL_PACKED")
    assert packed["entries"] == 2 and packed["bytes"] > 0
    assert "s3cret" not in str(log.records)  # secrets never ride the log


def test_rate_limit_wait_is_warned(tmp_path):
    from eco_pipeline.epicollect import EpicollectExport

    attempts = {"n": 0}

    def handle(url, headers):
        attempts["n"] += 1
        if attempts["n"] == 1:
            return _Response(status=429)
        return _Response(text=SURVEY_CSV)

    project, log = _logged_project(_Session(get_handler=handle))
    project.export_csv(EpicollectExport("form", "r", "f.csv"), "2026-05-01", "2026-05-31")
    warns = [r for r in log.records if r[0] == "WARN" and r[1] == "EPICOLLECT_RATE_LIMITED"]
    assert len(warns) == 1 and warns[0][3]["wait_s"] == 6


def _gated_project(max_days, session=None):
    from eco_pipeline.epicollect import EpicollectCredentials, EpicollectProject

    return EpicollectProject(
        EpicollectCredentials("cid", "s3cret", "test-slug"),
        session=session or _Session(),
        max_media_age_days=max_days,
    )


def test_stale_captures_skip_without_touching_the_network(tmp_path):
    session = _Session(media={"fresh.jpg": b"fresh-bytes"})
    project = _gated_project(21, session)
    # June 2025 capture: far past a 21-day grace period (relative to the real today).
    assert (
        project.download("a_1754000000.jpg", tmp_path / "a.jpg", captured_at="2025-08-01") is False
    )
    assert session.gets == [] and session.posts == []


def test_fresh_and_undatable_captures_still_fetch(tmp_path):
    session = _Session(media={"fresh.jpg": b"fresh-bytes"})
    project = _gated_project(10_000, session)
    assert project.download("fresh.jpg", tmp_path / "fresh.jpg", captured_at="2025-12-20") is True
    assert project.download("gone.jpg", tmp_path / "gone.jpg", captured_at=None) is False
    assert project.download("weird.jpg", tmp_path / "w.jpg", captured_at="not-a-date") is False
    assert len(session.gets) == 3


def test_age_gate_uses_injected_clock(tmp_path):
    from datetime import UTC, datetime

    from eco_pipeline.epicollect import EpicollectCredentials, EpicollectProject
    from tests.fakes import ManualClock

    session = _Session(media={"new.jpg": b"new-bytes"})
    project = EpicollectProject(
        EpicollectCredentials("cid", "s3cret", "test-slug"),
        session=session,
        max_media_age_days=21,
        clock=ManualClock(datetime(2026, 6, 1, tzinfo=UTC)),
    )
    assert project.download("old.jpg", tmp_path / "old.jpg", captured_at="2026-05-01") is False
    assert session.posts == [] and session.gets == []  # stale skip is fully offline
    assert project.download("new.jpg", tmp_path / "new.jpg", captured_at="2026-05-20") is True
    assert len(session.gets) == 1


def test_skip_is_logged_with_age(tmp_path):
    project, log = _logged_project(_Session())
    gated = _gated_project(21, project._session)
    gated.bind_log(log)
    assert gated.download("a_1754000000.jpg", tmp_path / "a.jpg", captured_at="2025-08-01") is False
    codes = [code for _, code, _, _ in log.records]
    assert codes == ["EPICOLLECT_MEDIA_SKIPPED_STALE"]
    assert log.records[0][3]["captured_at"] == "2025-08-01"


def test_skip_boundary_is_inclusive(tmp_path):
    import datetime

    today = datetime.datetime.now(datetime.UTC).date()
    fresh_day = (today - datetime.timedelta(days=21)).isoformat()
    session = _Session(media={"p.jpg": b"bytes"})
    project = _gated_project(21, session)
    assert project.download("p.jpg", tmp_path / "p.jpg", captured_at=fresh_day) is True
    assert len(session.gets) == 1


def test_epicollect_project_and_pull_adapter_binding_surface(tmp_path):
    from tests.fakes import ManualClock

    project = EpicollectProject(_creds(), _Session())
    clock = ManualClock()
    assert project.bind_clock(clock) is project
    assert project._clock is clock
    adapter = project.pull_adapter(_spec())
    assert adapter.kind == "api"
    assert adapter.asset_id.startswith("api:epicollect-pull/2026-05-01/2026-05-31/")
    assert "Epicollect pull" in adapter.label
    assert "survey.csv" in adapter.describe_markdown()
    log = object()
    assert adapter.bind_log(log) is adapter
    assert adapter.bind_clock(clock) is adapter
    assert project._clock is clock
