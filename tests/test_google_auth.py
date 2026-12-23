"""GoogleOAuth stdlib refresh, redaction and rclone credential bridge."""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest

from eco_pipeline.folders import GoogleDrive
from eco_pipeline.google_auth import TOKEN_URL, GoogleOAuth
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.runlog import RunLog
from tests.fakes import FakeSyncRunner, ManualClock


def _token_json(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "client_id": "token-cid",
        "client_secret": "token-secret",
        "refresh_token": "refresh-token-value",
        "token_uri": TOKEN_URL,
        "type": "authorized_user",
    }
    base.update(overrides)
    return base


def _b64(data: dict[str, Any]) -> str:
    return base64.b64encode(json.dumps(data).encode("utf-8")).decode("ascii")


class _Response:
    def __init__(self, status: int = 200, payload: dict[str, Any] | None = None) -> None:
        self.status = status
        self._body = json.dumps(payload or {}).encode("utf-8")
        self.closed = False

    def read(self) -> bytes:
        return self._body

    def close(self) -> None:
        self.closed = True


class _Opener:
    def __init__(self, responses: list[_Response] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[tuple[Any, float]] = []

    def __call__(self, request: Any, timeout: float = 30.0) -> _Response:
        self.calls.append((request, timeout))
        if self.responses:
            return self.responses.pop(0)
        return _Response(payload={"access_token": "fresh-access", "expires_in": 3600})


def _oauth(**kwargs: Any) -> GoogleOAuth:
    defaults: dict[str, Any] = {
        "client_id": "arg-cid",
        "client_secret": "arg-secret",
        "oauth_token_b64": _b64(_token_json()),
        "clock": ManualClock(),
        "opener": _Opener(),
    }
    defaults.update(kwargs)
    return GoogleOAuth(**defaults)


def test_parses_base64_and_raw_json_tokens():
    b64 = _oauth()
    assert b64.rclone_credentials()["GOOGLE_DRIVE_CLIENT_ID"] == "arg-cid"
    raw = _oauth(oauth_token_b64=json.dumps(_token_json()))
    assert raw.rclone_credentials()["GOOGLE_DRIVE_CLIENT_ID"] == "arg-cid"


def test_explicit_client_overrides_take_precedence():
    auth = GoogleOAuth(
        client_id="override-cid",
        client_secret="override-secret",  # noqa: S106 - test fixture, not a credential
        oauth_token_b64=_b64(_token_json()),
    )
    creds = auth.rclone_credentials()
    assert creds["GOOGLE_DRIVE_CLIENT_ID"] == "override-cid"
    assert creds["GOOGLE_DRIVE_CLIENT_SECRET"] == "override-secret"  # noqa: S105 - fixture


def test_token_values_used_without_overrides():
    auth = GoogleOAuth(oauth_token_b64=_b64(_token_json()))
    creds = auth.rclone_credentials()
    assert creds["GOOGLE_DRIVE_CLIENT_ID"] == "token-cid"
    assert creds["GOOGLE_DRIVE_CLIENT_SECRET"] == "token-secret"  # noqa: S105 - fixture


def test_construction_is_lazy_and_fetch_fails_loudly():
    auth = GoogleOAuth()
    with pytest.raises(RuntimeError, match="token missing"):
        auth.access_token()
    bad = GoogleOAuth(oauth_token_b64="not-json-or-base64")  # noqa: S106 - fixture
    with pytest.raises(RuntimeError, match=r"neither raw JSON nor base64|valid JSON"):
        bad.access_token()


def test_refresh_request_shape_and_cache_until_expiry():
    clock = ManualClock()
    opener = _Opener([_Response(payload={"access_token": "tok-1", "expires_in": 3600})])
    auth = _oauth(clock=clock, opener=opener)

    assert auth.access_token() == "tok-1"
    assert auth.access_token() == "tok-1"
    assert len(opener.calls) == 1
    request, timeout = opener.calls[0]
    assert request.full_url == TOKEN_URL
    assert request.get_method() == "POST"
    assert timeout == 30.0
    body = request.data.decode("utf-8")
    assert "grant_type=refresh_token" in body
    assert "client_id=arg-cid" in body
    assert "client_secret=arg-secret" in body
    assert "refresh_token=refresh-token-value" in body
    assert request.get_header("Content-type") == "application/x-www-form-urlencoded"

    clock.tick(3601)
    opener.responses.append(_Response(payload={"access_token": "tok-2", "expires_in": 60}))
    assert auth.access_token() == "tok-2"
    assert len(opener.calls) == 2


def test_refresh_errors_are_plain_english():
    opener = _Opener([_Response(status=400, payload={"error": "invalid_grant"})])
    auth = _oauth(opener=opener)
    with pytest.raises(RuntimeError, match="HTTP 400"):
        auth.access_token()
    no_token = _oauth(opener=_Opener([_Response(payload={"expires_in": 3600})]))
    with pytest.raises(RuntimeError, match="no access_token"):
        no_token.access_token()
    bad_expiry = _oauth(opener=_Opener([_Response(payload={"access_token": "x"})]))
    bad_expiry._exchange_refresh_token = lambda: {  # type: ignore[method-assign]
        "access_token": "x",
        "expires_in": "soon",
    }
    with pytest.raises(RuntimeError, match="invalid expires_in"):
        bad_expiry.access_token()


def test_missing_client_fields_fail_lazily():
    token = _token_json(client_id="", client_secret="")
    auth = GoogleOAuth(oauth_token_b64=_b64(token), opener=_Opener())
    with pytest.raises(RuntimeError, match="client_id missing"):
        auth.access_token()
    no_refresh = _token_json()
    no_refresh.pop("refresh_token")
    auth2 = GoogleOAuth(
        client_id="cid",
        client_secret="sec",  # noqa: S106 - test fixture, not a credential
        oauth_token_b64=_b64(no_refresh),
        opener=_Opener(),
    )
    with pytest.raises(RuntimeError, match="no refresh_token"):
        auth2.access_token()


def test_secrets_registered_for_redaction(tmp_path):
    log = RunLog(tmp_path / "logs", "oauth")
    token_b64 = _b64(_token_json())
    auth = _oauth(
        client_secret="arg-secret",  # noqa: S106 - test fixture, not a credential
        oauth_token_b64=token_b64,
        log=log,
    )
    assert "arg-secret" in log.secrets
    assert token_b64 in log.secrets
    assert "refresh-token-value" in log.secrets
    auth.access_token()
    assert "fresh-access" in log.secrets
    log.info(
        "TEST_EVENT",
        f"secret arg-secret refresh-token-value fresh-access token-cid {token_b64}",
        {"detail": "fresh-access"},
    )
    raw = log.path.read_text(encoding="utf-8")
    for secret in ("arg-secret", "refresh-token-value", "fresh-access", token_b64):
        assert secret not in raw
    assert "[REDACTED]" in raw


def test_bind_log_and_alias_methods(tmp_path):
    log = RunLog(tmp_path / "logs", "oauth")
    auth = _oauth()
    auth.bind_log(log)
    assert "arg-secret" in log.secrets
    assert auth.get_access_token() == "fresh-access"
    assert auth.headers() == {"Authorization": "Bearer fresh-access"}
    auth.invalidate()
    assert auth.access_token() == "fresh-access"


def test_rclone_credentials_bridge_into_google_drive(tmp_path):
    auth = _oauth()
    creds = auth.rclone_credentials()
    assert set(creds) == {
        "GOOGLE_DRIVE_CLIENT_ID",
        "GOOGLE_DRIVE_CLIENT_SECRET",
        "GOOGLE_DRIVE_OAUTH_TOKEN_B64",
    }
    decoded = json.loads(base64.b64decode(creds["GOOGLE_DRIVE_OAUTH_TOKEN_B64"]))
    assert decoded["refresh_token"] == "refresh-token-value"  # noqa: S105 - fixture
    assert decoded["client_id"] == "arg-cid"
    assert decoded["client_secret"] == "arg-secret"  # noqa: S105 - fixture

    conf = tmp_path / "rclone.conf"
    drive = GoogleDrive(auth=auth, runner=FakeSyncRunner(), config_path=conf)
    drive._ensure_configured()
    text = conf.read_text(encoding="utf-8")
    assert "client_id = arg-cid" in text
    assert "client_secret = arg-secret" in text
    assert "refresh_token" in text

    explicit = GoogleDrive(
        {"GOOGLE_DRIVE_CLIENT_ID": "explicit"},
        auth=auth,
        runner=FakeSyncRunner(),
        config_path=tmp_path / "explicit.conf",
    )
    assert explicit._resolved_credentials()["GOOGLE_DRIVE_CLIENT_ID"] == "explicit"


def test_pipeline_registers_google_auth(tmp_path):
    pipe = Pipeline(
        tmp_path / "data",
        release_adapter_factory=lambda db_id: None,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    auth = pipe.register_google_auth(
        "google-default",
        client_id="cid",
        client_secret="sec",  # noqa: S106 - test fixture, not a credential
        oauth_token_b64=_b64(_token_json()),
    )
    assert auth is pipe.google_auth("google-default")
    assert pipe.google_auths["google-default"] is auth
    assert "sec" in pipe.log.secrets
    with pytest.raises(ValueError, match="already registered"):
        pipe.register_google_auth("google-default")
    with pytest.raises(ValueError, match="unknown google auth"):
        pipe.google_auth("missing")
    with pytest.raises(ValueError, match="non-empty name"):
        pipe.register_google_auth("")
