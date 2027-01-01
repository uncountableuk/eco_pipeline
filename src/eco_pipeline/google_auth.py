"""Stdlib Google OAuth refresh for user credentials.

Parses an authorized-user token (base64 or raw JSON), exchanges its
``refresh_token`` at Google's OAuth token endpoint with ``urllib.request``,
and caches the minted bearer token in memory until expiry. Construction is
offline-safe: missing or malformed credentials only surface when a bearer
token is actually requested. Secret values are registered with the run's
``RunLog`` so central redaction covers them everywhere.
"""

from __future__ import annotations

import base64
import binascii
import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from eco_pipeline.interfaces import Clock

TOKEN_URL = "https://oauth2.googleapis.com/token"  # noqa: S105 - endpoint URL, not a credential
_DEFAULT_TIMEOUT = 30.0


def _status_code(response: Any) -> int:
    for attr in ("status", "status_code"):
        value = getattr(response, attr, None)
        if value is not None:
            return int(value)
    getcode = getattr(response, "getcode", None)
    if callable(getcode):
        code = getcode()
        if code is not None:
            return int(code)
    return 200


def _read_body(response: Any) -> bytes:
    read = getattr(response, "read", None)
    if callable(read):
        raw = read()
        if isinstance(raw, bytes):
            return raw
        if isinstance(raw, bytearray):
            return bytes(raw)
        if isinstance(raw, str):
            return raw.encode("utf-8")
    return b""


def _read_json(response: Any) -> dict[str, Any]:
    reader = getattr(response, "read", None)
    if callable(reader):
        raw = _read_body(response)
        parsed = json.loads(raw.decode("utf-8"))
    else:
        json_method = getattr(response, "json", None)
        if not callable(json_method):
            raise RuntimeError("Google OAuth response has no readable JSON body")
        parsed = json_method()
    if not isinstance(parsed, dict):
        raise RuntimeError("Google OAuth response JSON must be an object")
    return parsed


def _close(response: Any) -> None:
    close = getattr(response, "close", None)
    if callable(close):
        close()


def _decode_token_text(raw: str) -> dict[str, Any]:
    text = raw.strip()
    if not text:
        raise RuntimeError(
            "Google OAuth token missing: provide oauth_token_b64 (base64 or raw JSON)"
        )
    if text.startswith("{"):
        try:
            parsed = json.loads(text)
        except ValueError as exc:
            raise RuntimeError(f"Google OAuth token is not valid JSON: {exc}") from None
    else:
        padded = text + "=" * (-len(text) % 4)
        try:
            decoded = base64.b64decode(padded).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError, ValueError):
            try:
                decoded = base64.urlsafe_b64decode(padded).decode("utf-8")
            except (binascii.Error, UnicodeDecodeError, ValueError):
                raise RuntimeError("Google OAuth token is neither raw JSON nor base64") from None
        try:
            parsed = json.loads(decoded)
        except ValueError as exc:
            raise RuntimeError(f"Google OAuth token is not valid JSON: {exc}") from None
    if not isinstance(parsed, dict):
        raise RuntimeError("Google OAuth token JSON must be an object")
    for wrapper in ("installed", "web"):
        inner = parsed.get(wrapper)
        if isinstance(inner, Mapping) and "refresh_token" not in parsed:
            return dict(inner)
    return dict(parsed)


class GoogleOAuth:
    """Lazy user-OAuth credential refresher (stdlib only).

    ``client_id``/``client_secret`` arguments override values embedded in the
    authorized-user token. ``opener`` is an injectable seam mirroring
    ``urllib.request.urlopen`` (tests pass an in-process fake).
    """

    def __init__(
        self,
        client_id: str = "",
        client_secret: str = "",
        oauth_token_b64: str = "",
        *,
        oauth_token: str = "",
        log: Any = None,
        clock: Clock | None = None,
        opener: Callable[..., Any] | None = None,
        token_url: str = TOKEN_URL,
        timeout: float = _DEFAULT_TIMEOUT,
    ) -> None:
        self._client_id_arg = client_id
        self._client_secret_arg = client_secret
        self._oauth_token_b64 = oauth_token_b64
        self._oauth_token = oauth_token
        self._log = log
        self._clock = clock
        self._opener = opener
        self._token_url = token_url
        self._timeout = timeout
        self._token_data: dict[str, Any] | None = None
        self._access_token: str | None = None
        self._access_expiry: datetime | None = None
        self._register_secret(client_secret)
        self._register_secret(oauth_token_b64)
        self._register_secret(oauth_token)
        if log is not None:
            self._preload_token_secrets()

    # -- binding / redaction --------------------------------------------

    def _preload_token_secrets(self) -> None:
        """Best-effort offline parse so token secrets join redaction early."""
        try:
            self._token()
        except RuntimeError:
            return

    def bind_log(self, log: Any) -> GoogleOAuth:
        """Bind a RunLog after construction and register known secrets."""
        self._log = log
        self._register_secret(self._client_secret_arg)
        self._register_secret(self._oauth_token_b64)
        self._register_secret(self._oauth_token)
        if self._token_data is not None:
            self._register_secret(self._token_data.get("client_secret"))
            self._register_secret(self._token_data.get("refresh_token"))
            self._register_secret(self._token_data.get("access_token"))
        else:
            self._preload_token_secrets()
        if self._access_token:
            self._register_secret(self._access_token)
        return self

    def bind_clock(self, clock: Clock | None) -> GoogleOAuth:
        """Bind the run clock (token expiry uses it when set)."""
        self._clock = clock
        return self

    def _register_secret(self, value: Any) -> None:
        if not isinstance(value, str) or not value or self._log is None:
            return
        adder = getattr(self._log, "add_secrets", None)
        if callable(adder):
            adder(value)
            return
        secrets = getattr(self._log, "secrets", None)
        if isinstance(secrets, list) and value not in secrets:
            secrets.append(value)

    # -- credential parsing ---------------------------------------------

    def _token(self) -> dict[str, Any]:
        if self._token_data is None:
            raw = self._oauth_token_b64 or self._oauth_token
            data = _decode_token_text(raw)
            self._token_data = data
            self._register_secret(data.get("client_secret"))
            self._register_secret(data.get("refresh_token"))
            self._register_secret(data.get("access_token"))
        return self._token_data

    def _client_id(self) -> str:
        value = self._client_id_arg or self._token().get("client_id") or ""
        if not isinstance(value, str) or not value:
            raise RuntimeError("Google OAuth client_id missing (argument or token JSON)")
        return value

    def _client_secret(self) -> str:
        value = self._client_secret_arg or self._token().get("client_secret") or ""
        if not isinstance(value, str) or not value:
            raise RuntimeError("Google OAuth client_secret missing (argument or token JSON)")
        return value

    def _refresh_token(self) -> str:
        value = self._token().get("refresh_token") or ""
        if not isinstance(value, str) or not value:
            raise RuntimeError("Google OAuth token has no refresh_token")
        return value

    def _now(self) -> datetime:
        if self._clock is not None:
            return self._clock.utcnow()
        return datetime.now(UTC)

    # -- bearer token ---------------------------------------------------

    def _exchange_refresh_token(self) -> dict[str, Any]:
        body = urllib.parse.urlencode(
            {
                "grant_type": "refresh_token",
                "client_id": self._client_id(),
                "client_secret": self._client_secret(),
                "refresh_token": self._refresh_token(),
            }
        ).encode("utf-8")
        request = urllib.request.Request(  # noqa: S310 - fixed Google OAuth HTTPS endpoint
            self._token_url,
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        opener = self._opener or urllib.request.urlopen
        try:
            response = opener(request, timeout=self._timeout)
        except urllib.error.HTTPError as exc:
            try:
                detail = _read_body(exc).decode("utf-8", errors="replace")[:300]
            finally:
                _close(exc)
            raise RuntimeError(
                f"Google OAuth token refresh failed: HTTP {exc.code}: {detail}"
            ) from None
        except (urllib.error.URLError, TimeoutError) as exc:
            raise RuntimeError(f"Google OAuth token refresh failed: {exc}") from None
        try:
            status = _status_code(response)
            if status != 200:
                detail = _read_body(response).decode("utf-8", errors="replace")[:300]
                raise RuntimeError(f"Google OAuth token refresh failed: HTTP {status}: {detail}")
            payload = _read_json(response)
        finally:
            _close(response)
        token = payload.get("access_token")
        if not isinstance(token, str) or not token:
            raise RuntimeError("Google OAuth token response has no access_token")
        return payload

    def access_token(self) -> str:
        """Return a cached bearer token, refreshing when absent or expired."""
        now = self._now()
        if (
            self._access_token is not None
            and self._access_expiry is not None
            and now < self._access_expiry
        ):
            return self._access_token
        payload = self._exchange_refresh_token()
        token = str(payload["access_token"])
        expires_raw = payload.get("expires_in", 3600)
        try:
            expires_in = float(expires_raw)
        except (TypeError, ValueError):
            raise RuntimeError("Google OAuth token response has invalid expires_in") from None
        self._access_token = token
        self._access_expiry = now + timedelta(seconds=expires_in)
        self._register_secret(token)
        return token

    def get_access_token(self) -> str:
        """Alias for :meth:`access_token`."""
        return self.access_token()

    def headers(self) -> dict[str, str]:
        """Authorization header carrying a fresh bearer token."""
        return {"Authorization": f"Bearer {self.access_token()}"}

    def invalidate(self) -> None:
        """Drop the cached bearer token so the next call refreshes."""
        self._access_token = None
        self._access_expiry = None

    # -- rclone compatibility -------------------------------------------

    def rclone_credentials(self) -> dict[str, str]:
        """Credentials dict accepted by ``GoogleDrive(auth=...)``.

        Re-encodes the authorized-user token as canonical base64 JSON and
        applies explicit client-id/secret overrides.
        """
        cid = self._client_id()
        secret = self._client_secret()
        token_dict = dict(self._token())
        token_dict["client_id"] = cid
        token_dict["client_secret"] = secret
        self._refresh_token()
        payload = json.dumps(
            token_dict, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        token_b64 = base64.b64encode(payload).decode("ascii")
        return {
            "GOOGLE_DRIVE_CLIENT_ID": cid,
            "GOOGLE_DRIVE_CLIENT_SECRET": secret,
            "GOOGLE_DRIVE_OAUTH_TOKEN_B64": token_b64,
        }


__all__ = ["TOKEN_URL", "GoogleOAuth"]
