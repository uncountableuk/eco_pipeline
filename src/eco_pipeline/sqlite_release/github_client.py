"""GitHub Releases transport over pooled ``http.client`` (stdlib only).

One thin wrapper around the endpoints the adapter needs: fetch a release
by tag, list releases (paginated), create a release, upload/replace
assets, download assets, and delete releases/assets/tags. Redirects on
download are followed with ``Authorization`` stripped on cross-host hops.

Connection pooling reuses TLS sockets per (scheme, host, port); hosts
covered by proxy env bypass pooling and fall back to one-shot ``urllib``
(the pool cannot speak upstream proxies). Rate limits (``429`` / exhausted
``X-RateLimit``) back off up to a bounded ceiling and log loudly; transfers
retry with rewinds; a ``422``-on-retry uploads path cleans up half-created
ghost assets first.
"""

from __future__ import annotations

import contextlib
import http.client
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from importlib import metadata
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .exceptions import GitHubAPIError

_API_VERSION = "2022-11-28"
try:
    _PACKAGE_VERSION = metadata.version("eco-pipeline")
except metadata.PackageNotFoundError:  # pragma: no cover - source checkout without install
    _PACKAGE_VERSION = "0.0.0"
_USER_AGENT = f"eco-pipeline/{_PACKAGE_VERSION}"
_API_TIMEOUT = 30
_TRANSFER_TIMEOUT = 300
_MAX_ATTEMPTS = 3
_MAX_REDIRECTS = 3
_RATE_LIMIT_CEILING = 120
_RETRYABLE = (500, 502, 503, 504)
_COMMIT_SHA_RE = re.compile(r"(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{64})\Z")


def _expand_upload_url(template: str, filename: str) -> str:
    """Expand GitHub's ``upload_url{?name,label}`` template for a file."""
    base = template.split("{", 1)[0]
    return base + "?" + urllib.parse.urlencode({"name": filename})


def _next_link(link_header: str | None) -> str | None:
    """Extract the ``rel="next"`` URL from a paginated ``Link`` header."""
    if not link_header:
        return None
    for part in link_header.split(","):
        segments = part.split(";")
        if len(segments) == 2 and 'rel="next"' in segments[1]:
            return segments[0].strip().strip("<>")
    return None


class _GitHubReleaseClient:
    """Minimal Releases API client; ``api_base`` is injectable for tests."""

    def __init__(
        self,
        github_repo: str,
        github_token: str,
        api_base: str = "https://api.github.com",
        log: Any = None,
    ) -> None:
        scheme = urllib.parse.urlsplit(api_base).scheme
        if scheme not in ("http", "https"):
            raise ValueError(
                f"api_base {api_base!r} must use http(s) (test doubles run plain http)"
            )
        self.github_repo = github_repo
        self.github_token = github_token
        self.api_base = api_base.rstrip("/")
        self._log = log
        self._pool: dict[tuple[str, str, int], http.client.HTTPConnection] = {}

    # -- connection pooling ------------------------------------------------

    @staticmethod
    def _use_pool(url: str) -> bool:
        """Pooled ``http.client`` unless a proxy env routes this host elsewhere."""
        host = urlsplit(url).hostname or ""
        proxy = urllib.request.getproxies_environment().get(
            "https" if urlsplit(url).scheme == "https" else "http"
        ) or urllib.request.getproxies_environment().get("all")
        if not proxy:
            return True
        try:
            bypass = getattr(urllib.request, "proxy_bypass_environment", None)
            return bool(bypass(host)) if bypass is not None else True
        except Exception:
            return True

    def _pooled_connection(self, url: str) -> http.client.HTTPConnection:
        """One cached connection per (scheme, host, port); http vs https dispatched."""
        parts = urlsplit(url)
        host = parts.hostname or ""
        port = parts.port or (443 if parts.scheme == "https" else 80)
        key = (parts.scheme, host, port)
        conn = self._pool.get(key)
        if conn is None:
            if parts.scheme == "https":
                conn = http.client.HTTPSConnection(host, port, timeout=_API_TIMEOUT)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=_API_TIMEOUT)
            self._pool[key] = conn
        return conn

    @staticmethod
    def _drop_connection(pool: dict, key: tuple[str, str, int]) -> None:
        conn = pool.pop(key, None)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()

    def _pooled_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None,
        timeout: int,
        file_body: Any = None,
    ) -> tuple[int, dict[str, str], bytes]:
        """One pooled request: redirects followed, auth stripped cross-host.

        Stale keep-alive sockets (closed server-side during long Epicollect
        loops) reconnect transparently once; pooled connections are always
        drained before reuse.
        """
        redirects = 0
        reconnected = False
        current_url = url
        current_headers = dict(headers)
        while True:
            parts = urlsplit(current_url)
            host = parts.hostname or ""
            port = parts.port or (443 if parts.scheme == "https" else 80)
            key = (parts.scheme, host, port)
            path = parts.path or "/"
            if parts.query:
                path += "?" + parts.query
            conn = self._pooled_connection(current_url)
            conn.timeout = timeout
            try:
                if file_body is not None:
                    with contextlib.suppress(OSError, ValueError):
                        file_body.seek(0)
                    conn.putrequest(method, path, skip_host=True)
                    for name, value in current_headers.items():
                        conn.putheader(name, value)
                    conn.putheader("Host", host)
                    conn.endheaders()
                    while True:
                        chunk = file_body.read(1024 * 1024)
                        if not chunk:
                            break
                        conn.send(chunk)
                else:
                    conn.request(method, path, body=body, headers=current_headers)
                response = conn.getresponse()
                data = response.read()
            except (
                http.client.RemoteDisconnected,
                ConnectionError,
                BrokenPipeError,
                TimeoutError,
            ) as exc:
                self._drop_connection(self._pool, key)
                if reconnected:
                    raise GitHubAPIError(
                        0, current_url, f"pooled connection failed: {exc}"
                    ) from exc
                reconnected = True
                continue
            status = response.status
            resp_headers = {k.lower(): v for k, v in response.getheaders()}
            if status in (301, 302, 303, 307, 308):
                location = response.getheader("Location") or ""
                redirects += 1
                if not location or redirects > _MAX_REDIRECTS:
                    raise GitHubAPIError(status, current_url, "too many redirects")
                target = urllib.parse.urljoin(current_url, location)
                if urlsplit(target).netloc != urlsplit(current_url).netloc:
                    current_headers = {
                        k: v for k, v in current_headers.items() if k.lower() != "authorization"
                    }
                if status == 303:
                    method = "GET"
                    body = None
                    file_body = None
                current_url = target
                continue
            return status, resp_headers, data

    def _send(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None = None,
        file_body: Any = None,
        timeout: int = _API_TIMEOUT,
        allowed_statuses: tuple[int, ...] = (),
    ) -> tuple[int, dict[str, str], bytes]:
        """Send with rate-limit backoff and one 5xx retry; pooled unless proxied.

        Raises ``GitHubAPIError`` for any ``status >= 400`` not listed in
        ``allowed_statuses`` so pooled callers cannot misread an error
        payload as a real release.
        """
        retried_5xx = False
        rate_limit_waits = 0
        while True:
            try:
                if self._use_pool(url):
                    status, resp_headers, data = self._pooled_request(
                        method, url, headers, body, timeout, file_body
                    )
                else:
                    if file_body is not None:
                        chunks = []
                        while True:
                            chunk = file_body.read(1024 * 1024)
                            if not chunk:
                                break
                            chunks.append(chunk)
                        with contextlib.suppress(OSError, ValueError):
                            file_body.seek(0)
                        body = b"".join(chunks)
                    request = urllib.request.Request(url, data=body, headers=headers, method=method)  # noqa: S310 - scheme allowlisted at construction; fixed API paths
                    try:
                        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - scheme allowlisted at construction; fixed API paths
                            status, resp_headers, data = (
                                response.status,
                                {k.lower(): v for k, v in response.headers.items()},
                                response.read(),
                            )
                    except urllib.error.HTTPError as exc:
                        raise GitHubAPIError(
                            exc.code, url, exc.read().decode("utf-8", "replace")[:500]
                        ) from exc
            except GitHubAPIError as exc:
                if exc.status in _RETRYABLE and not retried_5xx:
                    retried_5xx = True
                    if file_body is not None:
                        with contextlib.suppress(OSError, ValueError):
                            file_body.seek(0)
                    time.sleep(1)
                    continue
                raise
            if status in _RETRYABLE and not retried_5xx:
                retried_5xx = True
                if file_body is not None:
                    with contextlib.suppress(OSError, ValueError):
                        file_body.seek(0)
                time.sleep(1)
                continue
            if status == 429 or (
                status == 403 and resp_headers.get("x-ratelimit-remaining") == "0"
            ):
                wait = self._rate_limit_wait(resp_headers)
                if rate_limit_waits < 2 and wait <= _RATE_LIMIT_CEILING:
                    rate_limit_waits += 1
                    self._note_rate_limit(wait, url)
                    if file_body is not None:
                        with contextlib.suppress(OSError, ValueError):
                            file_body.seek(0)
                    time.sleep(wait)
                    continue
                raise GitHubAPIError(status, url, f"rate limited after waits; backoff {wait}s")
            if status >= 400 and status not in allowed_statuses:
                raise GitHubAPIError(status, url, data.decode("utf-8", "replace")[:500])
            return status, resp_headers, data

    def _rate_limit_wait(self, headers: dict[str, str]) -> int:
        """Seconds to wait: Retry-After first, else X-RateLimit-Reset (unclamped)."""
        lowered = {k.lower(): v for k, v in headers.items()}
        retry_after = lowered.get("retry-after")
        if retry_after is not None:
            try:
                return max(0, int(retry_after))
            except ValueError:
                return 60
        reset = lowered.get("x-ratelimit-reset")
        if reset is not None:
            try:
                return max(0, int(reset) - int(time.time()))
            except ValueError:
                return 60
        return 60

    def _note_rate_limit(self, wait: int, url: str) -> None:
        log = self._log
        if log is None:
            return
        log.warn(
            "GITHUB_RATE_LIMITED",
            f"GitHub rate-limited; backing off {wait}s",
            {"url": url, "wait_s": wait},
        )

    def _auth_headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": _API_VERSION,
            "User-Agent": _USER_AGENT,
        }
        if extra:
            headers.update(extra)
        return headers

    def _request(
        self,
        method: str,
        url: str,
        payload: dict[str, object] | None = None,
        content_type: str = "application/json",
    ) -> tuple[int, dict[str, str], bytes]:
        """Send one JSON request with rate-limit + 5xx handling."""
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = self._auth_headers()
        if body is not None:
            headers["Content-Type"] = content_type
            headers["Content-Length"] = str(len(body))
        status, resp_headers, data = self._send(method, url, headers, body)
        if 400 <= status < 600:
            raise GitHubAPIError(status, url, data.decode("utf-8", "replace")[:500])
        return status, resp_headers, data

    def _get_json(
        self, url: str, extra_headers: dict[str, str] | None = None
    ) -> tuple[int, dict[str, str], object]:
        _, headers, body = self._send("GET", url, self._auth_headers(extra_headers))
        return 200, headers, json.loads(body.decode("utf-8"))

    def _repo_url(self, suffix: str) -> str:
        return f"{self.api_base}/repos/{self.github_repo}{suffix}"

    def get_release_with_etag(
        self, tag: str, if_none_match: str | None = None
    ) -> tuple[dict[str, object] | None, str | None]:
        """Fetch a release plus its ETag (None body on 404, ETag for 304 checks).

        Pass ``if_none_match`` for a conditional GET: returns ``(None, etag)``
        on 304 without downloading the body.
        """
        url = self._repo_url(f"/releases/tags/{tag}")
        extra = {"If-None-Match": if_none_match} if if_none_match else None
        status, headers, data = self._send(
            "GET", url, self._auth_headers(extra), allowed_statuses=(304, 404)
        )
        if status == 404:
            return None, None
        if status == 304:
            return None, headers.get("etag")
        payload = json.loads(data.decode("utf-8"))
        if not isinstance(payload, dict):
            raise GitHubAPIError(0, url, "release JSON was not an object")
        return payload, headers.get("etag")

    def get_release_by_tag(self, tag: str) -> dict[str, object] | None:
        """Return the release JSON for ``tag``, or None on 404."""
        data, _ = self.get_release_with_etag(tag)
        return data

    def release_not_modified(self, tag: str, etag: str | None) -> tuple[bool, str | None]:
        """Conditional check: (True, etag) on 304, else (False, current etag)."""
        if not etag:
            return False, None
        url = self._repo_url(f"/releases/tags/{tag}")
        status, headers, _ = self._send(
            "GET",
            url,
            self._auth_headers({"If-None-Match": etag}),
            allowed_statuses=(304, 404),
        )
        if status == 304:
            return True, etag
        if status == 404:
            return False, None
        return False, headers.get("etag")

    def list_releases(self, per_page: int = 100) -> list[dict[str, object]]:
        """Return every release (follows ``Link`` pagination)."""
        releases: list[dict[str, object]] = []
        url: str | None = self._repo_url(f"/releases?per_page={per_page}")
        while url is not None:
            _, headers, raw = self._send("GET", url, self._auth_headers())
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, list):
                raise GitHubAPIError(0, url, "release listing JSON was not a list")
            releases.extend(data)
            url = _next_link(headers.get("link"))
        return releases

    def list_pull_requests_for_commit(
        self, commit_sha: str, *, per_page: int = 100
    ) -> list[dict[str, object]]:
        """Return PRs associated with a commit, following GitHub pagination.

        This is used only when a release's source commit is not a direct
        ancestor of HEAD. The adapter can then verify that an associated
        merged PR's merge commit is in the local history.
        """
        if not _COMMIT_SHA_RE.fullmatch(commit_sha):
            raise ValueError("commit_sha must be a 40- or 64-character hexadecimal SHA")
        if isinstance(per_page, bool) or not isinstance(per_page, int) or not 1 <= per_page <= 100:
            raise ValueError("per_page must be between 1 and 100")
        encoded_sha = urllib.parse.quote(commit_sha, safe="")
        url: str | None = self._repo_url(f"/commits/{encoded_sha}/pulls?per_page={per_page}")
        pull_requests: list[dict[str, object]] = []
        while url is not None:
            _, headers, raw = self._send("GET", url, self._auth_headers())
            payload = json.loads(raw.decode("utf-8"))
            if not isinstance(payload, list) or not all(isinstance(item, dict) for item in payload):
                raise GitHubAPIError(
                    0, url, "commit pull-request response was not a list of objects"
                )
            pull_requests.extend(payload)
            url = _next_link(headers.get("link"))
        return pull_requests

    def create_release(self, tag: str, name: str, body: str) -> dict[str, object]:
        """Create a release; a 422 (tag already taken) returns the existing one."""
        try:
            _, _, raw = self._request(
                "POST",
                self._repo_url("/releases"),
                {"tag_name": tag, "name": name, "body": body},
            )
            data = json.loads(raw.decode("utf-8"))
        except GitHubAPIError as exc:
            if exc.status == 422:
                existing = self.get_release_by_tag(tag)
                if existing is not None:
                    return existing
            raise
        if not isinstance(data, dict):
            raise GitHubAPIError(
                0, self._repo_url("/releases"), "create-release JSON was not an object"
            )
        return data

    def upload_asset(
        self, upload_url_template: str, filename: str, path: Path | str, content_type: str
    ) -> dict[str, object]:
        """Stream a file as a release asset (3 attempts, rewind, ghost cleanup)."""
        url = _expand_upload_url(upload_url_template, filename)
        size = Path(path).stat().st_size
        last_error: GitHubAPIError | None = None
        for attempt in range(3):
            with open(path, "rb") as handle:
                headers = {
                    "Authorization": f"Bearer {self.github_token}",
                    "Accept": "application/vnd.github+json",
                    "X-GitHub-Api-Version": _API_VERSION,
                    "User-Agent": _USER_AGENT,
                    "Content-Type": content_type,
                    "Content-Length": str(size),
                }
                try:
                    status, _, data = self._send(
                        "POST",
                        url,
                        headers,
                        file_body=handle,
                        timeout=_TRANSFER_TIMEOUT,
                        allowed_statuses=(422,),
                    )
                except GitHubAPIError as exc:
                    last_error = exc
                    if attempt < 2:
                        time.sleep(2 * (attempt + 1))
                        continue
                    raise
            if status == 422 and attempt == 0:
                # Half-created ghost asset from an interrupted upload: remove by
                # name and retry once cleanly.
                self._delete_asset_by_name(url, filename)
                continue
            if 400 <= status < 600:
                raise GitHubAPIError(status, url, data.decode("utf-8", "replace")[:500])
            payload = json.loads(data.decode("utf-8"))
            if not isinstance(payload, dict):
                raise GitHubAPIError(0, url, "upload JSON was not an object")
            return payload
        if last_error is not None:
            raise last_error
        raise GitHubAPIError(0, url, "upload exhausted retries")  # pragma: no cover

    def _delete_asset_by_name(self, upload_url: str, filename: str) -> None:
        """Best-effort removal of a same-name ghost asset before a clean retry."""
        try:
            release_id = int([p for p in urlsplit(upload_url).path.split("/") if p][-2])
        except ValueError:
            return
        except IndexError:
            return
        try:
            _, _, data = self._send(
                "GET",
                self._repo_url(f"/releases/{release_id}/assets?per_page=100"),
                self._auth_headers(),
            )
            assets = json.loads(data.decode("utf-8")) if isinstance(data, bytes) else data
        except GitHubAPIError:
            return
        if not isinstance(assets, list):
            return
        for asset in assets:
            if (
                isinstance(asset, dict)
                and asset.get("name") == filename
                and isinstance(asset.get("id"), int)
            ):
                with contextlib.suppress(GitHubAPIError):
                    self.delete_asset(asset["id"])
                return

    def delete_asset(self, asset_id: int) -> None:
        """Delete one release asset (idempotent: 404 is ignored)."""
        try:
            self._send(
                "DELETE", self._repo_url(f"/releases/assets/{asset_id}"), self._auth_headers()
            )
        except GitHubAPIError as exc:
            if exc.status != 404:
                raise

    def delete_release(self, release_id: int) -> None:
        """Delete a release (assets go with it; the tag needs ``delete_tag``)."""
        try:
            self._send("DELETE", self._repo_url(f"/releases/{release_id}"), self._auth_headers())
        except GitHubAPIError as exc:
            if exc.status != 404:
                raise

    def delete_tag(self, tag: str) -> None:
        """Delete a git tag ref (E2E cleanup; idempotent on 404/422)."""
        try:
            self._send("DELETE", self._repo_url(f"/git/refs/tags/{tag}"), self._auth_headers())
        except GitHubAPIError as exc:
            if exc.status not in (404, 422):
                raise

    def download_to(self, url: str, dest_tmp: Path | str, attempts: int = 3) -> None:
        """Stream a download URL to ``dest_tmp`` (follows redirects).

        Sends the token (private repos 404 anonymous asset downloads)
        and requests bytes; the signed redirect target carries its own
        authorization, and cross-host redirects drop ours.
        """
        headers = {
            "Authorization": f"Bearer {self.github_token}",
            "Accept": "application/octet-stream",
            "User-Agent": _USER_AGENT,
        }
        last_error: GitHubAPIError | None = None
        for attempt in range(max(1, attempts)):
            try:
                if self._use_pool(url):
                    status, _ = self._pooled_download(url, headers, dest_tmp)
                else:
                    status, _ = self._plain_download(url, headers, dest_tmp)
                if 400 <= status < 600:
                    raise GitHubAPIError(status, url, f"download failed with {status}")
                return
            except (GitHubAPIError, TimeoutError, ConnectionError, OSError) as exc:
                last_error = (
                    exc if isinstance(exc, GitHubAPIError) else GitHubAPIError(0, url, str(exc))
                )
                if attempt < max(1, attempts) - 1:
                    time.sleep(2 * (attempt + 1))
                    continue
                raise last_error from exc
        if last_error is not None:  # pragma: no cover - loop always runs
            raise last_error

    def _pooled_download(
        self, url: str, headers: dict[str, str], dest_tmp: Path | str
    ) -> tuple[int, dict[str, str]]:
        """Follow redirects manually so cross-host hops drop ``Authorization``."""
        current_url, current_headers, redirects = url, dict(headers), 0
        while True:
            parts = urlsplit(current_url)
            host = parts.hostname or ""
            port = parts.port or (443 if parts.scheme == "https" else 80)
            key = (parts.scheme, host, port)
            path = parts.path or "/"
            if parts.query:
                path += "?" + parts.query
            conn = self._pooled_connection(current_url)
            conn.timeout = _TRANSFER_TIMEOUT
            try:
                conn.request("GET", path, headers=current_headers)
                response = conn.getresponse()
                status = response.status
                if status in (301, 302, 303, 307, 308):
                    location = response.getheader("Location") or ""
                    response.read()
                    redirects += 1
                    if not location or redirects > _MAX_REDIRECTS:
                        raise GitHubAPIError(status, current_url, "too many redirects")
                    target = urllib.parse.urljoin(current_url, location)
                    if urlsplit(target).netloc != urlsplit(current_url).netloc:
                        current_headers = {
                            k: v for k, v in current_headers.items() if k.lower() != "authorization"
                        }
                    current_url = target
                    continue
                if 400 <= status < 600:
                    response.read()
                    return status, {k.lower(): v for k, v in response.getheaders()}
                dest = Path(dest_tmp)
                dest.parent.mkdir(parents=True, exist_ok=True)
                with open(dest, "wb") as fh:
                    while True:
                        chunk = response.read(1024 * 1024)
                        if not chunk:
                            break
                        fh.write(chunk)
                return status, {k.lower(): v for k, v in response.getheaders()}
            except (
                http.client.RemoteDisconnected,
                ConnectionError,
                BrokenPipeError,
                TimeoutError,
            ) as exc:
                self._drop_connection(self._pool, key)
                raise GitHubAPIError(0, current_url, f"pooled download failed: {exc}") from exc

    def _plain_download(
        self, url: str, headers: dict[str, str], dest_tmp: Path | str
    ) -> tuple[int, dict[str, str]]:
        """One-shot urllib download (proxy-routed hosts only)."""
        request = urllib.request.Request(url, headers=headers, method="GET")  # noqa: S310 - scheme allowlisted at construction; fixed API paths
        try:
            with urllib.request.urlopen(request, timeout=_TRANSFER_TIMEOUT) as response:  # noqa: S310 - scheme allowlisted at construction; fixed API paths
                dest = Path(dest_tmp)
                dest.parent.mkdir(parents=True, exist_ok=True)
                with open(dest, "wb") as fh:
                    while True:
                        chunk = response.read(1024 * 1024)
                        if not chunk:
                            break
                        fh.write(chunk)
                return response.status, {k.lower(): v for k, v in response.headers.items()}
        except urllib.error.HTTPError as exc:
            raise GitHubAPIError(
                exc.code, url, exc.read().decode("utf-8", "replace")[:500]
            ) from exc
