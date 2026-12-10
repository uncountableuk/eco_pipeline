"""GitHub Releases transport over stdlib ``urllib`` (no ``gh`` CLI).

One thin wrapper around the endpoints the adapter needs: fetch a release
by tag, list releases (paginated), create a release, upload/replace
assets, download assets, and delete releases/assets/tags. Redirects on
download are followed by ``urllib`` itself.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
from pathlib import Path
from urllib.request import Request, urlopen

from .exceptions import GitHubAPIError

_API_VERSION = "2022-11-28"
_TIMEOUT = 30
_RETRYABLE = (500, 502, 503, 504)


def _expand_upload_url(template: str, filename: str) -> str:
    """Expand GitHub's ``upload_url{?name,label}`` template for a file."""
    base = template.split("{", 1)[0]
    return base + "?" + urllib.parse.urlencode({"name": filename})


def _next_link(link_header: str | None) -> str | None:
    """Extract the ``rel=\"next\"`` URL from a paginated ``Link`` header."""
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
    ) -> None:
        self.github_repo = github_repo
        self.github_token = github_token
        self.api_base = api_base.rstrip("/")

    def _request(
        self,
        method: str,
        url: str,
        payload: dict[str, object] | None = None,
        content_type: str = "application/json",
    ) -> tuple[int, dict[str, str], bytes]:
        """Send one JSON request; retry once on 5xx. Returns status/headers/body."""
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {
            "Authorization": f"Bearer {self.github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": _API_VERSION,
        }
        if body is not None:
            headers["Content-Type"] = content_type
            headers["Content-Length"] = str(len(body))
        last_error: urllib.error.HTTPError | None = None
        for attempt in (0, 1):
            request = Request(url, data=body, headers=headers, method=method)
            try:
                with urlopen(request, timeout=_TIMEOUT) as response:
                    return response.status, dict(response.headers), response.read()
            except urllib.error.HTTPError as exc:
                last_error = exc
                if exc.code not in _RETRYABLE or attempt == 1:
                    detail = exc.read().decode("utf-8", "replace")[:500]
                    raise GitHubAPIError(exc.code, url, detail) from exc
                time.sleep(1)
        raise GitHubAPIError(last_error.code, url, "retry exhausted")  # pragma: no cover

    def _get_json(self, url: str) -> tuple[int, dict[str, str], object]:
        status, headers, body = self._request("GET", url)
        return status, headers, json.loads(body.decode("utf-8"))

    def _repo_url(self, suffix: str) -> str:
        return f"{self.api_base}/repos/{self.github_repo}{suffix}"

    def get_release_by_tag(self, tag: str) -> dict[str, object] | None:
        """Return the release JSON for ``tag``, or None on 404."""
        try:
            _, _, data = self._get_json(self._repo_url(f"/releases/tags/{tag}"))
        except GitHubAPIError as exc:
            if exc.status == 404:
                return None
            raise
        assert isinstance(data, dict)
        return data

    def list_releases(self, per_page: int = 100) -> list[dict[str, object]]:
        """Return every release (follows ``Link`` pagination)."""
        releases: list[dict[str, object]] = []
        url: str | None = self._repo_url(f"/releases?per_page={per_page}")
        while url is not None:
            _, headers, data = self._get_json(url)
            assert isinstance(data, list)
            releases.extend(data)
            url = _next_link(headers.get("Link"))
        return releases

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
        assert isinstance(data, dict)
        return data

    def upload_asset(
        self, upload_url_template: str, filename: str, path: Path | str, content_type: str
    ) -> dict[str, object]:
        """Stream a file as a release asset; returns the asset JSON."""
        url = _expand_upload_url(upload_url_template, filename)
        size = Path(path).stat().st_size
        headers = {
            "Authorization": f"Bearer {self.github_token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": _API_VERSION,
            "Content-Type": content_type,
            "Content-Length": str(size),
        }
        with open(path, "rb") as handle:
            request = Request(url, data=handle, headers=headers, method="POST")
            try:
                with urlopen(request, timeout=_TIMEOUT) as response:
                    return json.loads(response.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode("utf-8", "replace")[:500]
                raise GitHubAPIError(exc.code, url, detail) from exc

    def delete_asset(self, asset_id: int) -> None:
        """Delete one release asset (idempotent: 404 is ignored)."""
        try:
            self._request("DELETE", self._repo_url(f"/releases/assets/{asset_id}"))
        except GitHubAPIError as exc:
            if exc.status != 404:
                raise

    def delete_release(self, release_id: int) -> None:
        """Delete a release (assets go with it; the tag needs ``delete_tag``)."""
        try:
            self._request("DELETE", self._repo_url(f"/releases/{release_id}"))
        except GitHubAPIError as exc:
            if exc.status != 404:
                raise

    def delete_tag(self, tag: str) -> None:
        """Delete a git tag ref (E2E cleanup; idempotent on 404/422)."""
        try:
            self._request("DELETE", self._repo_url(f"/git/refs/tags/{tag}"))
        except GitHubAPIError as exc:
            if exc.status not in (404, 422):
                raise

    def download_to(self, url: str, dest_tmp: Path | str) -> None:
        """Stream a download URL to ``dest_tmp`` (follows redirects).

        Sends the token (private repos 404 anonymous asset downloads)
        and requests bytes; the signed redirect target carries its own
        authorization, so urllib stripping the header cross-host is fine.
        """
        request = urllib.request.Request(
            url,
            headers={
                "Authorization": f"Bearer {self.github_token}",
                "Accept": "application/octet-stream",
            },
            method="GET",
        )
        try:
            with urlopen(request, timeout=_TIMEOUT) as response, open(dest_tmp, "wb") as fh:
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    fh.write(chunk)
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:500]
            raise GitHubAPIError(exc.code, url, detail) from exc
