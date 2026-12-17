"""In-process fake GitHub Releases server for unit tests.

Implements just the endpoints ``_GitHubReleaseClient`` needs, backed by
in-memory dicts. ``make test`` never touches the network: tests point
the adapter at ``fake.api_base`` instead of ``https://api.github.com``.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import threading
import urllib.parse
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def gzip_bytes(raw: bytes) -> bytes:
    """Compress payload bytes (mirrors the adapter's on-disk gzip)."""
    return gzip.compress(raw)


def sha256_hex(data: bytes) -> str:
    """Hex SHA-256 of in-memory bytes."""
    return hashlib.sha256(data).hexdigest()


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args: object) -> None:  # quiet
        pass

    def _send_json(self, status: int, payload: object, extra: dict[str, str] | None = None) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_empty(self, status: int, extra: dict[str, str] | None = None) -> None:
        self.send_response(status)
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()

    def _send_bytes(self, payload: bytes, content_type: str) -> None:
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(length) if length else b""

    @property
    def _fake(self) -> FakeGitHub:
        return self.server.fake  # type: ignore[attr-defined]

    def _route(self) -> tuple[str, dict[str, str]]:
        parsed = urllib.parse.urlparse(self.path)
        return parsed.path, dict(urllib.parse.parse_qsl(parsed.query))

    # -- GET ----------------------------------------------------------

    _ALLOWED_API_VERSIONS = frozenset({"2022-11-28", "2026-03-10"})

    def _check_headers(self, path: str) -> bool:
        """Enforce live-GitHub header rules; True when the check fails (sent)."""
        if not self.headers.get("User-Agent"):
            self._send_json(403, {"message": "Request forbidden by administrative rules"})
            return True
        if (path.startswith("/repos/") or path.startswith("/uploads")) and (
            self.headers.get("X-GitHub-Api-Version") not in self._ALLOWED_API_VERSIONS
        ):
            self._send_json(400, {"message": "Invalid X-GitHub-Api-Version"})
            return True
        return False

    def _pop_planned(self, method: str) -> dict | None:
        """Consume a scripted failure for this (method, path-prefix), if any."""
        path, _ = self._route()
        for i, plan in enumerate(self._fake.fail_plan):
            if plan.get("method", method) == method and path.startswith(plan.get("path", "")):
                return self._fake.fail_plan.pop(i)
        return None

    def do_GET(self) -> None:
        path, query = self._route()
        if self._check_headers(path):
            return
        planned = self._pop_planned("GET")
        if planned is not None:
            self._fake.calls.append(("GET", path))
            self._send_json(
                planned.get("status", 500), planned.get("body", {}), planned.get("headers")
            )
            return
        self._fake.calls.append(("GET", path))
        parts = path.strip("/").split("/")
        if (
            len(parts) == 6
            and parts[0] == "repos"
            and parts[3] == "releases"
            and parts[4] == "tags"
        ):
            self._get_release_by_tag(parts[5])
        elif (
            len(parts) == 6
            and parts[0] == "repos"
            and parts[3] == "commits"
            and parts[5] == "pulls"
        ):
            self._list_pull_requests(parts[4], query)
        elif (
            len(parts) == 6
            and parts[0] == "repos"
            and parts[3] == "releases"
            and parts[5] == "assets"
            and parts[4].isdigit()
        ):
            self._list_release_assets(parts[4])
        elif path.startswith("/repos/") and path.rstrip("/").endswith("/releases"):
            self._list_releases(query)
        elif len(parts) == 2 and parts[0] == "dl":
            self._redirect_download(parts[1])
        elif len(parts) == 2 and parts[0] == "raw":
            self._serve_raw(parts[1])
        else:
            self._send_json(404, {"message": "Not Found"})

    def _release_json(self, release: dict) -> dict:
        base = self._fake.api_base
        return {
            "id": release["id"],
            "tag_name": release["tag"],
            "name": release["name"],
            "body": release["body"],
            "upload_url": f"{base}/uploads{release['path']}/assets{{?name,label}}",
            "assets": [
                {
                    "id": asset["id"],
                    "name": asset["name"],
                    "size": len(asset["content"]),
                    "browser_download_url": f"{base}/raw/{asset['id']}",
                    "url": f"{base}/dl/{asset['id']}",
                }
                for asset in release["assets"].values()
            ],
            "created_at": release["created_at"],
            "published_at": release["created_at"],
        }

    def _get_release_by_tag(self, tag: str) -> None:
        release = self._fake.releases.get(tag)
        if release is None:
            self._send_json(404, {"message": "Not Found"})
            return
        payload = self._release_json(release)
        etag = sha256_hex(json.dumps(payload, sort_keys=True).encode("utf-8"))
        if self.headers.get("If-None-Match") == etag:
            self._send_empty(304, {"ETag": etag})
            return
        self._send_json(200, payload, {"ETag": etag})

    def _list_release_assets(self, release_id: str) -> None:
        try:
            rid = int(release_id)
        except ValueError:
            self._send_json(404, {"message": "Not Found"})
            return
        release = next((r for r in self._fake.releases.values() if r["id"] == rid), None)
        if release is None:
            self._send_json(404, {"message": "Not Found"})
            return
        base = self._fake.api_base
        self._send_json(
            200,
            [
                {
                    "id": asset["id"],
                    "name": asset["name"],
                    "size": len(asset["content"]),
                    "browser_download_url": f"{base}/raw/{asset['id']}",
                    "url": f"{base}/dl/{asset['id']}",
                }
                for asset in release["assets"].values()
            ],
        )

    def _list_releases(self, query: dict[str, str]) -> None:
        per_page = int(query.get("per_page", "100"))
        page = int(query.get("page", "1"))
        ordered = sorted(self._fake.releases.values(), key=lambda r: r["id"], reverse=True)
        chunk = ordered[(page - 1) * per_page : page * per_page]
        extra = {}
        if len(ordered) > page * per_page:
            base = self._fake.api_base
            extra["Link"] = (
                f'<{base}{self.path.split("?")[0]}?per_page={per_page}&page={page + 1}>; rel="next"'
            )
        self._send_json(200, [self._release_json(r) for r in chunk], extra)

    def _list_pull_requests(self, commit_sha: str, query: dict[str, str]) -> None:
        """Return associated PRs with the same pagination shape as GitHub."""
        per_page = int(query.get("per_page", "100"))
        page = int(query.get("page", "1"))
        associated = self._fake.pull_requests_by_commit.get(commit_sha, [])
        chunk = associated[(page - 1) * per_page : page * per_page]
        extra: dict[str, str] = {}
        if len(associated) > page * per_page:
            base = self._fake.api_base
            extra["Link"] = (
                f'<{base}{self.path.split("?")[0]}?per_page={per_page}&page={page + 1}>; rel="next"'
            )
        self._send_json(200, chunk, extra)

    def _redirect_download(self, asset_id: str) -> None:
        asset = self._fake.find_asset(int(asset_id))
        if asset is None:
            self._send_json(404, {"message": "Not Found"})
            return
        absolute = asset.get("redirect_abs")
        if isinstance(absolute, str) and absolute:
            self.send_response(302)
            self.send_header("Location", absolute)
            self.end_headers()
            return
        self.send_response(302)
        self.send_header("Location", f"/raw/{asset_id}")
        self.end_headers()

    def _serve_raw(self, asset_id: str) -> None:
        asset = self._fake.find_asset(int(asset_id))
        if asset is None:
            self._send_json(404, {"message": "Not Found"})
            return
        self._fake.auth_seen.append(self.headers.get("Authorization"))
        self._send_bytes(asset["content"], asset["content_type"])

    # -- POST ---------------------------------------------------------

    def do_POST(self) -> None:
        path, query = self._route()
        if self._check_headers(path):
            return
        planned = self._pop_planned("POST")
        if planned is not None:
            self._fake.calls.append(("POST", path))
            self._send_json(
                planned.get("status", 500), planned.get("body", {}), planned.get("headers")
            )
            return
        self._fake.calls.append(("POST", path))
        parts = path.strip("/").split("/")
        if path.startswith("/repos/") and path.rstrip("/").endswith("/releases"):
            self._create_release()
        elif parts[0] == "uploads" and parts[-1] == "assets":
            self._upload_asset(parts, query)
        else:
            self._send_json(404, {"message": "Not Found"})

    def _create_release(self) -> None:
        payload = json.loads(self._read_body().decode("utf-8"))
        tag = payload["tag_name"]
        if tag in self._fake.releases:
            self._send_json(422, {"message": "already_exists"})
            return
        rid = self._fake.next_release_id()
        release = {
            "id": rid,
            "tag": tag,
            "name": payload.get("name", tag),
            "body": payload.get("body", ""),
            "path": f"/repos/o/r/releases/{rid}",
            "assets": {},
            "created_at": _now_iso(),
        }
        self._fake.releases[tag] = release
        self._send_json(201, self._release_json(release))

    def _upload_asset(self, parts: list[str], query: dict[str, str]) -> None:
        rid = int(parts[-2])
        release = next((r for r in self._fake.releases.values() if r["id"] == rid), None)
        if release is None:
            self._send_json(404, {"message": "Not Found"})
            return
        aid = self._fake.next_asset_id()
        content = self._read_body()
        asset = {
            "id": aid,
            "name": query.get("name", "asset"),
            "content": content,
            "content_type": self.headers.get("Content-Type", "application/octet-stream"),
        }
        release["assets"][aid] = asset
        base = self._fake.api_base
        self._send_json(
            201,
            {
                "id": aid,
                "name": asset["name"],
                "size": len(content),
                "browser_download_url": f"{base}/raw/{aid}",
                "url": f"{base}/dl/{aid}",
            },
        )

    # -- DELETE --------------------------------------------------------

    def do_DELETE(self) -> None:
        path, _ = self._route()
        if self._check_headers(path):
            return
        self._fake.calls.append(("DELETE", path))
        parts = path.strip("/").split("/")
        if (
            len(parts) == 5
            and parts[0] == "repos"
            and parts[3] == "releases"
            and parts[4] == "assets"
        ):
            self._send_json(404, {"message": "Not Found"})
        elif (
            len(parts) == 6
            and parts[0] == "repos"
            and parts[3] == "releases"
            and parts[4] == "assets"
        ):
            self._delete_asset(int(parts[5]))
        elif len(parts) == 5 and parts[0] == "repos" and parts[3] == "releases":
            self._delete_release(int(parts[4]))
        elif len(parts) == 7 and parts[3] == "git" and parts[4] == "refs" and parts[5] == "tags":
            self._send_json(204, {})
        else:
            self._send_json(404, {"message": "Not Found"})

    def _delete_asset(self, asset_id: int) -> None:
        for release in self._fake.releases.values():
            if asset_id in release["assets"]:
                del release["assets"][asset_id]
                self._send_json(204, {})
                return
        self._send_json(404, {"message": "Not Found"})

    def _delete_release(self, release_id: int) -> None:
        for tag, release in list(self._fake.releases.items()):
            if release["id"] == release_id:
                del self._fake.releases[tag]
                self._send_json(204, {})
                return
        self._send_json(404, {"message": "Not Found"})


class FakeGitHub:
    """Threaded fake; ``start()``/``stop()`` around each test."""

    def __init__(self) -> None:
        self.releases: dict[str, dict] = {}
        self.pull_requests_by_commit: dict[str, list[dict]] = {}
        self.calls: list[tuple[str, str]] = []
        self.fail_plan: list[dict] = []
        self.auth_seen: list[str | None] = []
        self._rid = 0
        self._aid = 0
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.fake = self  # type: ignore[attr-defined]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def next_release_id(self) -> int:
        """Allocate a release id (server-side)."""
        self._rid += 1
        return self._rid

    def next_asset_id(self) -> int:
        """Allocate an asset id (server-side)."""
        self._aid += 1
        return self._aid

    @property
    def api_base(self) -> str:
        """Base URL to hand the adapter under test."""
        port = self._server.server_address[1]
        return f"http://127.0.0.1:{port}"

    def start(self) -> FakeGitHub:
        """Serve in the background."""
        self._thread.start()
        return self

    def stop(self) -> None:
        """Shut down and wait for the thread."""
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def find_asset(self, asset_id: int) -> dict | None:
        """Locate an asset across releases (None when absent)."""
        for release in self.releases.values():
            if asset_id in release["assets"]:
                return release["assets"][asset_id]
        return None

    def seed_release(
        self,
        db_id: str,
        tag: str,
        raw_db: bytes,
        commit: str,
        released_on: str,
    ) -> dict:
        """Publish a well-formed release straight into server state."""
        gz = gzip_bytes(raw_db)
        meta = {
            "db_id": db_id,
            "released_on": released_on,
            "git_commit": commit,
            "sha256_uncompressed": sha256_hex(raw_db),
            "sha256_compressed": sha256_hex(gz),
        }
        meta_bytes = (json.dumps(meta, indent=2) + "\n").encode("utf-8")
        rid = self.next_release_id()
        release = {
            "id": rid,
            "tag": tag,
            "name": tag,
            "body": "seeded",
            "path": f"/repos/o/r/releases/{rid}",
            "assets": {},
            "created_at": released_on,
        }
        for name, content, ctype in (
            (f"{db_id}.sqlite.gz", gz, "application/gzip"),
            (f"{db_id}.metadata.json", meta_bytes, "application/json"),
        ):
            aid = self.next_asset_id()
            release["assets"][aid] = {
                "id": aid,
                "name": name,
                "content": content,
                "content_type": ctype,
            }
        self.releases[tag] = release
        return release
