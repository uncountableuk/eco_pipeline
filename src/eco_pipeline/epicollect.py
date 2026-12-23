"""Epicollect transport (framework-owned HTTP skin).

One shared object per run implements both engine seams: ``pull_adapter(spec)``
mints per-package ``LiveSourceAdapter``s (``get_zip``) and the project itself
implements ``MediaSourceAdapter`` (``download``) off a single session + token
cache. Consumers provide credentials plus a declarative ``EpicollectPullSpec``
(explicit export entries + date range) — no consumer domain knowledge lives
here: no package windows, no filenames, no form/branch discovery defaults.
Callers that discover refs dynamically (e.g. nested form/branch repeats) do
so with ``fetch_forms()`` in their own mapping code.

Session is duck-typed and injected (``get``/``post``): production passes a
``requests.Session``, tests pass stubs. The engine never imports ``requests``
— not even lazily — so the stdlib-only import surface (pinned by
``test_stdlib_guard``) holds; a missing session fails loudly with a message
telling the caller what to pass. Construction is offline-safe (missing
secret fails at first fetch, never at build).

Every HTTP call logs through the run's ``RunLog`` when one is bound
(``log=`` or ``bind_log``): token refreshes, per-entry exports, packed zips,
per-photo downloads, and 429 backoff waits. Unbound projects stay silent
(tests, inspection). Logged values never include secrets — the bearer
token travels in headers, never in a message or data dict.
"""

from __future__ import annotations

import time
import urllib.parse
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

from eco_pipeline.interfaces import Clock
from eco_pipeline.runlog import RunLog

TOKEN_URL = "https://five.epicollect.net/api/oauth/token"  # noqa: S105 - endpoint URL, not a credential
PROJECT_URL_TEMPLATE = "https://five.epicollect.net/api/export/project/{slug}"
ENTRIES_URL_TEMPLATE = (
    "https://five.epicollect.net/api/export/entries/{slug}?format=csv{date_filter}"
)
MEDIA_URL_TEMPLATE = (
    "https://five.epicollect.net/api/export/media/{slug}"
    "?type=photo&format=entry_original&name={name}"
)
_MAX_PAGES_PER_FETCH = 500
_MAX_ATTEMPTS = 5


@dataclass(frozen=True)
class EpicollectCredentials:
    """Who to authenticate as; secret validated lazily at first fetch."""

    client_id: str
    client_secret: str
    project_slug: str


@dataclass(frozen=True)
class EpicollectExport:
    """One CSV export inside a pull: ref addressing + member filename."""

    ref_type: Literal["form", "branch"]
    ref: str
    filename: str


@dataclass(frozen=True)
class EpicollectPullSpec:
    """Declarative pull: explicit entries over a closed date range."""

    entries: tuple[EpicollectExport, ...]
    from_date: str
    end_date: str


def _fetch_all_pages(
    base_url: str,
    headers: dict[str, str],
    session: Any,
    *,
    log: RunLog | None = None,
    label: str = "",
) -> tuple[str, int]:
    """Fetch every page of a CSV export with 429 backoff (5 attempts/page)."""
    all_rows: list[str] = []
    header_line: str | None = None
    page = 1
    pages = 0
    while True:
        url = f"{base_url}&per_page=500&page={page}"
        response: Any = None
        for attempt in range(_MAX_ATTEMPTS):
            response = session.get(url, headers=headers, timeout=30)
            if response.status_code == 200:
                break
            if response.status_code == 429:
                wait = (attempt + 1) * 6
                if log is not None:
                    log.warn(
                        "EPICOLLECT_RATE_LIMITED",
                        f"epicollect rate-limited, backing off {wait}s",
                        {"entry": label, "page": page, "wait_s": wait},
                    )
                time.sleep(wait)
            else:
                raise RuntimeError(f"API request failed on {url}: {response.status_code}")
        if response is None or response.status_code != 200:
            raise RuntimeError(f"API request exceeded max retries on {url}.")
        pages += 1
        lines = response.text.strip().splitlines()
        if not lines:
            break
        if header_line is None:
            header_line = lines[0]
            data_lines = lines[1:]
        else:
            data_lines = lines[1:] if lines[0] == header_line else lines
        if not data_lines:
            break
        all_rows.extend(data_lines)
        if len(data_lines) < _MAX_PAGES_PER_FETCH:
            break
        page += 1
    text = (header_line if header_line else "") + ("\n" + "\n".join(all_rows) if all_rows else "\n")
    return text, pages


class EpicollectProject:
    """Shared Epicollect home: one session, one cached token, both seams.

    Construct once per run from credentials; mint per-package pull adapters
    for records and pass the project itself (or a seeder wrapping it) as the
    media archive's ``source_adapter``. ``max_media_age_days`` skips
    backfill fetches older than the grace period (old placeholders are never
    replaced, so re-fetching them only burns quota); the capture date comes
    from the caller's media index, never from filenames.
    """

    def __init__(
        self,
        credentials: EpicollectCredentials,
        session: Any = None,
        log: RunLog | None = None,
        max_media_age_days: int | None = None,
        clock: Clock | None = None,
    ) -> None:
        self.credentials = credentials
        self._session = session
        self._token: str | None = None
        self._log = log
        self._max_media_age_days = max_media_age_days
        self._clock = clock

    @property
    def asset_id(self) -> str:
        return f"api:epicollect/{self.credentials.project_slug}"

    @property
    def kind(self) -> str:
        return "api"

    @property
    def label(self) -> str:
        return f"Epicollect project: {self.credentials.project_slug}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        return "\n".join(
            [
                f"### {self.label}",
                "",
                f"- **Asset ID:** `{self.asset_id}`",
                f"- **Kind:** `{self.kind}`",
                f"- **Project slug:** `{self.credentials.project_slug}`",
            ]
        )

    def bind_log(self, log: RunLog) -> EpicollectProject:
        """Attach the run log after construction (client wires pipe.log here)."""
        self._log = log
        return self

    def bind_clock(self, clock: Clock | None) -> EpicollectProject:
        """Attach the run clock for age-gate decisions."""
        self._clock = clock
        return self

    def get_live_epicollect(
        self,
        dest_path: Path,
        *,
        spec: EpicollectPullSpec | None = None,
        refresh: bool = False,
    ) -> Path:
        """Fetch a configured pull spec into ``dest_path`` (LiveSourceAdapter path)."""
        del refresh
        resolved = spec or getattr(self, "pull_spec", None)
        if resolved is None:
            raise RuntimeError(
                "EpicollectProject.get_live_epicollect needs a pull spec:"
                " pass api=project.pull_adapter(spec) or set project.pull_spec"
            )
        return self.pull_adapter(resolved).get_zip(dest_path)

    def _emit(self, level: str, code: str, message: str, data: dict[str, Any]) -> None:
        if self._log is None:
            return
        if level == "warn":
            self._log.warn(code, message, data)
        else:
            self._log.info(code, message, data)

    def _require_secret(self) -> str:
        if not self.credentials.client_secret:
            raise RuntimeError(
                "Epicollect needs a client secret before fetching"
                " (provide credentials with a non-empty client_secret)"
            )
        return self.credentials.client_secret

    def _live_session(self) -> Any:
        if self._session is None:
            raise RuntimeError(
                "EpicollectProject needs a session (e.g. requests.Session) — "
                "the engine stays dependency-free and never builds one itself"
            )
        return self._session

    def _token_once(self, session: Any) -> str:
        if self._token is None:
            response = session.post(
                TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.credentials.client_id,
                    "client_secret": self._require_secret(),
                },
                timeout=30,
            )
            if response.status_code == 200:
                token = response.json().get("access_token")
                if isinstance(token, str):
                    self._token = token
                    self._emit(
                        "info",
                        "EPICOLLECT_TOKEN_REFRESHED",
                        "epicollect bearer token refreshed",
                        {"client_id": self.credentials.client_id},
                    )
                    return self._token
                raise RuntimeError("Failed to get token: no access_token in response")
            raise RuntimeError(f"Failed to get token: {response.status_code} - {response.text}")
        return self._token

    def fetch_forms(self) -> list[dict[str, Any]]:
        """Return the project's form definitions for caller-side ref mapping."""
        session = self._live_session()
        url = PROJECT_URL_TEMPLATE.format(slug=self.credentials.project_slug)
        response = session.get(
            url,
            headers={"Authorization": f"Bearer {self._token_once(session)}"},
            timeout=30,
        )
        if response.status_code != 200:
            raise RuntimeError(f"Failed to fetch project structure: {response.status_code}")
        data = response.json().get("data", {}).get("project", {}).get("forms", [])
        if not data:
            raise RuntimeError("No forms found in Epicollect project definition.")
        forms = [dict(form) for form in data]
        self._emit(
            "info",
            "EPICOLLECT_PROJECT_FETCHED",
            f"epicollect project structure fetched ({len(forms)} forms)",
            {"project_slug": self.credentials.project_slug, "forms": len(forms)},
        )
        return forms

    def export_csv(self, entry: EpicollectExport, from_date: str, end_date: str) -> str:
        """Export one entry's CSV over the closed date range."""
        session = self._live_session()
        headers = {"Authorization": f"Bearer {self._token_once(session)}"}
        date_filter = (
            f"&filter_by=created_at&filter_from={from_date}T00:00:00.000Z"
            f"&filter_to={end_date}T23:59:59.000Z"
        )
        base = ENTRIES_URL_TEMPLATE.format(
            slug=self.credentials.project_slug, date_filter=date_filter
        )
        param = "form_ref" if entry.ref_type == "form" else "branch_ref"
        csv_text, pages = _fetch_all_pages(
            f"{base}&{param}={entry.ref}", headers, session, log=self._log, label=entry.filename
        )
        stripped = csv_text.strip()
        rows = len(stripped.splitlines()) - 1 if stripped else 0
        self._emit(
            "info",
            "EPICOLLECT_EXPORT_FETCHED",
            f"epicollect export fetched ({entry.filename}: {rows} rows, {pages} pages)",
            {"ref": entry.ref, "filename": entry.filename, "rows": rows, "pages": pages},
        )
        return csv_text

    def pull_adapter(self, spec: EpicollectPullSpec) -> EpicollectPullAdapter:
        """Mint a ``LiveSourceAdapter`` bound to one pull spec (shares token)."""
        return EpicollectPullAdapter(self, spec)

    def download(
        self,
        name: str,
        dest: Path,
        captured_at: str | None = None,
        *,
        max_age_days: int | None = None,
    ) -> bool:
        """Fetch one photo; True=bytes written, False=404/missing, else raise.

        With ``max_media_age_days`` (construction default overridden by the
        runtime ``max_age_days`` keyword) captures older than the grace are
        skipped without touching the network (old placeholders are never
        replaced: re-fetching them only burns quota). A missing or
        unparseable date always fetches — never skip what cannot be dated.
        """
        effective_limit = max_age_days if max_age_days is not None else self._max_media_age_days
        if effective_limit is not None and captured_at is not None:
            try:
                captured = date.fromisoformat(captured_at)
                if self._clock is not None:
                    today = self._clock.utcnow().date()
                else:
                    today = datetime.now(UTC).date()
                age_days = (today - captured).days
            except ValueError:
                captured, age_days = None, None
            if age_days is not None and age_days > effective_limit:
                self._emit(
                    "info",
                    "EPICOLLECT_MEDIA_SKIPPED_STALE",
                    f"epicollect photo skipped as stale ({name}: "
                    f"{age_days}d old, limit {effective_limit}d)",
                    {
                        "name": name,
                        "captured_at": captured.isoformat() if captured else captured_at,
                        "age_days": age_days,
                        "limit_days": effective_limit,
                    },
                )
                return False
        session = self._live_session()
        quoted = urllib.parse.quote(name, safe="")
        url = MEDIA_URL_TEMPLATE.format(slug=self.credentials.project_slug, name=quoted)
        response = session.get(
            url,
            headers={"Authorization": f"Bearer {self._token_once(session)}"},
            timeout=(10, 60),
        )
        if response.status_code == 401 and self._token is not None:
            self._token = None
            response = session.get(
                url,
                headers={"Authorization": f"Bearer {self._token_once(session)}"},
                timeout=(10, 60),
            )
        if response.status_code == 200:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(response.content)
            self._emit(
                "info",
                "EPICOLLECT_MEDIA_FETCHED",
                f"epicollect photo fetched ({name}: {len(response.content)} bytes)",
                {"name": name, "bytes": len(response.content)},
            )
            return True
        if response.status_code == 404:
            self._emit(
                "info",
                "EPICOLLECT_MEDIA_MISSING",
                f"epicollect photo missing ({name}: 404)",
                {"name": name},
            )
            return False
        raise RuntimeError(f"media fetch failed for {name!r}: {response.status_code}")


class EpicollectPullAdapter:
    """Per-package dated-pull adapter: exports each spec entry into one zip."""

    def __init__(self, project: EpicollectProject, spec: EpicollectPullSpec) -> None:
        self._project = project
        self._spec = spec

    @property
    def spec(self) -> EpicollectPullSpec:
        """The declarative pull this adapter replays."""
        return self._spec

    @property
    def asset_id(self) -> str:
        refs = ",".join(f"{entry.ref_type}:{entry.ref}" for entry in self._spec.entries)
        return f"api:epicollect-pull/{self._spec.from_date}/{self._spec.end_date}/{refs}"

    @property
    def kind(self) -> str:
        return "api"

    @property
    def label(self) -> str:
        return f"Epicollect pull: {self._spec.from_date}..{self._spec.end_date}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        return "\n".join(
            [
                f"### {self.label}",
                "",
                f"- **Asset ID:** `{self.asset_id}`",
                f"- **Kind:** `{self.kind}`",
                f"- **Range:** `{self._spec.from_date}` .. `{self._spec.end_date}`",
                f"- **Entries:** {', '.join(e.filename for e in self._spec.entries)}",
            ]
        )

    def bind_log(self, log: RunLog) -> EpicollectPullAdapter:
        """Attach the run log to the shared project."""
        self._project.bind_log(log)
        return self

    def bind_clock(self, clock: Clock | None) -> EpicollectPullAdapter:
        """Attach the run clock to the shared project."""
        self._project.bind_clock(clock)
        return self

    def get_zip(self, dest_path: Path) -> Path:
        """Export every spec entry over the spec range and pack the zip."""
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(dest_path, "w", zipfile.ZIP_DEFLATED) as bundle:
            for entry in self._spec.entries:
                csv_text = self._project.export_csv(
                    entry, self._spec.from_date, self._spec.end_date
                )
                bundle.writestr(entry.filename, csv_text.encode("utf-8"))
        project = self._project
        project._emit(
            "info",
            "EPICOLLECT_PULL_PACKED",
            f"epicollect pull packed ({dest_path.name}: "
            f"{len(self._spec.entries)} entries, {dest_path.stat().st_size} bytes)",
            {
                "zip": dest_path.name,
                "entries": len(self._spec.entries),
                "bytes": dest_path.stat().st_size,
            },
        )
        return dest_path


__all__ = [
    "ENTRIES_URL_TEMPLATE",
    "MEDIA_URL_TEMPLATE",
    "PROJECT_URL_TEMPLATE",
    "TOKEN_URL",
    "EpicollectCredentials",
    "EpicollectExport",
    "EpicollectProject",
    "EpicollectPullAdapter",
    "EpicollectPullSpec",
]
