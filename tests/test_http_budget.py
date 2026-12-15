"""HTTP budget acceptance (revised media plan): full pipeline on FakeGitHub.

Runs load_all + media backfill (20 photos, forced 2-shard rollover) + 50
serves + an idle re-run against a threaded FakeGitHub with dev_mode=False,
then asserts strict transport budgets. Fails while per-photo publishes,
per-serve syncs, or idle-run receipts exist.
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest

from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.sqlite_release.github_client import _GitHubReleaseClient
from tests.fake_github import FakeGitHub
from tests.fakes import DictSource, FakeSyncRunner, ManualClock

REPO = "o/r"
TOKEN = "test-token"  # noqa: S105 - fake credential for in-process doubles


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
    _git(repo, "config", "user.email", "budget@example.com")
    _git(repo, "config", "user.name", "Budget")
    (repo / "note.txt").write_text("budget\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "budget base")
    return repo


@pytest.fixture
def fake():
    server = FakeGitHub().start()
    try:
        yield server
    finally:
        server.stop()


class _GitHubFactory:
    """Thin wrapper over the real _ConnectFactory pointed at FakeGitHub."""

    def __init__(self, root: Path, fake: FakeGitHub, code_repo: Path) -> None:
        from eco_pipeline.pipeline import _ConnectFactory
        from eco_pipeline.rawstore import default_can_publish, default_content_hash

        self._tables = _ConnectFactory(
            root,
            REPO,
            TOKEN,
            code_repo,
            dev_mode=False,
            api_base=fake.api_base,
            content_hash_fn=default_content_hash,
            can_publish_fn=default_can_publish,
        )
        self._media = _ConnectFactory(
            root,
            REPO,
            TOKEN,
            code_repo,
            dev_mode=False,
            api_base=fake.api_base,
            gzip_level=1,
            snapshot_cadence_days=None,
            content_hash_fn=default_content_hash,
            can_publish_fn=default_can_publish,
        )
        self._fake = fake

    def for_tableset(self) -> Any:
        return self._tables

    def for_archive(self) -> Any:
        return self._media

    def remote_exists(self, db_id: str) -> bool:

        client = _GitHubReleaseClient(REPO, TOKEN, api_base=self._fake.api_base)
        return client.get_release_by_tag(f"{db_id}-latest") is not None


class _Blobs:
    """20 photos, 50 KiB each (~1 MiB total; rolls 2 shards at 600 KiB)."""

    def __init__(self, n: int = 20) -> None:
        self.blobs = {f"p{i:02d}.jpg": bytes([i]) * 50_000 for i in range(n)}
        self.downloads: list[str] = []

    def download(self, name: str, dest: Path, captured_at: str | None = None) -> bool:
        self.downloads.append(name)
        if name not in self.blobs:
            return False
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.blobs[name])
        return True


def _photo_table(tableset, rows):
    table = tableset.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
    )

    def _map(rows):
        return [
            {"id": r["id"], "photo": r["photo"], "__source_pk__": r["__source_pk__"]} for r in rows
        ]

    src = table.register_data_source(
        version="v1",
        source=DictSource(rows),
        pk_rule=lambda r: r["id"],
        map_fn=_map,
        frozen=False,
    )
    table.data_source_load_order(src)
    return table


def _uploads(calls) -> list:
    return [c for c in calls if c[0] == "POST" and "/assets" in c[1]]


def _posts_deletes(calls) -> list:
    return [c for c in calls if c[0] in ("POST", "DELETE")]


def _log_codes(pipe) -> list[str]:
    return [
        json.loads(line)["code"] for line in pipe.log.path.read_text(encoding="utf-8").splitlines()
    ]


def test_full_pipeline_http_budget(tmp_path, code_repo, fake):
    blobs = _Blobs()
    placeholders = tmp_path / "placeholders"
    placeholders.mkdir()
    (placeholders / "image_not_uploaded.jpg").write_bytes(b"default-bytes")
    factory = _GitHubFactory(tmp_path / "releases", fake, code_repo)
    pipe = Pipeline(
        tmp_path / "data",
        run_label="budget",
        dev_mode=False,
        release_adapter_factory=factory.for_tableset(),
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    rows = [{"id": f"S{i:02d}", "photo": f"p{i:02d}.jpg"} for i in range(20)]
    archive = pipe.register_media_archive(
        "media",
        source_adapter=blobs,
        placeholders_dir=placeholders,
        default_placeholder="image_not_uploaded.jpg",
        max_archive_bytes=600_000,
        publish_to_github=True,
        github_repo=REPO,
        github_token=TOKEN,
        code_repo_path=code_repo,
        release_adapter_factory=factory.for_archive(),
    )
    assert archive.archive_id == "media"
    tableset = pipe.register_tableset(
        "ts",
        db_id="ts-db",
        publish_to_github=True,
        github_repo=REPO,
        github_token=TOKEN,
        code_repo_path=code_repo,
        media_archive=archive,
    )
    _photo_table(tableset, rows)

    tableset.load_all()
    report = tableset.media.backfill()
    assert report.batch_id is not None
    assert sorted(report.tables_affected) == []
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            got = conn.execute(
                "SELECT COUNT(*) FROM media_index WHERE status = 'present'"
            ).fetchone()
            assert got == (20,)
        finally:
            conn.close()

    # Run 1: batched publishes only — 2 shard rolling uploads + 2 main + 2 snapshot.
    # (Shard dated snapshots are disabled by design; only the main DB snapshots.)
    assert len(_uploads(fake.calls)) == 10
    dated = sorted(t for t in fake.releases if t != "ts-db-latest" and not t.startswith("media-"))
    assert len(dated) == 1 and dated[0].startswith("ts-db-")
    assert not [
        t
        for t in fake.releases
        if t.startswith("media-")
        and t != "media-0001-latest"
        and t != "media-0002-latest"
        and "-20" in t
    ]
    codes = _log_codes(pipe)
    for code in ("MEDIA_BACKFILL_STARTED", "MEDIA_SHARD_PUBLISHED", "MEDIA_BACKFILL_COMPLETE"):
        assert code in codes, code

    # 50 serves + reads add zero GETs (TTL coalescing + memoized adapters).
    get_before = len([c for c in fake.calls if c[0] == "GET"])
    for i in range(50):
        assert tableset.media.serve(f"p{i % 20:02d}.jpg").data == bytes([i % 20]) * 50_000
    assert len([c for c in fake.calls if c[0] == "GET"]) == get_before

    # Idle re-run: zero POST/DELETE (no-op load, no-op backfill, no snapshot churn).
    mark = len(fake.calls)
    tableset.load_all()
    idle = tableset.media.backfill()
    assert idle.batch_id is None
    assert _posts_deletes(fake.calls[mark:]) == []
