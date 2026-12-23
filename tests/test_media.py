"""Media backfill/serve/retry: shards, re-attach, placeholders, receipts."""

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from eco_pipeline.interfaces import FieldSpec
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.sqlite_release.exceptions import GitHubAPIError
from eco_pipeline.steps import archive_media
from eco_pipeline.workflow import Step, Workflow
from tests.fakes import (
    DictSource,
    FakeReleaseAdapterFactory,
    FakeSyncRunner,
    ManualClock,
)


class _StubMedia:
    """Source adapter double: canned bytes, 404s, transients; counts downloads."""

    def __init__(self, blobs=None, missing=(), raising=(), flaky=()):
        self.blobs = dict(blobs or {})
        self.missing = set(missing)
        self.raising = set(raising)
        self.flaky = dict(flaky)
        self.downloads = []

    def download(self, name, dest, captured_at=None):
        from pathlib import Path

        self.downloads.append(name)
        if name in self.flaky and self.flaky[name] > 0:
            self.flaky[name] -= 1
            raise ConnectionError("transient")
        if name in self.raising:
            raise ConnectionError("transient")
        if name in self.blobs:
            Path(dest).write_bytes(self.blobs[name])
            return True
        return False


def _pipe(tmp_path, adapter, placeholders, **kwargs):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="media",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=clock,
    )
    archive = pipe.register_media_archive(
        "survey-media",
        source_adapter=adapter,
        placeholders_dir=placeholders,
        default_placeholder="image_not_uploaded.jpg",
        max_archive_bytes=kwargs.pop("max_archive_bytes", 1_000_000_000),
    )
    if kwargs:
        raise AssertionError(f"unexpected _pipe kwargs: {sorted(kwargs)}")
    tableset = pipe.register_tableset("ts", db_id="ts-db", media_archive=archive)
    return pipe, tableset, archive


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
        version="v1", source=DictSource(rows), pk_rule=lambda r: r["id"], map_fn=_map, frozen=False
    )
    table.data_source_load_order(src)
    return table


def _placeholders(tmp_path):
    d = tmp_path / "placeholders"
    d.mkdir()
    (d / "image_not_uploaded.jpg").write_bytes(b"default-bytes")
    (d / "known.jpg").write_bytes(b"known-placeholder")
    return d


def _backfill_all(tableset, rows):
    _photo_table(tableset, rows)
    tableset.load_all()
    return tableset.media.backfill()


def test_placeholders_dir_reroutes_in_dev_mode(tmp_path):
    from eco_pipeline.pipeline import Pipeline

    for dev_mode, expect in (
        (True, "gdrive-dev/images/placeholders"),
        (False, "gdrive/images/placeholders"),
    ):
        pipe = Pipeline(
            tmp_path / "data",
            run_label="media-dev",
            dev_mode=dev_mode,
            release_adapter_factory=FakeReleaseAdapterFactory(tmp_path / "releases"),
            sync_runner=FakeSyncRunner(),
            clock=ManualClock(),
        )
        archive = pipe.register_media_archive(
            "survey-media",
            source_adapter=_StubMedia(),
            placeholders_dir="gdrive/images/placeholders",
        )
        assert Path(archive.placeholders_dir) == tmp_path / "data" / expect


def test_remote_exists_reports_factory_support_and_errors(tmp_path):
    from eco_pipeline.media import MediaArchive

    present = MediaArchive(
        "survey-media",
        release_adapter_factory=FakeReleaseAdapterFactory(
            tmp_path / "releases", remote={"survey-media-0001"}
        ),
    )
    assert present.remote_exists(1) is True
    assert present.remote_exists(2) is False

    class _Flaky:
        def remote_exists(self, db_id):
            raise ConnectionError("offline")

    flaky = MediaArchive("survey-media", release_adapter_factory=_Flaky())
    with pytest.raises(ConnectionError):
        flaky.remote_exists(1)

    class _ApiDown:
        def remote_exists(self, db_id):
            raise GitHubAPIError(503, "https://api.github.com/x", "outage")

    with pytest.raises(GitHubAPIError):
        MediaArchive("survey-media", release_adapter_factory=_ApiDown()).remote_exists(1)

    class _Legacy:
        pass

    legacy = MediaArchive("survey-media", release_adapter_factory=_Legacy())
    assert legacy.remote_exists(1) is False


def test_discover_seqs_falls_back_to_remote_probe(tmp_path):
    from types import SimpleNamespace

    from eco_pipeline.media import MediaArchive, MediaService

    factory = FakeReleaseAdapterFactory(
        tmp_path / "releases", remote={"survey-media-0001", "survey-media-0002"}
    )
    archive = MediaArchive("survey-media", release_adapter_factory=factory)
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE media_index (archive_name TEXT)")
        conn.commit()
        seqs = MediaService(SimpleNamespace())._discover_seqs(conn, archive)
    finally:
        conn.close()
    assert seqs == [1, 2]
    assert factory.remote_probes[0] == "survey-media-0001"


def test_backfill_downloads_serves_and_triages(tmp_path):
    adapter = _StubMedia(
        blobs={"a.jpg": b"a-bytes", "p.jpg": b"known-placeholder"},
        missing={"m.jpg"},
        raising={"t.jpg"},
    )
    _, tableset, _ = _pipe(tmp_path, adapter, _placeholders(tmp_path))
    report = _backfill_all(
        tableset,
        [
            {"id": "A", "photo": "a.jpg"},
            {"id": "P", "photo": "p.jpg"},
            {"id": "M", "photo": "m.jpg"},
            {"id": "T", "photo": "t.jpg"},
        ],
    )
    assert report.kind == "media" and report.tables_affected == []
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            got = {r[0]: r[1] for r in conn.execute("SELECT name, status FROM media_index")}
            assert got == {
                "a.jpg": "present",
                "p.jpg": "placeholder",
                "m.jpg": "missing",
                "t.jpg": "pending",
            }
        finally:
            conn.close()
    assert tableset.media.serve("a.jpg").data == b"a-bytes"
    assert tableset.media.serve("a.jpg").is_placeholder is False
    assert tableset.media.serve("p.jpg").data == b"known-placeholder"
    assert tableset.media.serve("p.jpg").is_placeholder is True
    assert tableset.media.serve("m.jpg").data == b"default-bytes"
    assert tableset.media.serve("m.jpg").is_placeholder is True
    with pytest.raises(KeyError, match="unknown media ref"):
        tableset.media.serve("nope.jpg")
    codes = [
        line["code"]
        for line in (
            __import__("json").loads(line)
            for line in tableset._log.path.read_text(encoding="utf-8").splitlines()
        )
    ]
    assert "MEDIA_MISSING" in codes
    assert "MEDIA_FETCH_RETRYABLE" in codes
    assert "MEDIA_PLACEHOLDER_SUBSTITUTED" in codes


def test_retry_picks_up_missing_and_placeholder(tmp_path):
    adapter = _StubMedia(blobs={}, missing={"m.jpg"})
    _, tableset, _ = _pipe(tmp_path, adapter, _placeholders(tmp_path))
    _backfill_all(tableset, [{"id": "M", "photo": "m.jpg"}])
    adapter.blobs["m.jpg"] = b"late-bytes"
    report = tableset.media.retry()
    assert report.batch_id is not None
    assert tableset.media.serve("m.jpg").data == b"late-bytes"


def test_reattach_avoids_redownload(tmp_path):
    adapter = _StubMedia(blobs={"a.jpg": b"a-bytes"})
    _, tableset, _ = _pipe(tmp_path, adapter, _placeholders(tmp_path))
    _backfill_all(tableset, [{"id": "A", "photo": "a.jpg"}])
    assert adapter.downloads == ["a.jpg"]
    with tableset._handle.write_path() as db_path:
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "UPDATE media_index SET status = 'pending', archive_name = NULL,"
                " blob_hash = NULL WHERE name = 'a.jpg'"
            )
            conn.commit()
        finally:
            conn.close()
    tableset.media.backfill()
    assert adapter.downloads == ["a.jpg"]  # re-attached from the shard, not fetched
    assert tableset.media.serve("a.jpg").data == b"a-bytes"


def test_rolling_shards_past_max_bytes(tmp_path):
    adapter = _StubMedia(blobs={"a.jpg": b"a" * 40, "b.jpg": b"b" * 40})
    _, tableset, _ = _pipe(tmp_path, adapter, _placeholders(tmp_path), max_archive_bytes=10)
    _backfill_all(tableset, [{"id": "A", "photo": "a.jpg"}, {"id": "B", "photo": "b.jpg"}])
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(db_path)
        try:
            archives = {r[0] for r in conn.execute("SELECT DISTINCT archive_name FROM media_index")}
            assert len(archives) == 2  # one blob per shard past the tiny budget
            assert tableset.media.serve("a.jpg").data == b"a" * 40
            assert tableset.media.serve("b.jpg").data == b"b" * 40
        finally:
            conn.close()


def test_backfill_needs_adapter_and_known_names(tmp_path):
    _, tableset, _ = _pipe(tmp_path, None, _placeholders(tmp_path))
    _photo_table(tableset, [{"id": "A", "photo": "a.jpg"}])
    tableset.load_all()
    with pytest.raises(RuntimeError, match="no source_adapter"):
        tableset.media.backfill()
    adapter = _StubMedia(blobs={"a.jpg": b"a-bytes"})
    tableset._media_archive.source_adapter = adapter  # type: ignore[union-attr]
    with pytest.raises(ValueError, match="unknown media names"):
        tableset.media.backfill(names=["ghost.jpg"])


def _dev_pipe(tmp_path, **kwargs):
    """Pipeline without an injected factory: production fallback applies."""
    from eco_pipeline.pipeline import Pipeline

    kwargs.setdefault("sync_runner", FakeSyncRunner())
    kwargs.setdefault("clock", ManualClock())
    return Pipeline(tmp_path / "data", run_label="media-fallback", **kwargs)


def test_archive_without_factory_falls_back_to_local(tmp_path):
    pipe = _dev_pipe(tmp_path)
    placeholders = tmp_path / "placeholders"
    placeholders.mkdir()
    (placeholders / "image_not_uploaded.jpg").write_bytes(b"default")
    archive = pipe.register_media_archive(
        "survey-media",
        source_adapter=_StubMedia(blobs={"a.jpg": b"a-bytes"}),
        placeholders_dir=placeholders,
        default_placeholder="image_not_uploaded.jpg",
    )
    tableset = pipe.register_tableset("ts", db_id="ts-db", media_archive=archive)
    from eco_pipeline.interfaces import FieldSpec

    tableset.register_table(
        "photos", schema=[FieldSpec("name", "str", pk=True), FieldSpec("shot", "media_ref")]
    )
    with tableset.write_connection() as conn:
        conn.execute("INSERT INTO media_index (name, status) VALUES ('a.jpg', 'pending')")
    report = tableset.media.backfill()
    assert report.kind == "media"
    served = tableset.media.serve("a.jpg")
    assert served.data == b"a-bytes" and not served.is_placeholder


def test_archive_publish_without_credentials_fails_loudly(tmp_path):
    pipe = _dev_pipe(tmp_path, dev_mode=True)
    with pytest.raises(ValueError, match="github_repo"):
        pipe.register_media_archive("survey-media", publish_to_github=True)


class _CreatingHandle:
    """Handle whose construction materialises the file, like the real connect."""

    def __init__(self, path):
        self._path = Path(path)

    @contextmanager
    def read_path(self):
        yield self._path

    @contextmanager
    def write_path(self):
        self._path.parent.mkdir(parents=True, exist_ok=True)
        yield self._path


class _CreatingFactory:
    """Mimics resolve-or-create handles: `__call__` creates, `exists` only checks."""

    def __init__(self, root):
        self.root = Path(root)
        self.calls = []

    def __call__(self, db_id):
        self.calls.append(db_id)
        path = self.root / f"{db_id}.sqlite"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(path))
            conn.close()
        return _CreatingHandle(path)

    def exists(self, db_id):
        return (self.root / f"{db_id}.sqlite").exists()


def test_rebuild_probing_never_creates_shards(tmp_path):
    """Regression: blank-index probing must terminate without materialising shards.

    The first real staging run created thousands of empty shards and never
    stored a photo: probing went through handle construction, which
    resolve-or-creates, so the probe kept finding what it had just made.
    """
    from eco_pipeline.interfaces import FieldSpec
    from eco_pipeline.pipeline import Pipeline

    factory = _CreatingFactory(tmp_path / "shards")
    pipe = Pipeline(
        tmp_path / "data",
        run_label="media-probe",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    placeholders = tmp_path / "placeholders"
    placeholders.mkdir()
    (placeholders / "image_not_uploaded.jpg").write_bytes(b"default")
    archive = pipe.register_media_archive(
        "survey-media",
        source_adapter=_StubMedia(blobs={"a.jpg": b"a-bytes"}),
        placeholders_dir=placeholders,
        default_placeholder="image_not_uploaded.jpg",
    )
    tableset = pipe.register_tableset("ts", db_id="ts-db", media_archive=archive)
    tableset.register_table(
        "photos", schema=[FieldSpec("name", "str", pk=True), FieldSpec("shot", "media_ref")]
    )
    with tableset.write_connection() as conn:
        conn.execute("INSERT INTO media_index (name, status) VALUES ('a.jpg', 'pending')")
    report = tableset.media.backfill()
    assert report.kind == "media"
    assert tableset.media.serve("a.jpg").data == b"a-bytes"
    written = sorted(p.name for p in (tmp_path / "shards").glob("survey-media-*.sqlite"))
    assert written == ["survey-media-0001.sqlite"], written
    shard_calls = [c for c in factory.calls if c.startswith("survey-media-")]
    assert shard_calls and set(shard_calls) == {"survey-media-0001"}, shard_calls


def _dated_photo_table(tableset, rows):
    table = tableset.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("taken", "date"),
            FieldSpec("photo", "media_ref"),
        ],
        media_date_field="taken",
    )

    def _map(rows):
        return [
            {
                "id": r["id"],
                "taken": r["taken"],
                "photo": r["photo"],
                "__source_pk__": r["__source_pk__"],
            }
            for r in rows
        ]

    src = table.register_data_source(
        version="v1",
        source=DictSource(rows),
        pk_rule=lambda r: r["id"],
        map_fn=_map,
        frozen=True,
    )
    table.data_source_load_order(src)
    return table


def test_backfill_passes_captured_dates_to_adapter(tmp_path):
    seen = {}

    class _Recording:
        def download(self, name, dest, captured_at=None):
            from pathlib import Path

            seen[name] = captured_at
            Path(dest).write_bytes(b"b")
            return True

    _, tableset, _ = _pipe(tmp_path, _Recording(), _placeholders(tmp_path))
    _dated_photo_table(
        tableset,
        [
            {"id": "O", "taken": "2025-06-01", "photo": "old.jpg"},
            {"id": "U", "taken": "", "photo": "unknown.jpg"},
        ],
    )
    tableset.load_all()
    tableset.media.backfill()
    assert seen == {"old.jpg": "2025-06-01", "unknown.jpg": None}


def test_backfill_without_gate_fetches_everything(tmp_path):
    adapter = _StubMedia(blobs={"old.jpg": b"old-bytes"})
    _, tableset, _ = _pipe(tmp_path, adapter, _placeholders(tmp_path))
    _dated_photo_table(
        tableset,
        [{"id": "O", "taken": "2020-01-01", "photo": "old.jpg"}],
    )
    tableset.load_all()
    tableset.media.backfill()
    assert "old.jpg" in adapter.downloads
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            status = conn.execute(
                "SELECT status FROM media_index WHERE name = 'old.jpg'"
            ).fetchone()[0]
        finally:
            conn.close()
    assert status == "present"


def test_gated_adapter_skips_stale_without_network(tmp_path):
    """End to end through backfill: the gate lives in the adapter now."""
    import datetime

    from eco_pipeline.epicollect import EpicollectCredentials, EpicollectProject
    from tests.test_epicollect import _Session

    today = datetime.datetime.now(datetime.UTC).date()
    old = (today - datetime.timedelta(days=100)).isoformat()
    fresh = (today - datetime.timedelta(days=5)).isoformat()
    session = _Session(media={"fresh.jpg": b"fresh-bytes"})
    project = EpicollectProject(
        EpicollectCredentials("cid", "s3cret", "test-slug"),
        session=session,
        max_media_age_days=21,
    )
    _, tableset, _ = _pipe(tmp_path, project, _placeholders(tmp_path))
    _dated_photo_table(
        tableset,
        [
            {"id": "O", "taken": old, "photo": "old.jpg"},
            {"id": "F", "taken": fresh, "photo": "fresh.jpg"},
            {"id": "U", "taken": "", "photo": "unknown.jpg"},
        ],
    )
    tableset.load_all()
    tableset.media.backfill()
    assert len(session.posts) == 1  # single shared token, fetched once for the fresh set
    assert not any("old.jpg" in url for url in session.gets)
    assert any("fresh.jpg" in url for url in session.gets)
    with tableset.open_db() as db_path:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            got = {
                r[0]: r[1] for r in conn.execute("SELECT name, status FROM media_index").fetchall()
            }
        finally:
            conn.close()
    # Stale names never reach the adapter (missing without a call); fresh and
    # undated names flow through normally.
    assert got["old.jpg"] == "missing"
    assert got["fresh.jpg"] == "present"
    assert got["unknown.jpg"] == "missing"


def test_media_blob_hash_export_and_legacy_max_age(tmp_path):
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    clock = ManualClock()
    pipe = Pipeline(
        tmp_path / "data",
        run_label="media-blob-hash",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=clock,
    )
    db = pipe.register_database("records", db_id="primary")
    adapter_calls: list[tuple[str, Any]] = []

    class _LegacyAdapter:
        def download(self, name, dest, captured_at=None):
            adapter_calls.append((name, captured_at))
            dest.write_bytes(b"data")
            return True

    archive = pipe.register_media_archive(
        "media",
        source_adapter=_LegacyAdapter(),
        max_archive_bytes=10_000,
    )
    assert "Media archive" in archive.describe_markdown()
    ts = db.register_tableset("field", media_archive=archive)
    table = ts.register_table(
        "items",
        schema=[
            FieldSpec("id", "str", nullable=False, pk=True),
            FieldSpec("photo", "media_ref"),
        ],
    )
    table.register_data_source(
        version="v1",
        source=DictSource([{"id": "A", "photo": "p.jpg"}]),
        pk_rule=lambda row: row["id"],
        map_fn=lambda rows: [
            {"id": row["id"], "photo": row["photo"], "__source_pk__": row["__source_pk__"]}
            for row in rows
        ],
        frozen=True,
    )
    ts.load_all()
    export_dir = tmp_path / "exported"
    report = ts.media.backfill(max_age_days=5, export_new_dir=export_dir)
    assert report.inserted == 1
    assert adapter_calls == [("p.jpg", None)]
    assert (export_dir / "p.jpg").read_bytes() == b"data"
    assert ts.media.blob_hash("p.jpg") is not None
    assert ts.media.blob_hash(1) == ts.media.blob_hash("p.jpg")
    assert ts.media.blob_hash("missing.jpg") is None
    assert ts.media.blob_hash(999) is None
    assert ts.media.blob_hash(True) is None
    # retry accepts runtime max_age_days path
    ts.media.backfill(names=["p.jpg"], only_statuses=("missing", "placeholder"))
    ts.media.retry()


def test_workflow_defers_media_shard_publish_and_discards_on_failure(tmp_path):
    events: list[tuple[str, Any]] = []

    class _ShardHandle:
        def __init__(self, path: Path, db_id: str) -> None:
            self.path = path
            self.db_id = db_id

        @contextmanager
        def read_path(self, sync: bool = True):
            yield self.path

        @contextmanager
        def write_path(self, *, defer_publish: bool = False):
            events.append(("open", self.db_id, defer_publish))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            yield self.path
            if not defer_publish:
                events.append(("publish-close", self.db_id))

        def publish(self):
            events.append(("publish", self.db_id))

    class _ShardFactory:
        def __init__(self, root: Path) -> None:
            self.root = root
            self.handles: dict[str, _ShardHandle] = {}

        def __call__(self, db_id: str):
            if db_id not in self.handles:
                self.handles[db_id] = _ShardHandle(self.root / f"{db_id}.sqlite", db_id)
            return self.handles[db_id]

        def exists(self, db_id: str) -> bool:
            return (self.root / f"{db_id}.sqlite").exists()

        def remote_exists(self, db_id: str) -> bool:
            return False

    class _MediaAdapter:
        def __init__(self) -> None:
            self.names: list[str] = []

        def download(self, name: str, dest: Path, captured_at: str | None = None) -> bool:
            self.names.append(name)
            dest.write_bytes(b"blob-" + name.encode())
            return True

    def build(run_name: str):
        root = tmp_path / run_name
        factory = FakeReleaseAdapterFactory(root / "releases")
        pipe = Pipeline(
            root / "data",
            run_label=run_name,
            release_adapter_factory=factory,
            sync_runner=FakeSyncRunner(),
            clock=ManualClock(),
        )
        archive = pipe.register_media_archive(
            "media",
            source_adapter=_MediaAdapter(),
            max_archive_bytes=10_000,
            release_adapter_factory=_ShardFactory(root / "shards"),
        )
        db = pipe.register_database("records", db_id=f"{run_name}-db")
        ts = db.register_tableset("field", media_archive=archive)
        table = ts.register_table(
            "items",
            schema=[
                FieldSpec("id", "str", nullable=False, pk=True),
                FieldSpec("photo", "media_ref"),
            ],
        )
        table.register_data_source(
            version="v1",
            source=DictSource([{"id": "A", "photo": "p.jpg"}]),
            pk_rule=lambda row: row["id"],
            map_fn=lambda rows: [
                {
                    "id": row["id"],
                    "photo": row["photo"],
                    "__source_pk__": row["__source_pk__"],
                }
                for row in rows
            ],
            frozen=True,
        )
        ts.load_all()
        return pipe, db, archive

    # Success: shard context defer true, published once at guarded publish.
    pipe, db, archive = build("ok")
    events.clear()
    pipe.register_workflow(
        Workflow("media_ok", [archive_media("archive", database=db, media_archive=archive)])
    )
    pipe.run_workflow("media_ok")
    assert ("open", "media-0001", True) in events
    assert ("publish", "media-0001") in events
    assert not any(event[0] == "publish-close" for event in events)

    # Failure after the media step: shard never published.
    pipe2, db2, archive2 = build("fail")
    events.clear()

    def fail() -> None:
        raise RuntimeError("after-media")

    pipe2.register_workflow(
        Workflow(
            "media_fail",
            [
                archive_media("archive", database=db2, media_archive=archive2),
                Step("fail", {}, {}, fail),
            ],
        )
    )
    with pytest.raises(RuntimeError, match="after-media"):
        pipe2.run_workflow("media_fail")
    assert ("open", "media-0001", True) in events
    assert not any(event[0] == "publish" for event in events)
