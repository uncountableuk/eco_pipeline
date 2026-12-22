"""Tests for adapter wiring: validation, derived paths, no-I/O construction."""

from pathlib import Path

import pytest

from eco_pipeline.sqlite_release.adapter import SQLiteReleaseAdapter


def _make(tmp_path, **overrides):
    kwargs = {
        "db_path": tmp_path / "data" / "master.sqlite",
        "github_repo": "uncountableuk/eco_pipeline",
        "db_id": "master",
        "github_token": "dummy",
        "code_repo_path": tmp_path,
    }
    kwargs.update(overrides)
    return SQLiteReleaseAdapter(**kwargs)


def test_init_performs_no_io(tmp_path):
    _make(tmp_path)
    assert not (tmp_path / "data").exists()


def test_invalid_db_id_rejected(tmp_path):
    with pytest.raises(ValueError, match="invalid db_id"):
        _make(tmp_path, db_id="Master.DB")


@pytest.mark.parametrize("bad", ["UPPER", "has space", "under_score", "dot.name"])
def test_db_id_slug_shapes_rejected(tmp_path, bad):
    with pytest.raises(ValueError, match="invalid db_id"):
        _make(tmp_path, db_id=bad)


def test_negative_cadence_rejected(tmp_path):
    with pytest.raises(ValueError, match="min_days_between_releases"):
        _make(tmp_path, min_days_between_releases=-1)


def test_derived_paths(tmp_path):
    adapter = _make(tmp_path)
    assert adapter.rolling_tag == "master-latest"
    assert adapter.sidecar_path == tmp_path / "data" / ".master.state.json"
    assert adapter.sandbox_path == (tmp_path / "data" / ".dev_sandbox" / "master.dev.sqlite")
    assert adapter.active_db_path == tmp_path / "data" / "master.sqlite"


def test_dev_mode_routes_to_sandbox(tmp_path):
    adapter = _make(tmp_path, dev_mode=True)
    assert adapter.active_db_path == adapter.sandbox_path


def test_snapshot_tag_format(tmp_path):
    adapter = _make(tmp_path)
    assert adapter.snapshot_tag("2026-12-10") == "master-2026-12-10"
    with pytest.raises(ValueError, match="invalid snapshot date"):
        adapter.snapshot_tag("2026/12/10")


def test_default_cadence_is_seven_days(tmp_path):
    assert _make(tmp_path).min_days_between_releases == 7


def test_types_round_trip():
    from eco_pipeline.sqlite_release.types import ReleaseMetadata

    meta = ReleaseMetadata(
        db_id="m",
        released_on="2026-12-10T00:00:00+00:00",
        git_commit="c",
        sha256_uncompressed="u",
        sha256_compressed="z",
    )
    assert ReleaseMetadata.from_dict(meta.to_dict()) == meta


def test_fetch_db_to_stages_beside_dest_same_filesystem(tmp_path, monkeypatch):
    """Regression: download staging must live next to `dest`.

    Staging in system temp breaks the final atomic `os.replace` when the
    data root is a different volume (EXDEV) — the first real staging run
    failed exactly this way (`/tmp/...` -> `/app/data/...`).
    """
    import gzip
    import hashlib
    import tempfile

    from eco_pipeline.sqlite_release.types import ReleaseMetadata

    payload = b"sqlite-bytes-" * 1000
    gz_payload = gzip.compress(payload)
    staged_dirs = []
    real_mkdtemp = tempfile.TemporaryDirectory

    def _recording(*args, **kwargs):
        staged_dirs.append(kwargs.get("dir"))
        return real_mkdtemp(*args, **kwargs)

    monkeypatch.setattr(tempfile, "TemporaryDirectory", _recording)

    class _FakeClient:
        def download_to(self, url, dest):
            Path(dest).write_bytes(gz_payload)

    from pathlib import Path

    adapter = _make(tmp_path)
    dest = tmp_path / "data" / "db" / "master.sqlite"
    release = {
        "tag_name": "master-latest",
        "assets": [{"name": adapter.gz_asset_name, "url": "https://example.invalid/x"}],
    }
    metadata = ReleaseMetadata(
        db_id="master",
        released_on="2026-12-14T00:00:00+00:00",
        git_commit="c" * 40,
        sha256_uncompressed=hashlib.sha256(payload).hexdigest(),
        sha256_compressed=hashlib.sha256(gz_payload).hexdigest(),
    )
    adapter._fetch_db_to(dest, _FakeClient(), release, metadata)
    assert dest.read_bytes() == payload
    assert staged_dirs and all(d == dest.parent for d in staged_dirs)


def test_connect_factory_exists_is_local_only(tmp_path):
    from eco_pipeline.pipeline import _ConnectFactory, _LocalFactory

    local = _LocalFactory(tmp_path / "data")
    assert local.exists("master") is False
    with local("master").write_path() as path:
        Path(path).touch()
    assert local.exists("master") is True

    prod = _ConnectFactory(tmp_path / "data", "o/r", "tok", tmp_path, dev_mode=False)
    assert prod.exists("unmade") is False  # no network, no creation
    assert not (tmp_path / "data" / "db" / "unmade.sqlite").exists()

    dev = _ConnectFactory(tmp_path / "data", "o/r", "tok", tmp_path, dev_mode=True)
    assert dev.exists("unmade") is False


def test_media_publish_without_repo_or_token_fails_loudly(tmp_path):
    from eco_pipeline.pipeline import Pipeline
    from tests.fakes import FakeSyncRunner, ManualClock

    pipe = Pipeline(
        tmp_path / "data",
        run_label="media-guard",
        dev_mode=True,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    with pytest.raises(ValueError, match="github_repo"):
        pipe.register_media_archive("x", publish_to_github=True, github_repo="o/r")


def test_media_archive_factory_wiring_disables_snapshots(tmp_path):
    from eco_pipeline.pipeline import Pipeline
    from tests.fakes import FakeSyncRunner, ManualClock

    pipe = Pipeline(
        tmp_path / "data",
        run_label="media-wire",
        dev_mode=True,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    archive = pipe.register_media_archive(
        "media",
        publish_to_github=True,
        github_repo="o/r",
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=tmp_path,
    )
    assert archive._factory._gzip_level == 1
    assert archive._factory._snapshot_cadence_days is None
    tableset_factory = pipe._factory_for(
        publish=True,
        github_repo="o/r",
        github_token="dummy",  # noqa: S106 - fake credential for in-process doubles
        code_repo_path=tmp_path,
        owner="x",
    )
    assert tableset_factory._gzip_level == 6
    assert tableset_factory._snapshot_cadence_days == 7
