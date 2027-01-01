"""Folder transport: rclone seam + GoogleDrive."""

import base64
import json
import stat
import subprocess
from types import SimpleNamespace
from typing import Any

import pytest

from eco_pipeline.folders import CloudFolder, GoogleDrive, LocalFile
from eco_pipeline.interfaces import CloudProvider
from eco_pipeline.rclone import RcloneSyncRunner
from tests.fakes import FakeProvider, FakeSyncRunner, ManualClock


def _ok(*, stdout: str = "", stderr: str = "") -> Any:
    return SimpleNamespace(returncode=0, stdout=stdout, stderr=stderr)


class _Recorder:
    def __init__(self, result: Any = None) -> None:
        self.calls: list = []
        self.result = result or _ok()

    def __call__(self, cmd: list[str], timeout: int) -> Any:
        self.calls.append((cmd, timeout))
        return self.result


def test_copy_from_builds_scoped_command(tmp_path):
    rec = _Recorder()
    runner = RcloneSyncRunner(run=rec)
    runner.copy_from_remote("folder-1", str(tmp_path), excludes=("output/",))
    ((cmd, timeout),) = rec.calls
    assert cmd[0] == "rclone"
    assert cmd[1] == "--config" and cmd[2] == str(runner.config_path)
    at = cmd.index("copy")
    assert cmd[at + 1 : at + 3] == ["gdrive:", str(tmp_path)]
    assert "--drive-root-folder-id" in cmd and "folder-1" in cmd
    assert "--exclude" in cmd and "output/" in cmd
    assert "--drive-skip-gdocs" not in cmd
    assert timeout == 1800


def test_copy_to_adds_gdocs_skip_and_subdirs(tmp_path):
    rec = _Recorder()
    runner = RcloneSyncRunner(run=rec)
    runner.copy_to_remote(str(tmp_path), "folder-1", subdirs=("a", "b"))
    assert len(rec.calls) == 2
    (first, _), (second, _) = rec.calls
    assert first[0] == "rclone" and first[1] == "--config"
    at = first.index("copy")
    assert first[at + 1 : at + 3] == [f"{tmp_path}/a", "gdrive:a"]
    assert second[second.index("copy") + 1 : second.index("copy") + 3] == [
        f"{tmp_path}/b",
        "gdrive:b",
    ]
    assert "--drive-skip-gdocs" in first


def test_delete_remote_uses_deletefile():
    rec = _Recorder()
    runner = RcloneSyncRunner(run=rec)
    runner.delete_remote("folder-1", "source_packages/ec5-package-8/2026-05-17.zip")
    ((cmd, _),) = rec.calls
    assert cmd[0] == "rclone" and cmd[1] == "--config"
    assert "gdrive:source_packages/ec5-package-8/2026-05-17.zip" in cmd
    assert "folder-1" in cmd


def test_list_remote_files_builds_lsf_command():
    rec = _Recorder(_ok(stdout="a.csv\nsub/b.csv\n\n"))
    runner = RcloneSyncRunner(run=rec)
    names = runner.list_remote_files("folder-1", "output/record_office_data")
    ((cmd, _),) = rec.calls
    assert cmd[0] == "rclone" and "lsf" in cmd
    assert "gdrive:output/record_office_data" in cmd
    assert "--files-only" in cmd and "--recursive" in cmd
    assert "folder-1" in cmd
    assert names == ["a.csv", "sub/b.csv"]


def test_list_remote_files_missing_dir_returns_empty():
    rec = _Recorder(SimpleNamespace(returncode=2, stdout="", stderr="directory not found"))
    runner = RcloneSyncRunner(run=rec)
    assert runner.list_remote_files("folder-1", "output/record_office_data") == []


def test_every_command_names_its_config_file(tmp_path):
    conf = tmp_path / "custom.conf"
    rec = _Recorder()
    runner = RcloneSyncRunner(config_path=conf, run=rec)
    runner.copy_from_remote("r", str(tmp_path))
    runner.copy_to_remote(str(tmp_path), "r")
    runner.delete_remote("r", "x")
    for cmd, _ in rec.calls:
        assert cmd[1] == "--config" and cmd[2] == str(conf)


def test_failure_and_timeout_raise_plain_english(tmp_path):
    rec = _Recorder(SimpleNamespace(returncode=1, stdout="x" * 5000, stderr="boom"))
    with pytest.raises(RuntimeError, match="exit 1"):
        RcloneSyncRunner(run=rec).copy_from_remote("r", str(tmp_path / "x"))

    def _slow(cmd: list[str], timeout: int) -> Any:
        raise subprocess.TimeoutExpired(cmd, timeout)

    with pytest.raises(RuntimeError, match="timed out"):
        RcloneSyncRunner(run=_slow).copy_to_remote(str(tmp_path / "x"), "r")


def test_real_rclone_copies_local_trees(tmp_path):
    src = tmp_path / "a"
    (src / "sub").mkdir(parents=True)
    (src / "file.txt").write_text("hello", encoding="utf-8")
    (src / "sub" / "nested.txt").write_text("nested", encoding="utf-8")
    dst = tmp_path / "b"
    runner = RcloneSyncRunner(remote_name="")
    runner.copy_from_remote(str(src), str(dst))
    assert (dst / "file.txt").read_text(encoding="utf-8") == "hello"
    assert (dst / "sub" / "nested.txt").exists()
    runner.delete_remote("", str(dst / "file.txt"))
    assert not (dst / "file.txt").exists()


def _complete_creds() -> dict:
    token = base64.b64encode(
        json.dumps({"refresh_token": "rt", "expiry": "2030-01-01T00:00:00Z"}).encode()
    ).decode()
    return {
        "GOOGLE_DRIVE_CLIENT_ID": "cid",
        "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
        "GOOGLE_DRIVE_OAUTH_TOKEN_B64": token,
    }


def test_google_drive_delegates_with_excludes(tmp_path):
    runner = FakeSyncRunner()
    drive = GoogleDrive(_complete_creds(), runner=runner, config_path=tmp_path / "rclone.conf")
    drive.sync(tmp_path, "remote-1", "pull", excludes=("output/",))
    drive.sync(tmp_path, "remote-1", "push")
    drive.delete_remote("remote-1", "x/y.zip")
    assert runner.calls[0] == ("from", "remote-1", str(tmp_path), ("output/",))
    assert runner.calls[1] == ("to", str(tmp_path), "remote-1", ())
    assert runner.calls[2] == ("delete", "remote-1", "x/y.zip")


def test_google_drive_rejects_bad_direction(tmp_path):
    drive = GoogleDrive(
        _complete_creds(), runner=FakeSyncRunner(), config_path=tmp_path / "rclone.conf"
    )
    with pytest.raises(ValueError, match="direction"):
        drive.sync(tmp_path, "remote-1", "sideways")


def test_google_drive_needs_bound_runner(tmp_path):
    conf = tmp_path / "rclone.conf"
    conf.write_text("[gdrive]\n", encoding="utf-8")
    drive = GoogleDrive(_complete_creds(), config_path=conf)
    with pytest.raises(RuntimeError, match="no SyncRunner"):
        drive.sync(tmp_path, "remote-1", "pull")
    assert isinstance(drive.bind_runner(), RcloneSyncRunner)


def test_ensure_config_writes_locked_conf(tmp_path):
    conf = tmp_path / "sub" / "rclone.conf"
    drive = GoogleDrive(_complete_creds(), runner=FakeSyncRunner(), config_path=conf)
    drive._ensure_configured()
    text = conf.read_text(encoding="utf-8")
    assert "[gdrive]" in text and "type = drive" in text
    assert "client_id = cid" in text and "refresh_token" in text
    assert stat.S_IMODE(conf.stat().st_mode) == 0o600
    before = conf.stat().st_mtime_ns
    drive._ensure_configured()
    assert conf.stat().st_mtime_ns == before  # existing conf untouched


def test_ensure_config_needs_credentials(tmp_path):
    drive = GoogleDrive({}, runner=FakeSyncRunner(), config_path=tmp_path / "missing.conf")
    with pytest.raises(RuntimeError, match="not configured"):
        drive._ensure_configured()
    assert not (tmp_path / "missing.conf").exists()


def _folder(tmp_path, provider, **kwargs):
    from eco_pipeline.pipeline import Pipeline

    pipe = Pipeline(
        tmp_path / "data",
        run_label="folders",
        release_adapter_factory=lambda db_id: None,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    return pipe, pipe.register_cloud_folder(
        provider, "gdrive", "prod", dev_remote_id="dev", **kwargs
    )


def test_folder_defers_output_on_routine_syncs(tmp_path):
    runner = FakeSyncRunner()
    _, folder = _folder(tmp_path, FakeProvider(runner, "unused"), deferred_subdirs=["output/"])
    folder.pull()
    assert runner.calls[-1] == ("from", "prod", str(folder.local_dir), ("output/",))
    folder.push()
    assert runner.calls[-1] == ("to", str(folder.local_dir), "prod", ("output/",))
    folder.push(include_deferred=True)
    assert runner.calls[-1] == ("to", str(folder.local_dir), "prod", ())
    assert isinstance(folder, CloudFolder)
    assert isinstance(folder.provider, CloudProvider)


def test_fake_runner_needs_no_config_file_or_credentials(tmp_path):
    # Single-double injection: a fake SyncRunner never triggers
    # _ensure_configured, so no conf file and no env creds are required.
    runner = FakeSyncRunner()
    drive = GoogleDrive({}, runner=runner)
    drive.sync(tmp_path, "remote-1", "pull")
    drive.delete_remote("remote-1", "x/y.zip")
    assert runner.calls[0][0] == "from"
    assert runner.calls[1][0] == "delete"
    assert not (tmp_path / "rclone.conf").exists()


def test_rotated_credentials_rewrite_stale_conf(tmp_path):
    conf = tmp_path / "rclone.conf"
    drive = GoogleDrive(_complete_creds(), runner=FakeSyncRunner(), config_path=conf)
    drive._ensure_configured()
    assert "client_secret = sec" in conf.read_text(encoding="utf-8")
    rotated = {**_complete_creds(), "GOOGLE_DRIVE_CLIENT_SECRET": "sec-2"}
    drive2 = GoogleDrive(rotated, runner=FakeSyncRunner(), config_path=conf)
    drive2._ensure_configured()
    assert "client_secret = sec-2" in conf.read_text(encoding="utf-8")


def test_rclone_refreshed_token_survives_resync(tmp_path):
    import json as _json

    conf = tmp_path / "rclone.conf"
    drive = GoogleDrive(_complete_creds(), runner=FakeSyncRunner(), config_path=conf)
    drive._ensure_configured()
    # Simulate rclone refreshing the cached access token in place.
    text = conf.read_text(encoding="utf-8")
    token = _json.loads(next(line for line in text.splitlines() if line.startswith("token = "))[8:])
    token["access_token"] = "fresh-from-google"  # noqa: S105 - test fixture token, not a credential
    token["expiry"] = "2031-01-01T00:00:00Z"
    conf.write_text(
        "\n".join(
            line if not line.startswith("token = ") else f"token = {_json.dumps(token)}"
            for line in text.splitlines()
        )
        + "\n",
        encoding="utf-8",
    )
    before = conf.stat().st_mtime_ns
    drive._ensure_configured()
    after = conf.read_text(encoding="utf-8")
    assert "fresh-from-google" in after  # not clobbered back to the expired token
    assert conf.stat().st_mtime_ns == before


def test_folders_google_drive_and_local_asset_edges(tmp_path):
    with pytest.raises(ValueError, match="must be relative"):
        LocalFile("/abs/file", data_root=tmp_path)
    with pytest.raises(ValueError, match="escapes its root"):
        LocalFile("../escape", data_root=tmp_path)
    with pytest.raises(ValueError, match="needs a folder"):
        LocalFile("x")
    asset = LocalFile("file.txt", data_root=tmp_path)
    assert asset.path == tmp_path / "file.txt"
    asset.data_root = None
    with pytest.raises(RuntimeError, match="no resolvable root"):
        asset.resolve()

    class _Provider(FakeProvider):
        pass

    provider = _Provider(FakeSyncRunner(), "unused")
    with pytest.raises(ValueError, match="non-empty remote_id"):
        CloudFolder(provider, "gdrive", "", data_root=tmp_path)
    with pytest.raises(ValueError, match="unknown sync_type"):
        CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="bogus")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="project-relative"):
        CloudFolder(provider, "/abs", "r", data_root=tmp_path)
    push_only = CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="push")
    push_only.pull()
    push_only.sync()
    pull_only = CloudFolder(provider, "gdrive", "r", data_root=tmp_path, sync_type="pull")
    pull_only.push()

    # GoogleDrive config path derived from runner, token errors, config identity errors
    runner = RcloneSyncRunner(config_path=tmp_path / "runner.conf")
    drive = GoogleDrive({}, runner=runner)
    assert drive._config_file() == tmp_path / "runner.conf"
    bad_json = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": "not-json",
        },
        runner=FakeSyncRunner(),
    )
    with pytest.raises(RuntimeError, match="not JSON"):
        bad_json._render_config()
    no_refresh = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": "{}",
        },
        runner=FakeSyncRunner(),
    )
    with pytest.raises(RuntimeError, match="no refresh_token"):
        no_refresh._render_config()
    assert bad_json._config_identity("client_id = x\nclient_secret = y\ntoken = not-json") is None
    assert no_refresh._config_identity("client_id = x\nclient_secret = y\ntoken = {}") is None
    existing_conf = tmp_path / "existing.conf"
    existing_conf.write_text("[gdrive]\n", encoding="utf-8")
    empty_drive = GoogleDrive({}, runner=FakeSyncRunner(), config_path=existing_conf)
    empty_drive._ensure_configured()

    calls: list[list[str]] = []

    def fake_run(cmd: list[str], timeout: int):
        calls.append(cmd)
        return SimpleNamespace(returncode=0, stdout="a.csv\nsub/b.csv\n", stderr="")

    live_runner = RcloneSyncRunner(config_path=tmp_path / "live.conf", run=fake_run)
    live = GoogleDrive(
        {
            "GOOGLE_DRIVE_CLIENT_ID": "cid",
            "GOOGLE_DRIVE_CLIENT_SECRET": "sec",
            "GOOGLE_DRIVE_OAUTH_TOKEN": '{"refresh_token": "rt"}',
        },
        runner=live_runner,
        config_path=tmp_path / "live.conf",
    )
    live.delete_remote("remote", "x/y")
    assert live.list_remote_files("remote", "x") == ["a.csv", "sub/b.csv"]
    assert len(calls) == 2


def test_rclone_runner_is_provider_neutral_for_non_drive_backend(tmp_path):
    from eco_pipeline.interfaces import RcloneAddress

    class _NonDriveProvider:
        def rclone_address(self, remote_id: str, relative_subdir: str) -> RcloneAddress:
            suffix = f"/{relative_subdir}" if relative_subdir else ""
            return RcloneAddress(
                target=f"objects:{remote_id}{suffix}",
                flags=("--s3-no-check-bucket",),
            )

        def rclone_flags(self, operation: str) -> tuple[str, ...]:
            return ("--s3-chunk-size", "8M")

    rec = _Recorder()
    runner = RcloneSyncRunner(run=rec)
    provider = _NonDriveProvider()
    runner.copy_from_remote("bucket-1", tmp_path / "local", provider=provider)
    runner.copy_to_remote(tmp_path / "local", "bucket-1", provider=provider)
    runner.delete_remote("bucket-1", "dir/file.csv", provider=provider)
    runner.list_remote_files("bucket-1", "dir", provider=provider)
    assert len(rec.calls) == 4
    for cmd, _timeout in rec.calls:
        joined = " ".join(cmd)
        assert "--drive-" not in joined
        assert "gdrive:" not in joined
        assert "objects:bucket-1" in joined
        assert "--s3-no-check-bucket" in cmd
        assert "--s3-chunk-size" in cmd
        assert "--drive-root-folder-id" not in cmd


def test_rclone_source_has_no_drive_specific_option_literals():
    from pathlib import Path

    source = Path(__file__).resolve().parents[1] / "src" / "eco_pipeline" / "rclone.py"
    text = source.read_text(encoding="utf-8")
    assert "--drive-" not in text
    assert "gdrive" not in text
