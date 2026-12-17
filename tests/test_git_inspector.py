"""Tests for _GitInspector against throwaway local repositories."""

import subprocess

import pytest

from eco_pipeline.sqlite_release.git_inspector import _GitInspector


def _git(repo, *args):
    return subprocess.run(  # noqa: S603 - test-local git, fixed args, tmp repos
        ["git", *args],  # noqa: S607 - test-local git binary
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.fixture
def repo(tmp_path):
    path = tmp_path / "code"
    path.mkdir()
    _git(path, "init")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    (path / "note.txt").write_text("one\n", encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", "first")
    return path


def test_clean_tree_reports_clean(repo):
    assert _GitInspector(repo).is_clean() is True


def test_dirty_tree_reports_not_clean(repo):
    (repo / "note.txt").write_text("two\n", encoding="utf-8")
    assert _GitInspector(repo).is_clean() is False


def test_untracked_file_is_dirty(repo):
    (repo / "new.txt").write_text("new\n", encoding="utf-8")
    assert _GitInspector(repo).is_clean() is False


def test_head_commit_is_full_sha(repo):
    head = _GitInspector(repo).head_commit()
    assert len(head) == 40
    assert head == _git(repo, "rev-parse", "HEAD").stdout.strip()


def test_own_history_is_ancestor(repo):
    inspector = _GitInspector(repo)
    first = _git(repo, "rev-parse", "HEAD").stdout.strip()
    (repo / "second.txt").write_text("two\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "second")
    assert inspector.is_ancestor(first) is True


def test_sibling_branch_commit_is_not_ancestor(repo):
    _git(repo, "checkout", "-b", "side")
    (repo / "side.txt").write_text("side\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "side work")
    side_head = _git(repo, "rev-parse", "HEAD").stdout.strip()
    _git(repo, "checkout", "-")
    assert _GitInspector(repo).is_ancestor(side_head) is False


def test_unknown_commit_is_not_ancestor(repo):
    assert _GitInspector(repo).is_ancestor("0" * 40) is False


def test_non_sha_input_is_not_passed_to_git(repo, monkeypatch):
    inspector = _GitInspector(repo)
    monkeypatch.setattr(
        inspector,
        "_run",
        lambda *_args: pytest.fail("invalid commit reference must not reach git"),
    )

    assert inspector.is_ancestor("--help") is False
    assert inspector.is_ancestor("not-a-sha") is False


def test_not_a_repo_raises(tmp_path):
    with pytest.raises(RuntimeError):
        _GitInspector(tmp_path).is_clean()
