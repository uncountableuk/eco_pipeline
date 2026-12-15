"""Git inspection for the release adapter (cleanliness + ancestry gates).

All Git access goes through this one collaborator so the facade never
shells out ad hoc. ``subprocess`` only — no shell, no ``gh`` CLI. The
binary resolves once via ``shutil.which`` (fail fast, no PATH hijack);
every call is list-form with caller-controlled fixed args.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path


class _GitInspector:
    """Read-only Git queries against ``repo_path``."""

    def __init__(self, repo_path: Path | str) -> None:
        self.repo_path = Path(repo_path)
        git = shutil.which("git")
        if git is None:
            raise RuntimeError("git not found on PATH")
        self._git = git

    def _run(self, *args: str) -> subprocess.CompletedProcess[str]:
        """Run ``git -C <repo> ...``; callers interpret the result."""
        return subprocess.run(  # noqa: S603 - list-form, fixed args, resolved binary
            [self._git, "-C", str(self.repo_path), *args],
            capture_output=True,
            text=True,
            timeout=60,
        )

    def is_clean(self) -> bool:
        """Return True iff ``git status --porcelain`` reports no output."""
        proc = self._run("status", "--porcelain")
        if proc.returncode != 0:
            raise RuntimeError(f"git status failed in {self.repo_path}: {proc.stderr.strip()}")
        return proc.stdout.strip() == ""

    def head_commit(self) -> str:
        """Return the full SHA-1 of ``HEAD``."""
        proc = self._run("rev-parse", "HEAD")
        if proc.returncode != 0:
            raise RuntimeError(
                f"git rev-parse HEAD failed in {self.repo_path}: {proc.stderr.strip()}"
            )
        return proc.stdout.strip()

    def is_ancestor(self, commit_sha: str) -> bool:
        """Return True iff ``commit_sha`` is an ancestor of (or equal to) HEAD.

        Exit ``0`` maps to True; exit ``1`` (not an ancestor) and ``128``
        (commit unknown locally) map to False. Any other failure raises.
        """
        proc = self._run("merge-base", "--is-ancestor", commit_sha, "HEAD")
        if proc.returncode == 0:
            return True
        if proc.returncode in (1, 128):
            return False
        raise RuntimeError(f"git merge-base failed in {self.repo_path}: {proc.stderr.strip()}")
