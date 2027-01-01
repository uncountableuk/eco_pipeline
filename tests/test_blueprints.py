"""Blueprint metadata guards: status lifecycle and dependency headers."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
BLUEPRINT_DIR = REPO_ROOT / "doc" / "blueprints"

STATUS_RE = re.compile(
    r"^\*\*Status:\*\*\s+(DRAFT|INFORMATIONAL|IMPLEMENTED|SUPERSEDED|WITHDRAWN)\s*$",
    re.MULTILINE,
)
IMPLEMENTED_IN_RE = re.compile(r"^\*\*Implemented in:\*\*\s+`?v\d+\.\d+\.\d+`?\s*$", re.MULTILINE)
SUPERSEDED_BY_RE = re.compile(r"^\*\*Superseded by:\*\*\s+\S", re.MULTILINE)
DEPENDS_ON_RE = re.compile(r"^\*\*Depends on:\*\*\s+\S", re.MULTILINE)
BLUEPRINT_REF_RE = re.compile(r"`(\d{3}-\d{4}-\d{2}-[A-Za-z0-9_.-]+\.md)`")
CROSS_REPO_RE = re.compile(r"`[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+`")


def _blueprint_files() -> list[Path]:
    return sorted(path for path in BLUEPRINT_DIR.glob("*.md") if path.name != "README.md")


def test_every_blueprint_has_valid_status_near_top() -> None:
    files = _blueprint_files()
    assert files, "no blueprint documents found"
    for path in files:
        head = "\n".join(path.read_text(encoding="utf-8").splitlines()[:25])
        match = STATUS_RE.search(head)
        assert match is not None, f"{path.name}: missing valid **Status:** line near top"
        status = match.group(1)
        text = path.read_text(encoding="utf-8")
        if status == "IMPLEMENTED":
            assert IMPLEMENTED_IN_RE.search(text), (
                f"{path.name}: IMPLEMENTED blueprint must record **Implemented in:** vX.Y.Z"
            )
        if status == "SUPERSEDED":
            assert SUPERSEDED_BY_RE.search(text), (
                f"{path.name}: SUPERSEDED blueprint must record **Superseded by:**"
            )


def test_depends_on_lines_are_non_empty() -> None:
    for path in _blueprint_files():
        text = path.read_text(encoding="utf-8")
        for match in re.finditer(r"^\*\*Depends on:\*\*.*$", text, re.MULTILINE):
            assert DEPENDS_ON_RE.match(match.group(0)), (
                f"{path.name}: **Depends on:** must name the dependency"
            )


def test_referenced_same_repo_blueprints_exist() -> None:
    for path in _blueprint_files():
        for line in path.read_text(encoding="utf-8").splitlines():
            if not (line.startswith("**Depends on:**") or line.startswith("**Superseded by:**")):
                continue
            for segment in line.split(";"):
                if CROSS_REPO_RE.search(segment):
                    continue  # cross-repo blueprint references are validated by the owning repo
                for ref in BLUEPRINT_REF_RE.findall(segment):
                    assert (BLUEPRINT_DIR / ref).is_file(), (
                        f"{path.name}: references missing blueprint {ref!r}"
                    )
