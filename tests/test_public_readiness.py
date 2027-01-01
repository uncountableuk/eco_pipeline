"""Public-readiness and repository hygiene contract tests."""

from __future__ import annotations

import json
import os
import re
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SELF = Path(__file__).resolve()

SKIP_DIRS = {
    ".git",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    "__pycache__",
    "build",
    "dist",
    "*.egg-info",
}

FATAL_PATTERNS = {
    "GitHub token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{30,})\b"),
    "Google OAuth token": re.compile(r"\bya29\.[A-Za-z0-9_-]{20,}\b"),
    "Google API key": re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"),
    "AWS access key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "OpenAI key": re.compile(r"\bsk-[A-Za-z0-9]{20,}\b"),
    "Slack token": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    "private key": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----"),
    "private Drive URL": re.compile(r"drive\.google\.com/(?:drive/)?folders/[A-Za-z0-9_-]+"),
    "private Sheets URL": re.compile(r"docs\.google\.com/spreadsheets/d/[A-Za-z0-9_-]+"),
}

EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")


def _pyproject() -> dict:
    return tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _iter_text_files() -> list[tuple[Path, str]]:
    files: list[tuple[Path, str]] = []
    for dirpath, dirnames, filenames in os.walk(REPO_ROOT):
        dirnames[:] = [name for name in dirnames if name not in SKIP_DIRS]
        for filename in filenames:
            path = Path(dirpath) / filename
            if path.resolve() == SELF:
                continue
            data = path.read_bytes()
            if b"\0" in data[:1024]:
                continue
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                continue
            files.append((path, text))
    return files


def test_pyproject_public_metadata():
    data = _pyproject()
    project = data["project"]
    assert project["name"] == "eco-pipeline"
    assert re.fullmatch(r"\d+\.\d+\.\d+", project["version"])
    assert project["license"] == "MIT"
    assert project["requires-python"] == ">=3.12"
    assert project["dependencies"] == ["markdown-it-py>=3.0,<4.0"]
    assert project["readme"] == "README.md"
    assert "LICENSE" in project["license-files"]
    assert project["urls"] == {
        "Homepage": "https://github.com/uncountableuk/eco_pipeline",
        "Repository": "https://github.com/uncountableuk/eco_pipeline",
        "Issues": "https://github.com/uncountableuk/eco_pipeline/issues",
    }
    package_data = data["tool"]["setuptools"]["package-data"]["eco_pipeline"]
    assert "py.typed" in package_data
    assert "schema.sql" in package_data
    assert "dashboard/static/*" in package_data


def test_license_and_py_typed_exist():
    license_text = (REPO_ROOT / "LICENSE").read_text(encoding="utf-8")
    assert license_text.startswith("MIT License")
    assert "Copyright (c) 2026 Uncountable.uk" in license_text
    assert (REPO_ROOT / "src" / "eco_pipeline" / "py.typed").is_file()


def test_community_files_are_public_facing():
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    contributing = (REPO_ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8")
    security = (REPO_ROOT / "SECURITY.md").read_text(encoding="utf-8")

    version = _pyproject()["project"]["version"]
    assert f"pip install git+https://github.com/uncountableuk/eco_pipeline.git@v{version}" in readme
    assert "doc/elt/" in readme
    assert "stdlib" in readme.lower()
    assert "MIT" in readme
    assert "make e2e" in readme

    for command in ("make lint", "make mypy", "make test", "make coverage-gate"):
        assert command in contributing
    assert "sync_skills.py --check" in contributing
    assert "make e2e" in contributing
    assert "Python 3.12" in contributing
    assert "Never commit secrets" in contributing or "never commit" in contributing.lower()

    assert "GitHub Private Vulnerability Reporting" in security
    assert "security/advisories/new" in security
    assert EMAIL_RE.search(security) is None


def test_no_legacy_repo_slug_in_current_files():
    legacy = "connectedblue" + "/eco_pipeline"
    offenders = [
        str(path.relative_to(REPO_ROOT)) for path, text in _iter_text_files() if legacy in text
    ]
    assert offenders == []


def test_ai_tools_point_at_public_home():
    profile = (REPO_ROOT / "ai-tools" / "projects" / "eco-pipeline.md").read_text(encoding="utf-8")
    agent = (REPO_ROOT / "ai-tools" / "agent-initial-context.md").read_text(encoding="utf-8")
    design = (REPO_ROOT / "ai-tools" / "skills" / "eco-design-pipeline" / "SKILL.md").read_text(
        encoding="utf-8"
    )
    for text in (profile, agent, design):
        assert "uncountableuk/eco_pipeline" in text
        assert "connectedblue" not in text
    assert "public" in profile.lower()
    assert "anonymous clone" in " ".join(profile.lower().split())
    assert "clone and install need no token" in " ".join(agent.lower().split())


def test_public_docs_have_no_consumer_specific_references():
    """Public docs, blueprints, scripts and generic skills stay consumer-agnostic."""
    forbidden = ("glorious", "eastleach", "bradwell", "macaroni", "gcg-botanical", "gg_")
    gg_word = re.compile(r"\bgg\b")
    vendored_assets = REPO_ROOT / "src" / "eco_pipeline" / "dashboard" / "static"
    vendored_names = {"pico.min.css", "htmx.min.js", "mermaid.min.js"}
    targets = [REPO_ROOT / "README.md", REPO_ROOT / "CONTRIBUTING.md"]
    for directory in (
        REPO_ROOT / "doc",
        REPO_ROOT / "ai-tools",
        REPO_ROOT / "src",
        REPO_ROOT / "tests",
    ):
        if directory.is_dir():
            for path in sorted(directory.rglob("*")):
                if not path.is_file() or "__pycache__" in path.parts or path.resolve() == SELF:
                    continue
                if path.parent == vendored_assets and path.name in vendored_names:
                    continue  # third-party minified assets are pinned by SHA-256 manifest
                data = path.read_bytes()
                if b"\0" in data[:1024]:
                    continue
                try:
                    data.decode("utf-8")
                except UnicodeDecodeError:
                    continue
                targets.append(path)
    findings: list[str] = []
    for path in targets:
        text = path.read_text(encoding="utf-8").lower()
        for token in forbidden:
            if token in text:
                findings.append(f"{path.relative_to(REPO_ROOT)}: {token}")
        if gg_word.search(text):
            findings.append(f"{path.relative_to(REPO_ROOT)}: gg")
    assert findings == [], "consumer-specific references in public docs:\n" + "\n".join(findings)


def test_sync_skills_check_works_on_fresh_checkout(tmp_path):
    """Read-only --check validates canonical skills when generated tree is absent."""
    import subprocess
    import sys

    skill = tmp_path / "ai-tools" / "skills" / "alpha" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text(
        "---\nname: alpha\ndescription: Alpha skill\nscope: generic\n---\n\n# Alpha\n",
        encoding="utf-8",
    )
    (tmp_path / "ai-tools" / "agent-initial-context.md").write_text("# Context\n", encoding="utf-8")
    proc = subprocess.run(  # noqa: S603 - fixed list-form test subprocess
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "ai-tools" / "sync_skills.py"),
            "--check",
            "--root",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "skills-check OK" in proc.stdout


def test_e2e_repo_default_and_override():
    e2e = (REPO_ROOT / "tests" / "e2e" / "test_live_release.py").read_text(encoding="utf-8")
    assert 'os.environ.get("ECO_PIPELINE_E2E_REPO", "uncountableuk/eco_pipeline")' in e2e


def test_devcontainer_is_standalone():
    dev = REPO_ROOT / ".devcontainer"
    config = json.loads((dev / "devcontainer.json").read_text(encoding="utf-8"))
    assert config["build"]["dockerfile"] == "Dockerfile"
    assert "ghcr.io/devcontainers/features/github-cli:1" in config["features"]
    assert config["postCreateCommand"] == "bash .devcontainer/post-create.sh"
    assert config["remoteUser"] == "vscode"
    assert not {"dockerComposeFile", "mounts", "containerEnv", "remoteEnv"} & set(config)

    config_text = json.dumps(config).lower()
    for forbidden in ("eco_pipeline_token", "gg_", "glorious", "glorious-app-data"):
        assert forbidden not in config_text

    dockerfile = (dev / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM uncountableuk/mcr-python:3.14-trixie-dev" in dockerfile
    assert "rclone" in dockerfile.lower()

    post_create = (dev / "post-create.sh").read_text(encoding="utf-8")
    assert "make install" in post_create
    assert "pre-commit install" in post_create

    lock = json.loads((dev / "devcontainer-lock.json").read_text(encoding="utf-8"))
    assert "ghcr.io/devcontainers/features/github-cli:1" in lock["features"]


def test_no_fatal_secret_or_private_id_patterns():
    findings: list[str] = []
    for path, text in _iter_text_files():
        for label, pattern in FATAL_PATTERNS.items():
            if pattern.search(text):
                findings.append(f"{path.relative_to(REPO_ROOT)}: {label}")
    assert findings == [], "fatal secret/private-ID patterns found:\n" + "\n".join(findings)
