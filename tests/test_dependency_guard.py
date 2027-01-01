"""Two-tier runtime dependency guard and vendored-asset integrity checks.

Core engine modules stay 100% stdlib-only. The dashboard Markdown renderer is
the sole allowlisted consumer of the governed pure-Python ``markdown-it-py``
dependency. Vendored browser assets are pinned by SHA-256 in
``VENDORED_ASSETS.json``.
"""

from __future__ import annotations

import ast
import hashlib
import json
import sys
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"
STATIC = SRC / "eco_pipeline" / "dashboard" / "static"

STDLIB = set(sys.stdlib_module_names)
ALLOWED_EXTERNAL_IMPORTS: dict[str, set[str]] = {
    "eco_pipeline/dashboard/markdown_render.py": {"markdown_it"},
}
# Import roots of the governed runtime dependency and its transitive deps.
GOVERNED_DEPENDENCY_ROOTS = {"markdown_it", "mdurl"}


def _imported_top_levels(tree: ast.AST) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.append(node.module.split(".")[0])
    return names


def test_src_imports_respect_dependency_guard():
    offenders: list[str] = []
    modules = sorted(SRC.rglob("*.py"))
    assert modules, "no source modules found under src/"
    for module in modules:
        rel = module.relative_to(SRC).as_posix()
        allowed = ALLOWED_EXTERNAL_IMPORTS.get(rel, set())
        tree = ast.parse(module.read_text(encoding="utf-8"), filename=str(module))
        for name in _imported_top_levels(tree):
            if name in STDLIB or name == "eco_pipeline":
                continue
            if name in allowed:
                continue
            offenders.append(f"src/{rel} imports {name!r}")
    assert not offenders, "disallowed runtime imports:\n" + "\n".join(offenders)


def test_markdown_it_only_used_in_allowlisted_renderer():
    for module in sorted(SRC.rglob("*.py")):
        rel = module.relative_to(SRC).as_posix()
        tree = ast.parse(module.read_text(encoding="utf-8"), filename=str(module))
        roots = set(_imported_top_levels(tree))
        if roots & GOVERNED_DEPENDENCY_ROOTS:
            assert rel in ALLOWED_EXTERNAL_IMPORTS, f"unexpected governed import in {rel}"


def test_pyproject_declares_only_governed_runtime_dependency():
    data = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    deps = data["project"]["dependencies"]
    assert deps == ["markdown-it-py>=3.0,<4.0"]
    package_data = data["tool"]["setuptools"]["package-data"]["eco_pipeline"]
    assert "dashboard/static/*" in package_data


def test_harness_fakes_are_stdlib_only():
    tree = ast.parse((Path(__file__).parent / "fakes.py").read_text(encoding="utf-8"))
    for name in _imported_top_levels(tree):
        assert name in STDLIB or name == "eco_pipeline", f"fakes.py imports {name!r}"


def test_vendored_assets_integrity():
    manifest = json.loads((STATIC / "VENDORED_ASSETS.json").read_text(encoding="utf-8"))
    assets = manifest["assets"]
    assert set(assets) == {"pico.min.css", "htmx.min.js", "mermaid.min.js"}
    for name, meta in assets.items():
        path = STATIC / name
        assert path.is_file(), f"missing vendored asset {name}"
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        assert digest == meta["sha256"], f"vendored asset checksum mismatch: {name}"
        assert meta["version"]
        assert meta["source"].startswith("https://")
