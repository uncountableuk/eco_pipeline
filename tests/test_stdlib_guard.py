"""Zero-dependency guard: engine runtime is stdlib-only (eco#8 Phase 0).

Parses every module under ``src/`` and fails on any absolute import
outside the standard library. Relative imports are always allowed.
"""

import ast
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"

STDLIB = set(sys.stdlib_module_names)


def _imported_top_levels(tree: ast.AST) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.append(node.module.split(".")[0])
    return names


def test_src_imports_are_stdlib_only():
    offenders: list[str] = []
    modules = sorted(SRC.rglob("*.py"))
    assert modules, "no source modules found under src/"
    for module in modules:
        tree = ast.parse(module.read_text(encoding="utf-8"), filename=str(module))
        for name in _imported_top_levels(tree):
            if name not in STDLIB and name != "eco_pipeline":
                offenders.append(f"{module.relative_to(REPO_ROOT)} imports {name!r}")
    assert not offenders, "non-stdlib runtime imports:\n" + "\n".join(offenders)


def test_harness_fakes_are_stdlib_only():
    tree = ast.parse((Path(__file__).parent / "fakes.py").read_text(encoding="utf-8"))
    for name in _imported_top_levels(tree):
        assert name in STDLIB or name == "eco_pipeline", f"fakes.py imports {name!r}"
