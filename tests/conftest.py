"""Pytest bootstrap: make src/ importable without installing the package.

Mirrors the glorious-grasslands pattern so CI resolves imports the same
way (no editable install needed for the test run itself).
"""

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
