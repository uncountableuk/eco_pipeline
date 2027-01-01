#!/usr/bin/env bash
# Maintainer CLI for the dashboard's pinned, offline, vendored browser assets.
#
#   scripts/vendor_dashboard_assets.sh --check
#   scripts/vendor_dashboard_assets.sh --upgrade
#
# --check verifies every file in VENDORED_ASSETS.json against its pinned
# SHA-256 hash. --upgrade re-downloads the pinned source URLs recorded in the
# manifest and refreshes the hashes/versions in the manifest.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATIC="${ROOT}/src/eco_pipeline/dashboard/static"
MANIFEST="${STATIC}/VENDORED_ASSETS.json"

usage() {
  echo "usage: scripts/vendor_dashboard_assets.sh [--check|--upgrade]" >&2
}

mode="${1:---check}"
case "${mode}" in
  --check)
    python3 - "${MANIFEST}" "${STATIC}" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

manifest_path = Path(sys.argv[1])
static_dir = Path(sys.argv[2])
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
failures: list[str] = []
for name, meta in sorted(manifest["assets"].items()):
    path = static_dir / name
    if not path.is_file():
        failures.append(f"{name}: missing file")
        continue
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != meta["sha256"]:
        failures.append(f"{name}: sha256 {digest} != pinned {meta['sha256']}")
if failures:
    print("vendored dashboard assets check FAILED:", file=sys.stderr)
    for item in failures:
        print(f"  - {item}", file=sys.stderr)
    raise SystemExit(1)
print(f"vendored dashboard assets OK ({len(manifest['assets'])} files)")
PY
    ;;
  --upgrade)
    python3 - "${MANIFEST}" "${STATIC}" <<'PY'
import hashlib
import json
import sys
import urllib.request
from pathlib import Path

manifest_path = Path(sys.argv[1])
static_dir = Path(sys.argv[2])
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
static_dir.mkdir(parents=True, exist_ok=True)
for name, meta in sorted(manifest["assets"].items()):
    url = meta["source"]
    with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 - pinned manifest URL
        data = response.read()
    (static_dir / name).write_bytes(data)
    meta["sha256"] = hashlib.sha256(data).hexdigest()
    print(f"vendored {name} ({len(data)} bytes)")
manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY
    ;;
  *)
    usage
    exit 2
    ;;
esac
