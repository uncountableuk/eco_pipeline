#!/usr/bin/env bash
# Standalone devcontainer bootstrap: editable install, dev dependencies, hooks.
# Warn-and-continue so an offline container boot still yields a usable shell.
set -uo pipefail

cd "$(dirname "$0")/.." || exit 0

if ! make install; then
  echo "WARN: make install failed; rerun it once network access is available." >&2
fi

if command -v pre-commit >/dev/null 2>&1; then
  pre-commit install || echo "WARN: pre-commit install failed; run it manually." >&2
else
  echo "WARN: pre-commit not found; install dev dependencies then run 'pre-commit install'." >&2
fi
