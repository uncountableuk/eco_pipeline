FROM uncountableuk/mcr-python:3.14-trixie-dev

USER root

# uv for fast dependency work (optional; the make gates use pip).
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

# rclone binary for tests/test_sync_runner.py (local trees only, no remotes).
# Base image may ship an older build, so install/refresh from upstream here.
RUN curl -fsSL https://rclone.org/install.sh | bash || true

USER vscode
