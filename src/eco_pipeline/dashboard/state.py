"""Shared dashboard runtime state: mode cookies, lock probe, logs, subprocess runs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from collections.abc import Mapping
from http.cookies import SimpleCookie
from pathlib import Path
from typing import Any

from eco_pipeline.lock import LOCK_FILENAME


def mode_cookie_name(pipeline_id: str) -> str:
    return f"eco_mode_{pipeline_id}"


def parse_cookie_header(header: str | None) -> dict[str, str]:
    """Parse a Cookie request header safely (ignores malformed cookies)."""
    if not header:
        return {}
    jar: SimpleCookie = SimpleCookie()
    try:
        jar.load(header)
    except Exception:
        return {}
    parsed = {key: morsel.value for key, morsel in jar.items()}
    if parsed:
        return parsed
    # Tolerate one malformed pair (SimpleCookie rejects the whole header).
    fallback: dict[str, str] = {}
    for part in header.split(";"):
        name, sep, value = part.strip().partition("=")
        if not sep or not name:
            continue
        if any(char in name for char in ' \t\r\n"(),/'):
            continue
        fallback[name] = value.strip().strip('"')
    return fallback


def request_dev_mode(
    cookie_header: str | None,
    pipeline_id: str,
    default_dev_mode: bool,
) -> bool:
    """Resolve one pipeline's active mode from its path-scoped cookie."""
    cookies = parse_cookie_header(cookie_header)
    value = cookies.get(mode_cookie_name(pipeline_id))
    if value == "dev":
        return True
    if value == "prod":
        return False
    return bool(default_dev_mode)


def mode_cookie_header(pipeline_id: str, dev_mode: bool) -> str:
    """Path-scoped per-pipeline mode cookie (never a global unscoped cookie)."""
    value = "dev" if dev_mode else "prod"
    return (
        f"{mode_cookie_name(pipeline_id)}={value}; Path=/p/{pipeline_id}; HttpOnly; SameSite=Strict"
    )


def _read_lock_metadata(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return {}
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def probe_pipeline_lock(data_root: str | Path) -> dict[str, Any] | None:
    """Non-blocking probe of ``<data_root>/.pipeline.lock`` without disturbing it.

    Returns the holder metadata when locked, or ``None`` when idle/absent.
    """
    path = Path(data_root) / LOCK_FILENAME
    if not path.exists():
        return None
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return None
    acquired = False
    try:
        if sys.platform == "win32":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                acquired = True
            except OSError:
                acquired = False
            if acquired:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError:
                acquired = False
            if acquired:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
    if acquired:
        return None
    return _read_lock_metadata(path)


def lock_summary(lock_meta: Mapping[str, Any] | None) -> str:
    if not lock_meta:
        return "Idle"
    pipeline_id = lock_meta.get("pipeline_id")
    workflow = lock_meta.get("workflow") or "unknown workflow"
    if pipeline_id:
        return f"Running {pipeline_id} / {workflow}"
    return f"Running {workflow}"


def read_log_records(
    logs_dir: str | Path, *, max_files: int = 10, max_records: int = 200
) -> list[dict[str, Any]]:
    """Recent RunLog JSONL records (newest files, newest records last)."""
    directory = Path(logs_dir)
    if not directory.is_dir():
        return []
    files = sorted(
        directory.glob("*.jsonl"), key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True
    )
    records: list[dict[str, Any]] = []
    for path in files[:max_files]:
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        file_records: list[dict[str, Any]] = []
        for line in lines:
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except ValueError:
                continue
            if isinstance(parsed, dict):
                parsed = dict(parsed)
                parsed.setdefault("source", path.name)
                file_records.append(parsed)
        records.extend(file_records)
    if len(records) > max_records:
        records = records[-max_records:]
    return records


def format_override_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(str(item) for item in value)
    return str(value)


def build_run_command(
    *,
    app_spec: str,
    data_root: str | Path,
    pipeline_id: str | None,
    legacy: bool,
    workflow: str,
    overrides: Mapping[str, Any],
    dev_mode: bool,
    no_cache: bool,
    strict_quarantine: bool,
) -> list[str]:
    """Build the isolated CLI child-process argument vector (list form, no shell)."""
    args = [
        sys.executable,
        "-m",
        "eco_pipeline.cli",
        "--app",
        app_spec,
        "--data-root",
        str(data_root),
        "--dev" if dev_mode else "--prod",
    ]
    if not legacy and pipeline_id:
        args.extend(["--pipeline", pipeline_id])
    args.extend(["run", workflow])
    for key, value in sorted(overrides.items()):
        if value is None:
            continue
        args.extend(["--set", f"{key}={format_override_value(value)}"])
    if no_cache:
        args.append("--no-cache")
    if strict_quarantine:
        args.append("--strict-quarantine")
    return args


def spawn_run_process(
    args: list[str],
    *,
    logs_dir: str | Path | None = None,
) -> subprocess.Popen[bytes]:
    """Spawn the isolated child runner without a shell and reap it asynchronously.

    Child stdout stays discarded (the workflow writes its own RunLog); stderr is
    appended to ``<logs_dir>/runner-stderr.log`` when ``logs_dir`` is supplied so
    pre-RunLog import/registration errors are visible in the dashboard.
    """
    stderr_path: Path | None = None
    if logs_dir is not None:
        stderr_path = Path(logs_dir) / "runner-stderr.log"
        stderr_path.parent.mkdir(parents=True, exist_ok=True)
    if stderr_path is None:
        proc = subprocess.Popen(  # noqa: S603 - fixed list-form command, no shell
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            start_new_session=True,
        )
    else:
        with open(stderr_path, "ab") as stderr_handle:
            proc = subprocess.Popen(  # noqa: S603 - fixed list-form command, no shell
                args,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=stderr_handle,
                close_fds=True,
                start_new_session=True,
            )
    threading.Thread(
        target=proc.wait,
        daemon=True,
        name=f"eco-run-reaper-{proc.pid}",
    ).start()
    return proc


__all__ = [
    "build_run_command",
    "format_override_value",
    "lock_summary",
    "mode_cookie_header",
    "mode_cookie_name",
    "parse_cookie_header",
    "probe_pipeline_lock",
    "read_log_records",
    "request_dev_mode",
    "spawn_run_process",
]
