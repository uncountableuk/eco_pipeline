"""RunLog: dual-sink structured run logging.

Humans and agents read the same truth: every run opens one JSONL file
(``logs/<timestamp>-<host>-<label>.jsonl``), one JSON object per line
(``ts, level, code, message, data``). Secrets are redacted centrally —
call-site discipline is never relied upon.
"""

from __future__ import annotations

import io
import json
import re
import socket
import traceback
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from eco_pipeline.codes import DEFAULT_REDACT_KEY_PATTERNS, REDACTION_TOKEN
from eco_pipeline.interfaces import Clock


class RunLogError(RuntimeError):
    """Raised by :meth:`RunLog.error`: ERROR always fails the run."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


def _slug(text: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9-]+", "-", text).strip("-")
    return cleaned or "run"


def retention_split(
    names: Sequence[str], now: datetime, retention_days: int, retention_runs: int
) -> tuple[list[str], list[str]]:
    """Split log filenames into (survivors, victims) per the retention window.

    Shared by local pruning and remote pruning so both ends apply the same
    rule: older than ``retention_days`` go, then the oldest beyond the
    newest ``retention_runs`` go. Unparseable names are always kept.
    """
    survivors: list[str] = []
    victims: list[str] = []
    for name in sorted(names):
        match = re.match(r"(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2})-", name)
        if match:
            stamped = datetime.strptime(match.group(1), "%Y-%m-%dT%H-%M-%S").replace(tzinfo=UTC)
            if (now - stamped).days > retention_days:
                victims.append(name)
                continue
        survivors.append(name)
    victims.extend(survivors[: max(0, len(survivors) - retention_runs)])
    return [name for name in survivors if name not in set(victims)], victims


class RunLog:
    """Dual-sink run log: JSONL file plus console renderer."""

    def __init__(
        self,
        logs_dir: str | Path,
        run_label: str = "pipeline",
        render: str = "auto",
        secrets: Sequence[str] = (),
        retention_days: int = 30,
        retention_runs: int = 200,
        clock: Clock | None = None,
    ) -> None:
        self.logs_dir = Path(logs_dir)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.run_label = run_label
        self.render = render
        self.secrets = [s for s in secrets if s]
        self.retention_days = retention_days
        self.retention_runs = retention_runs
        self._clock = clock
        self._key_patterns = [re.compile(p, re.IGNORECASE) for p in DEFAULT_REDACT_KEY_PATTERNS]
        stamp = self._now().strftime("%Y-%m-%dT%H-%M-%S")
        host = _slug(socket.gethostname())
        self.path = self.logs_dir / f"{stamp}-{host}-{_slug(run_label)}.jsonl"
        self._stream: io.TextIOWrapper | None = None

    def _ensure_stream(self) -> io.TextIOWrapper:
        if self._stream is None or self._stream.closed:
            self.logs_dir.mkdir(parents=True, exist_ok=True)
            self._stream = open(  # noqa: SIM115 - run-lifetime handle
                self.path, "a", encoding="utf-8", buffering=1
            )
        return self._stream

    def _now(self) -> datetime:
        """Injectable now: the run's Clock in prod/tests, system when unbound."""
        if self._clock is not None:
            return self._clock.utcnow()
        return datetime.now(UTC)

    def add_secrets(self, *values: str) -> None:
        """Register late-discovered secret values for central redaction."""
        for value in values:
            if isinstance(value, str) and value and value not in self.secrets:
                self.secrets.append(value)

    # -- redaction ------------------------------------------------------

    def _redact(self, value: Any) -> Any:
        if isinstance(value, Mapping):
            return {k: self._redact_value(k, v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._redact(v) for v in value]
        if isinstance(value, str):
            return self._redact_string(value)
        return value

    def _redact_value(self, key: Any, value: Any) -> Any:
        if isinstance(key, str) and any(p.search(key) for p in self._key_patterns):
            return REDACTION_TOKEN
        return self._redact(value)

    def _redact_string(self, text: str) -> str:
        for secret in self.secrets:
            if secret and secret in text:
                text = text.replace(secret, REDACTION_TOKEN)
        return text

    # -- sinks ----------------------------------------------------------

    def _write(self, level: str, code: str, message: str, data: dict | None) -> None:
        record = {
            "ts": self._now().isoformat(),
            "level": level,
            "code": code,
            "message": self._redact_string(message),
            "data": self._redact(data or {}),
        }
        stream = self._ensure_stream()
        stream.write(json.dumps(record, ensure_ascii=False) + "\n")
        stream.flush()
        if self.render != "off":
            print(f"[{level}] {code} {record['message']}")

    def record(self, level: str, code: str, message: str = "", data: dict | None = None) -> None:
        """Write one structured record at an explicit level without raising."""
        self._write(level.upper(), code, message, data)

    def record_error(self, code: str, message: str = "", data: dict | None = None) -> None:
        """Write an ERROR record without raising ``RunLogError``."""
        self._write("ERROR", code, message, data)

    def info(self, code: str, message: str = "", data: dict | None = None, **ctx: Any) -> None:
        """Log at INFO (routine; thousands of ballast skips must not alarm)."""
        self._write("INFO", code, message, {**ctx, **(data or {})})

    def warn(self, code: str, message: str = "", data: dict | None = None, **ctx: Any) -> None:
        """Log at WARN (summarised; raised on persistence by the caller)."""
        self._write("WARN", code, message, {**ctx, **(data or {})})

    def error(
        self,
        code: str,
        message: str = "",
        data: dict | None = None,
        *,
        raise_error: bool = True,
        **ctx: Any,
    ) -> None:
        """Log at ERROR, raising :class:`RunLogError` unless ``raise_error=False``."""
        self._write("ERROR", code, message, {**ctx, **(data or {})})
        if raise_error:
            raise RunLogError(code, message)

    @contextmanager
    def span(self, name: str, **ctx: Any) -> Iterator[None]:
        """Emit ``span_start``/``span_end`` (or ``span_error``) around a stage."""
        self._write("INFO", "span_start", "", {"span": name, **ctx})
        try:
            yield
        except Exception as exc:
            self._write(
                "ERROR",
                "span_error",
                "",
                {
                    "span": name,
                    **ctx,
                    "exc_type": type(exc).__name__,
                    "exc": self._redact_string(str(exc)),
                    "traceback": self._redact_string(traceback.format_exc()),
                },
            )
            raise
        else:
            self._write("INFO", "span_end", "", {"span": name, **ctx})

    # -- retention ------------------------------------------------------

    def prune(self) -> list[str]:
        """Delete log files beyond the retention window; return survivors."""
        files = sorted(self.logs_dir.glob("*.jsonl"), key=lambda p: p.name)
        _, pruned = retention_split(
            [p.name for p in files], self._now(), self.retention_days, self.retention_runs
        )
        survivors = [p for p in files if p.name not in set(pruned)]
        for victim in pruned:
            (self.logs_dir / victim).unlink()
        return [p.name for p in survivors]

    def flush(self) -> None:
        """Flush the JSONL handle when it has been opened."""
        if self._stream is not None and not self._stream.closed:
            self._stream.flush()

    def close(self) -> None:
        """Flush and close the run's JSONL handle when opened."""
        if self._stream is not None and not self._stream.closed:
            self._stream.close()

    def __del__(self) -> None:  # pragma: no cover - best-effort handle hygiene
        with suppress(Exception):
            self.close()


__all__ = ["RunLog", "RunLogError", "retention_split"]
