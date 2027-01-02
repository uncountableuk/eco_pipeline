"""First-class configuration: SiteConfig, step ConfigFields, and per-machine ConfigStore.

Tier 2 sitewide identity/rules live in frozen ``SiteConfig`` code registrations.
Tier 4 operator options live on ``Step`` ``ConfigField`` schemas and persist per
machine in SQLite (``config/pipeline_config[.dev].sqlite``). Secret-like keys are
rejected at registration time and never enter Git, config SQLite, or docs.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, cast

from eco_pipeline.codes import DEFAULT_REDACT_KEY_PATTERNS

ConfigType = Literal["str", "int", "float", "bool", "date", "str_list"]

CONFIG_TYPES: tuple[str, ...] = ("str", "int", "float", "bool", "date", "str_list")
_REPO_SLUG_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_CONFIG_KEY_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_SECRET_PATTERNS = tuple(
    re.compile(pattern, re.IGNORECASE) for pattern in DEFAULT_REDACT_KEY_PATTERNS
)
_TRUE_STRINGS = frozenset({"true", "1", "yes", "on"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "off"})
_DATE_ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ConfigError(ValueError):
    """Invalid configuration schema, key, or value."""


class ConfigRegistrationError(ConfigError):
    """Conflicting or invalid configuration registration on a Pipeline."""


class UnknownConfigKeyError(ConfigError):
    """Unknown config key, step, or broadcast key with no declaring step."""


class MissingRequiredConfigError(ConfigError):
    """A required ConfigField resolved to an empty value."""


def _contains_secret_pattern(key: str) -> bool:
    return any(pattern.search(key) for pattern in _SECRET_PATTERNS)


def _validate_config_key(key: str, *, what: str) -> None:
    if not isinstance(key, str) or not _CONFIG_KEY_RE.match(key):
        raise ConfigError(f"{what} name {key!r} must match ^[a-z][a-z0-9_]*$")
    if _contains_secret_pattern(key):
        raise ConfigError(
            f"{what} key {key!r} looks like a secret; secrets stay in environment variables"
        )


def _clock_date(clock: Any | None) -> date:
    if clock is not None and callable(getattr(clock, "utcnow", None)):
        return cast(date, clock.utcnow().date())
    return datetime.now(UTC).date()


def _resolve_today(clock: Any | None) -> str:
    return str(_clock_date(clock).isoformat())


def _resolve_start_of_year(clock: Any | None) -> str:
    return date(_clock_date(clock).year, 1, 1).isoformat()


def coerce_config_value(
    field_spec: ConfigField,
    value: Any,
    *,
    clock: Any | None = None,
    resolve_today: bool = True,
) -> Any:
    """Coerce and validate one value for ``field_spec`` uniformly across all tiers."""
    if value is None:
        return None
    kind = field_spec.type
    if (
        kind in ("int", "float", "date")
        and isinstance(value, str)
        and not value.strip()
        and not field_spec.required
    ):
        return None
    if kind == "str":
        if not isinstance(value, str):
            raise ConfigError(f"config {field_spec.name!r} wants str, got {value!r}")
        cleaned = value.strip()
        if cleaned == "" and field_spec.default is None and not field_spec.required:
            return None
        return cleaned
    if kind == "int":
        if isinstance(value, (bool, float)):
            raise ConfigError(f"config {field_spec.name!r} wants int, got {value!r}")
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            text = value.strip()
            try:
                return int(text, 10)
            except ValueError:
                raise ConfigError(f"config {field_spec.name!r} wants int, got {value!r}") from None
        raise ConfigError(f"config {field_spec.name!r} wants int, got {value!r}")
    if kind == "float":
        if isinstance(value, bool):
            raise ConfigError(f"config {field_spec.name!r} wants float, got {value!r}")
        if isinstance(value, (int, float)):
            parsed = float(value)
        elif isinstance(value, str):
            try:
                parsed = float(value.strip())
            except ValueError:
                raise ConfigError(
                    f"config {field_spec.name!r} wants float, got {value!r}"
                ) from None
        else:
            raise ConfigError(f"config {field_spec.name!r} wants float, got {value!r}")
        if not math.isfinite(parsed):
            raise ConfigError(f"config {field_spec.name!r} wants finite float")
        return parsed
    if kind == "bool":
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in _TRUE_STRINGS:
                return True
            if lowered in _FALSE_STRINGS:
                return False
        raise ConfigError(f"config {field_spec.name!r} wants bool, got {value!r}")
    if kind == "date":
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, str):
            text = value.strip()
            lowered = text.lower()
            if lowered == "today":
                return _resolve_today(clock) if resolve_today else "today"
            if lowered == "start_of_year":
                return _resolve_start_of_year(clock) if resolve_today else "start_of_year"
            if _DATE_ISO_RE.match(text):
                try:
                    return date.fromisoformat(text).isoformat()
                except ValueError:
                    pass
            try:
                return datetime.strptime(text, "%d/%m/%Y").date().isoformat()
            except ValueError:
                pass
        raise ConfigError(
            f"config {field_spec.name!r} wants ISO YYYY-MM-DD date, DD/MM/YYYY,"
            f" 'today', or 'start_of_year', got {value!r}"
        )
    if kind == "str_list":
        if isinstance(value, str):
            items = tuple(part.strip() for part in value.split(",") if part.strip())
        elif isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
            if any(not isinstance(item, str) for item in value):
                raise ConfigError(f"config {field_spec.name!r} wants str_list of strings")
            items = tuple(item.strip() for item in value if item.strip())
        else:
            raise ConfigError(f"config {field_spec.name!r} wants str_list, got {value!r}")
        return items
    raise ConfigError(f"unknown config field type {kind!r}")


def _check_choices(field_spec: ConfigField, value: Any) -> None:
    if value is None or field_spec.choices is None:
        return
    if not any(value == choice for choice in field_spec.choices):
        raise ConfigError(
            f"config {field_spec.name!r} value {value!r} is not one of {list(field_spec.choices)}"
        )


def resolve_config_value(
    field_spec: ConfigField,
    value: Any,
    *,
    clock: Any | None = None,
) -> Any:
    """Coerce a runtime value and enforce choices."""
    coerced = coerce_config_value(field_spec, value, clock=clock, resolve_today=True)
    _check_choices(field_spec, coerced)
    return coerced


@dataclass(frozen=True)
class ConfigField:
    """Schema & default for one operator-configurable runtime option owned by a Step."""

    name: str
    type: ConfigType
    default: Any = None
    required: bool = False
    choices: tuple[Any, ...] | None = None
    description: str = ""

    def __post_init__(self) -> None:
        _validate_config_key(self.name, what="config field")
        if self.type not in CONFIG_TYPES:
            raise ConfigError(
                f"config field {self.name!r} has unknown type {self.type!r}"
                f" (expected one of {list(CONFIG_TYPES)})"
            )
        if not isinstance(self.required, bool):
            raise ConfigError(f"config field {self.name!r} required must be a bool")
        if self.choices is not None:
            if not isinstance(self.choices, tuple):
                raise ConfigError(f"config field {self.name!r} choices must be a tuple")
            if not self.choices:
                raise ConfigError(f"config field {self.name!r} choices must not be empty")
        if self.default is not None:
            probe = coerce_config_value(self, self.default, resolve_today=False)
            if self.choices is not None and not _choice_matches(probe, self.choices):
                raise ConfigError(
                    f"config field {self.name!r} default {self.default!r} is not in choices"
                )


def _choice_matches(value: Any, choices: Sequence[Any]) -> bool:
    return any(value == choice for choice in choices)


ConfigSpec = Mapping[str, ConfigField]


def _canonical_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _canonical_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical_value(item) for item in value]
    if isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, datetime):
        return value.isoformat()
    return value


class StepConfig(Mapping[str, Any]):
    """Immutable, type-validated config mapping injected into ``step.fn(..., config=...)``."""

    def __init__(
        self,
        step_name: str | Mapping[str, Any],
        values: Mapping[str, Any] | None = None,
        *,
        schema: Mapping[str, ConfigField] | None = None,
    ) -> None:
        if isinstance(step_name, Mapping):
            if values is not None:
                raise TypeError("StepConfig accepts either (values) or (step_name, values)")
            self._step_name = ""
            source: Mapping[str, Any] = step_name
        else:
            self._step_name = step_name
            source = values or {}
        self._values: dict[str, Any] = dict(source)
        self._schema: dict[str, ConfigField] = dict(schema or {})

    @property
    def step_name(self) -> str:
        """Owning step name (blank when constructed standalone)."""
        return self._step_name

    @property
    def schema(self) -> Mapping[str, ConfigField]:
        """Field schema associated with this resolved config (read-only snapshot)."""
        return MappingProxyType(self._schema)

    def __getitem__(self, key: str) -> Any:
        return self._values[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __repr__(self) -> str:
        return f"StepConfig({self._step_name!r}, {self._values!r})"

    def require(self, key: str) -> Any:
        """Return a non-empty value for ``key`` or raise naming step and key."""
        value = self._values.get(key)
        if key not in self._values or value is None or value == "" or value == ():
            owner = self._step_name or "<standalone>"
            raise ValueError(f"step {owner!r} requires config key {key!r}")
        return value

    def digest(self) -> str:
        """Canonical SHA-256 hex digest of resolved key-value pairs."""
        payload = json.dumps(
            _canonical_value(self._values),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _freeze_rule_value(value: Any, *, where: str) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ConfigError(f"SiteConfig {where} contains non-finite float")
        return value
    if isinstance(value, tuple):
        return tuple(_freeze_rule_value(item, where=where) for item in value)
    if isinstance(value, Mapping):
        frozen: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ConfigError(f"SiteConfig {where} mapping keys must be strings")
            frozen[key] = _freeze_rule_value(item, where=f"{where}.{key}")
        return MappingProxyType(frozen)
    raise ConfigError(
        f"SiteConfig {where} value {type(value).__name__} is not an immutable JSON-compatible value"
    )


def _unfreeze_rule_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _unfreeze_rule_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_unfreeze_rule_value(item) for item in value]
    return value


@dataclass(frozen=True)
class SiteConfig:
    """Immutable sitewide identity & hard domain rules shared via Git."""

    org_name: str
    client_repo: str
    eco_pipeline_repo: str = "uncountableuk/eco_pipeline"
    pipeline_title: str = ""
    logo_path: Path | None = None
    primary_color: str | None = None
    accent_color: str | None = None
    rules: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.org_name, str) or not self.org_name.strip():
            raise ConfigError("SiteConfig org_name must be non-empty")
        if not isinstance(self.client_repo, str) or not _REPO_SLUG_RE.match(self.client_repo):
            raise ConfigError(f"SiteConfig client_repo {self.client_repo!r} must match owner/repo")
        if not isinstance(self.eco_pipeline_repo, str) or not _REPO_SLUG_RE.match(
            self.eco_pipeline_repo
        ):
            raise ConfigError(
                f"SiteConfig eco_pipeline_repo {self.eco_pipeline_repo!r} must match owner/repo"
            )
        if not isinstance(self.rules, Mapping):
            raise ConfigError("SiteConfig rules must be a mapping")
        frozen_rules: dict[str, Any] = {}
        for key, value in self.rules.items():
            if not isinstance(key, str) or not _CONFIG_KEY_RE.match(key):
                raise ConfigError(f"SiteConfig rule key {key!r} must match ^[a-z][a-z0-9_]*$")
            if _contains_secret_pattern(key):
                raise ConfigError(
                    f"SiteConfig rule key {key!r} looks like a secret; keep secrets in env vars"
                )
            frozen_rules[key] = _freeze_rule_value(value, where=f"rules.{key}")
        object.__setattr__(self, "rules", MappingProxyType(frozen_rules))
        if self.logo_path is not None and not isinstance(self.logo_path, Path):
            object.__setattr__(self, "logo_path", Path(self.logo_path))
        if not self.pipeline_title:
            object.__setattr__(self, "pipeline_title", f"{self.org_name} Data Pipeline")

    def digest(self) -> str:
        """SHA-256 over identity fields, canonical rules JSON, and logo_path bytes."""
        logo_hash: str | None = None
        if self.logo_path is not None:
            logo_hash = hashlib.sha256(self.logo_path.read_bytes()).hexdigest()
        payload = {
            "org_name": self.org_name,
            "client_repo": self.client_repo,
            "eco_pipeline_repo": self.eco_pipeline_repo,
            "pipeline_title": self.pipeline_title,
            "logo_path": str(self.logo_path) if self.logo_path is not None else None,
            "logo_sha256": logo_hash,
            "primary_color": self.primary_color,
            "accent_color": self.accent_color,
            "rules": _unfreeze_rule_value(self.rules),
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


_CONFIG_DDL = """
CREATE TABLE IF NOT EXISTS step_config_values (
    step_name   TEXT NOT NULL,
    config_key  TEXT NOT NULL,
    value_json  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (step_name, config_key)
);
"""


class ConfigStore:
    """Per-machine SQLite config overrides (dev-isolated, never synced)."""

    def __init__(self, data_root: str | Path, *, dev_mode: bool = False) -> None:
        self.data_root = Path(data_root)
        self.dev_mode = bool(dev_mode)
        filename = "pipeline_config.dev.sqlite" if self.dev_mode else "pipeline_config.sqlite"
        self.path = self.data_root / "config" / filename
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(_CONFIG_DDL)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path))
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def raw_values(self) -> dict[tuple[str, str], Any]:
        """All persisted values keyed by ``(step_name, config_key)``."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT step_name, config_key, value_json FROM step_config_values"
            ).fetchall()
        values: dict[tuple[str, str], Any] = {}
        for step_name, config_key, value_json in rows:
            try:
                values[(step_name, config_key)] = json.loads(value_json)
            except ValueError:
                values[(step_name, config_key)] = value_json
        return values

    def set_value(self, step_name: str, config_key: str, value: Any, *, updated_at: str) -> None:
        """Upsert one persisted value atomically."""
        encoded = json.dumps(_canonical_value(value), ensure_ascii=False)
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO step_config_values (step_name, config_key, value_json, updated_at)"
                " VALUES (?, ?, ?, ?)"
                " ON CONFLICT (step_name, config_key) DO UPDATE SET"
                " value_json = excluded.value_json, updated_at = excluded.updated_at",
                (step_name, config_key, encoded, updated_at),
            )
            conn.commit()

    def set_values(self, updates: Mapping[tuple[str, str], Any], *, updated_at: str) -> None:
        """Upsert a batch of persisted values in one transaction."""
        if not updates:
            return
        with self._connect() as conn:
            for (step_name, config_key), value in updates.items():
                encoded = json.dumps(_canonical_value(value), ensure_ascii=False)
                conn.execute(
                    "INSERT INTO step_config_values (step_name, config_key, value_json, updated_at)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT (step_name, config_key) DO UPDATE SET"
                    " value_json = excluded.value_json, updated_at = excluded.updated_at",
                    (step_name, config_key, encoded, updated_at),
                )
            conn.commit()

    def delete_keys(self, keys: Sequence[tuple[str, str]]) -> int:
        """Delete exact ``(step_name, config_key)`` rows; return count removed."""
        if not keys:
            return 0
        with self._connect() as conn:
            before = conn.total_changes
            conn.executemany(
                "DELETE FROM step_config_values WHERE step_name = ? AND config_key = ?",
                list(keys),
            )
            conn.commit()
            return int(conn.total_changes - before)

    def clear(self) -> int:
        """Delete every persisted row (including stale rows); return count removed."""
        with self._connect() as conn:
            before = conn.total_changes
            conn.execute("DELETE FROM step_config_values")
            conn.commit()
            return int(conn.total_changes - before)


def ensure_config_field_compatible(existing: ConfigField, incoming: ConfigField) -> None:
    """Fail when two steps declare the same global config key incompatibly."""
    if existing.type != incoming.type:
        raise ConfigRegistrationError(
            f"config key {existing.name!r} declared with conflicting types:"
            f" {existing.type!r} vs {incoming.type!r}"
        )
    if (
        existing.choices is not None
        and incoming.choices is not None
        and tuple(existing.choices) != tuple(incoming.choices)
    ):
        raise ConfigRegistrationError(
            f"config key {existing.name!r} declared with conflicting choices:"
            f" {existing.choices!r} vs {incoming.choices!r}"
        )


__all__ = [
    "CONFIG_TYPES",
    "ConfigError",
    "ConfigField",
    "ConfigRegistrationError",
    "ConfigSpec",
    "ConfigStore",
    "ConfigType",
    "MissingRequiredConfigError",
    "SiteConfig",
    "StepConfig",
    "UnknownConfigKeyError",
    "coerce_config_value",
    "ensure_config_field_compatible",
    "resolve_config_value",
]
