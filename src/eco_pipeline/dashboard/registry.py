"""Explicit multi-pipeline dashboard application registry.

A ``DashboardApp`` is a declarative collection of ``PipelineRegistration``
entries. Pipelines are constructed lazily and cached per
``(pipeline_id, dev_mode)``; factory failures surface clearly for the
affected pipeline without breaking unrelated registrations.
"""

from __future__ import annotations

import inspect
import re
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from eco_pipeline.pipeline import Pipeline

PIPELINE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
DEFAULT_PIPELINE_ID = "default"


class PipelineConstructionError(RuntimeError):
    """Raised when a registered pipeline factory fails or returns a bad object."""


def validate_pipeline_id(pipeline_id: str) -> str:
    """Validate the stable URL slug used for pipeline routing/persistence."""
    if not isinstance(pipeline_id, str) or not PIPELINE_ID_RE.match(pipeline_id):
        raise ValueError(f"invalid pipeline_id {pipeline_id!r}: must match ^[a-z0-9][a-z0-9_-]*$")
    return pipeline_id


@dataclass(frozen=True)
class PipelineRegistration:
    """One pipeline entry in a ``DashboardApp`` registry."""

    pipeline_id: str
    title: str
    factory: Callable[..., Any]
    default: bool = False
    order: int = 0

    def __post_init__(self) -> None:
        validate_pipeline_id(self.pipeline_id)
        if not isinstance(self.title, str) or not self.title.strip():
            raise ValueError("PipelineRegistration title must be non-empty")
        if not callable(self.factory):
            raise ValueError("PipelineRegistration factory must be callable")
        if not isinstance(self.default, bool):
            raise ValueError("PipelineRegistration default must be a bool")
        if isinstance(self.order, bool) or not isinstance(self.order, int):
            raise ValueError("PipelineRegistration order must be an int")


def call_factory(factory: Callable[..., Any], data_root: str | Path, dev_mode: bool) -> Any:
    """Invoke an app/pipeline factory using the CLI signature-probing convention."""
    try:
        signature = inspect.signature(factory)
    except (TypeError, ValueError):
        signature = None
    if signature is not None:
        params = signature.parameters
        accepts_kwargs = any(
            param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()
        )
        kwargs: dict[str, Any] = {}
        if "data_root" in params or accepts_kwargs:
            kwargs["data_root"] = data_root
        if "dev_mode" in params or accepts_kwargs:
            kwargs["dev_mode"] = dev_mode
        if kwargs:
            return factory(**kwargs)
    return factory(data_root, dev_mode)


class DashboardApp:
    """Registry of explicitly registered pipelines served by one dashboard process."""

    def __init__(
        self,
        data_root: str | Path | None = None,
        *,
        dev_mode: bool = False,
    ) -> None:
        self.data_root: Path | None = Path(data_root) if data_root is not None else None
        self.default_dev_mode = bool(dev_mode)
        self._registrations: dict[str, PipelineRegistration] = {}
        self._insertion: dict[str, int] = {}
        self._default_id: str | None = None
        self._cache: dict[tuple[str, bool], Pipeline] = {}
        self._legacy_ids: set[str] = set()
        self._lock = threading.RLock()

    def bind_cli_context(self, data_root: str | Path, dev_mode: bool) -> DashboardApp:
        """Fill/override the context the CLI launched this app with."""
        if self.data_root is None:
            self.data_root = Path(data_root)
        self.default_dev_mode = bool(dev_mode)
        return self

    def register(self, registration: PipelineRegistration) -> None:
        """Register one pipeline; duplicate ids and multiple defaults fail fast."""
        if not isinstance(registration, PipelineRegistration):
            raise TypeError("register expects a PipelineRegistration")
        with self._lock:
            if registration.pipeline_id in self._registrations:
                raise ValueError(f"duplicate pipeline_id {registration.pipeline_id!r}")
            if registration.default and self._default_id is not None:
                raise ValueError(
                    f"multiple default pipelines: {self._default_id!r} and"
                    f" {registration.pipeline_id!r}"
                )
            self._registrations[registration.pipeline_id] = registration
            self._insertion[registration.pipeline_id] = len(self._insertion)
            if registration.default:
                self._default_id = registration.pipeline_id

    def _ordered(self) -> list[PipelineRegistration]:
        ids = sorted(
            self._registrations,
            key=lambda pid: (
                self._registrations[pid].order,
                self._insertion[pid],
            ),
        )
        return [self._registrations[pid] for pid in ids]

    @property
    def pipelines(self) -> tuple[PipelineRegistration, ...]:
        """Registered pipelines in switcher order (order, then registration order)."""
        with self._lock:
            return tuple(self._ordered())

    def get(self, pipeline_id: str) -> PipelineRegistration:
        """Lookup one registration by id (raises KeyError on unknown id)."""
        with self._lock:
            try:
                return self._registrations[pipeline_id]
            except KeyError:
                known = ", ".join(reg.pipeline_id for reg in self._ordered()) or "<none>"
                raise KeyError(
                    f"unknown pipeline_id {pipeline_id!r}: registered: {known}"
                ) from None

    @property
    def default_pipeline(self) -> PipelineRegistration:
        """Explicitly defaulted pipeline, or the first registered pipeline."""
        with self._lock:
            if not self._registrations:
                raise ValueError("DashboardApp has no registered pipelines")
            if self._default_id is not None:
                return self._registrations[self._default_id]
            return self._ordered()[0]

    def register_legacy_factory(
        self,
        factory: Callable[..., Any],
        *,
        title: str,
    ) -> PipelineRegistration:
        """Register a legacy single-``Pipeline`` factory as id ``default``."""
        registration = PipelineRegistration(
            pipeline_id=DEFAULT_PIPELINE_ID,
            title=title,
            factory=factory,
            default=True,
        )
        with self._lock:
            self._legacy_ids.add(DEFAULT_PIPELINE_ID)
        self.register(registration)
        return registration

    def _is_legacy(self, pipeline_id: str) -> bool:
        return pipeline_id in self._legacy_ids

    def resolve_pipeline(
        self,
        pipeline_id: str,
        *,
        dev_mode: bool | None = None,
        data_root: str | Path | None = None,
    ) -> Pipeline:
        """Build/cache the ``Pipeline`` instance for ``(pipeline_id, dev_mode)``."""
        registration = self.get(pipeline_id)
        effective_dev = self.default_dev_mode if dev_mode is None else bool(dev_mode)
        effective_root = Path(data_root) if data_root is not None else self.data_root
        if effective_root is None:
            raise PipelineConstructionError(
                f"pipeline {pipeline_id!r}: no data_root configured for DashboardApp"
            )
        key = (pipeline_id, effective_dev)
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None:
                return cached
            try:
                built = call_factory(registration.factory, effective_root, effective_dev)
            except Exception as exc:
                raise PipelineConstructionError(
                    f"failed to construct pipeline {pipeline_id!r}: {exc}"
                ) from exc
            if not isinstance(built, Pipeline):
                raise PipelineConstructionError(
                    f"pipeline factory for {pipeline_id!r} returned"
                    f" {type(built).__name__}, expected Pipeline"
                )
            if built.pipeline_id is None:
                if not self._is_legacy(pipeline_id):
                    built._apply_pipeline_id(pipeline_id)
            elif built.pipeline_id != pipeline_id:
                raise PipelineConstructionError(
                    f"pipeline identity mismatch: factory for {pipeline_id!r} built"
                    f" pipeline_id={built.pipeline_id!r}"
                )
            self._cache[key] = built
            return built

    def clear_cache(self) -> None:
        """Drop cached pipeline instances (test/teardown helper)."""
        with self._lock:
            self._cache.clear()


def wrap_result_as_app(
    result: Any,
    factory: Callable[..., Any],
    data_root: str | Path,
    dev_mode: bool,
) -> DashboardApp:
    """Normalise a loaded app factory result into a ``DashboardApp``."""
    if isinstance(result, DashboardApp):
        return result.bind_cli_context(data_root, dev_mode)
    if isinstance(result, Pipeline):
        site = result.site_config
        title = site.pipeline_title or site.org_name
        app = DashboardApp(data_root, dev_mode=dev_mode)
        app.register_legacy_factory(factory, title=title)
        if result.pipeline_id is None or result.pipeline_id == DEFAULT_PIPELINE_ID:
            app._cache[(DEFAULT_PIPELINE_ID, bool(dev_mode))] = result
        else:
            raise PipelineConstructionError(
                "legacy --app factory returned a Pipeline with pipeline_id"
                f" {result.pipeline_id!r}; expected None or 'default'"
            )
        return app
    raise TypeError(
        f"--app factory must return Pipeline or DashboardApp, got {type(result).__name__}"
    )


def load_dashboard_app(
    factory: Callable[..., Any],
    data_root: str | Path,
    dev_mode: bool,
) -> DashboardApp:
    """Load a dashboard app factory and normalise legacy single-pipeline results."""
    result = call_factory(factory, data_root, dev_mode)
    return wrap_result_as_app(result, factory, data_root, dev_mode)


def select_pipeline_id(app: DashboardApp, requested: str | None) -> str:
    """Resolve the CLI ``--pipeline`` selector with single-pipeline convenience."""
    registrations = app.pipelines
    if not registrations:
        raise ValueError("DashboardApp has no registered pipelines")
    if requested is not None:
        try:
            app.get(requested)
        except KeyError as exc:
            raise ValueError(str(exc)) from None
        return requested
    if len(registrations) == 1:
        return registrations[0].pipeline_id
    ids = ", ".join(reg.pipeline_id for reg in registrations)
    raise ValueError(f"--pipeline is required when --app registers multiple pipelines: {ids}")


__all__ = [
    "DEFAULT_PIPELINE_ID",
    "PIPELINE_ID_RE",
    "DashboardApp",
    "PipelineConstructionError",
    "PipelineRegistration",
    "call_factory",
    "load_dashboard_app",
    "select_pipeline_id",
    "validate_pipeline_id",
    "wrap_result_as_app",
]
