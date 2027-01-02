"""Declarative dashboard tab API and frozen UIBlock kit."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from eco_pipeline.config import ConfigField

if TYPE_CHECKING:
    from eco_pipeline.dashboard.context import DashboardContext

RenderFn = Callable[["DashboardContext"], Sequence["UIBlock"]]
ImageProvider = Callable[["DashboardContext"], bytes]
ActionHandler = Callable[["DashboardContext", Mapping[str, Any]], "ActionOutcome"]

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_VALID_TONES = frozenset({"neutral", "ok", "warn", "error"})
_VALID_CALL_OUT_KINDS = frozenset({"info", "ok", "warn", "error"})
_VALID_STYLES = frozenset({"primary", "secondary"})


class UIBlock:
    """Marker base class for declarative custom-tab blocks."""


@dataclass(frozen=True)
class DownloadItem:
    """One traversal-safe downloadable file entry."""

    asset_id: str
    rel_path: str
    label: str = ""
    description: str = ""


@dataclass(frozen=True)
class ActionOutcome:
    """Optional response payload for a custom ActionForm submission."""

    blocks: tuple[UIBlock, ...] = ()
    message: str = ""
    refresh: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "blocks", tuple(self.blocks))
        if not isinstance(self.message, str):
            raise ValueError("ActionOutcome message must be a string")
        if not isinstance(self.refresh, bool):
            raise ValueError("ActionOutcome refresh must be a bool")


@dataclass(frozen=True)
class DashboardTab:
    """Declarative client tab registered via ``pipe.register_dashboard_tab(...)``."""

    tab_id: str
    title: str
    render_fn: RenderFn
    image_providers: Mapping[str, ImageProvider] = field(default_factory=dict)
    action_handlers: Mapping[str, ActionHandler] = field(default_factory=dict)
    default: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.tab_id, str) or not _SLUG_RE.match(self.tab_id):
            raise ValueError(
                f"invalid dashboard tab_id {self.tab_id!r}: must match ^[a-z0-9][a-z0-9_-]*$"
            )
        if not isinstance(self.title, str) or not self.title.strip():
            raise ValueError("DashboardTab title must be non-empty")
        if not callable(self.render_fn):
            raise ValueError("DashboardTab render_fn must be callable")
        if not isinstance(self.image_providers, Mapping):
            raise ValueError("DashboardTab image_providers must be a mapping")
        if not isinstance(self.action_handlers, Mapping):
            raise ValueError("DashboardTab action_handlers must be a mapping")
        if not all(callable(provider) for provider in self.image_providers.values()):
            raise ValueError("DashboardTab image providers must be callable")
        if not all(callable(handler) for handler in self.action_handlers.values()):
            raise ValueError("DashboardTab action handlers must be callable")
        if not isinstance(self.default, bool):
            raise ValueError("DashboardTab default must be a bool")


@dataclass(frozen=True)
class WorkflowShortcut:
    """One preset workflow-run button in a ``WorkflowActionBar``."""

    workflow: str
    label: str
    overrides: Mapping[str, Any] = field(default_factory=dict)
    style: str = "primary"

    def __post_init__(self) -> None:
        if not isinstance(self.workflow, str) or not self.workflow:
            raise ValueError("WorkflowShortcut workflow must be non-empty")
        if not isinstance(self.label, str) or not self.label:
            raise ValueError("WorkflowShortcut label must be non-empty")
        if self.style not in _VALID_STYLES:
            raise ValueError(f"WorkflowShortcut style must be one of {sorted(_VALID_STYLES)}")
        if not isinstance(self.overrides, Mapping):
            raise ValueError("WorkflowShortcut overrides must be a mapping")


@dataclass(frozen=True)
class WorkflowActionBar(UIBlock):
    """Row of one-click workflow shortcut buttons."""

    shortcuts: Sequence[WorkflowShortcut] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "shortcuts", tuple(self.shortcuts))


@dataclass(frozen=True)
class Metric:
    """One headline KPI stat."""

    label: str
    value: str
    subtitle: str = ""
    tone: str = "neutral"

    def __post_init__(self) -> None:
        if self.tone not in _VALID_TONES:
            raise ValueError(f"Metric tone must be one of {sorted(_VALID_TONES)}")


@dataclass(frozen=True)
class MetricGrid(UIBlock):
    """Responsive grid of ``Metric`` cards."""

    metrics: Sequence[Metric] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "metrics", tuple(self.metrics))


@dataclass(frozen=True)
class ImageCard:
    """One image reference backed by a registered image provider."""

    image_id: str
    title: str
    caption: str = ""
    alt: str = ""
    full_width: bool = False


@dataclass(frozen=True)
class ImageGallery(UIBlock):
    """Responsive gallery of chart/image cards."""

    cards: Sequence[ImageCard] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "cards", tuple(self.cards))


@dataclass(frozen=True)
class MarkdownBlock(UIBlock):
    """GFM Markdown + fenced Mermaid block."""

    markdown: str


@dataclass(frozen=True)
class DataTable(UIBlock):
    """Styled HTML table built from explicit columns and sequence or mapping rows."""

    columns: Sequence[str]
    rows: Sequence[Sequence[Any] | Mapping[str, Any]]
    empty_message: str = "No records."

    def __post_init__(self) -> None:
        columns = tuple(self.columns)
        object.__setattr__(self, "columns", columns)
        normalised: list[tuple[Any, ...]] = []
        for row in self.rows:
            if isinstance(row, Mapping):
                normalised.append(tuple(row.get(column) for column in columns))
            else:
                normalised.append(tuple(row))
        object.__setattr__(self, "rows", tuple(normalised))


@dataclass(frozen=True)
class CopyableText(UIBlock):
    """Monospace preformatted box with a Copy-to-Clipboard button."""

    label: str
    text: str


@dataclass(frozen=True)
class FileDownloadList(UIBlock):
    """Featured download cards for output files."""

    files: Sequence[DownloadItem] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "files", tuple(self.files))


@dataclass(frozen=True)
class ExternalLinkBar(UIBlock):
    """Pill links opening external resources in a new tab."""

    links: Sequence[tuple[str, str]] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "links", tuple((str(url), str(label)) for url, label in self.links)
        )


@dataclass(frozen=True)
class Callout(UIBlock):
    """Status/alert banner."""

    kind: str
    title: str
    body: str = ""

    def __post_init__(self) -> None:
        if self.kind not in _VALID_CALL_OUT_KINDS:
            raise ValueError(f"Callout kind must be one of {sorted(_VALID_CALL_OUT_KINDS)}")


@dataclass(frozen=True)
class ActionForm(UIBlock):
    """Declarative custom form built from ConfigFields."""

    action_id: str
    title: str
    fields: Sequence[ConfigField] = ()
    submit_label: str = "Submit"
    require_lock: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.action_id, str) or not _SLUG_RE.match(self.action_id):
            raise ValueError(
                f"invalid action_id {self.action_id!r}: must match ^[a-z0-9][a-z0-9_-]*$"
            )
        if not isinstance(self.title, str) or not self.title.strip():
            raise ValueError("ActionForm title must be non-empty")
        object.__setattr__(self, "fields", tuple(self.fields))
        if not isinstance(self.require_lock, bool):
            raise ValueError("ActionForm require_lock must be a bool")


@dataclass(frozen=True)
class FilterBar(UIBlock):
    """Read-only GET filter form for custom tabs (ConfigField inputs)."""

    fields: Sequence[ConfigField] = ()
    title: str = ""
    submit_label: str = "Apply"

    def __post_init__(self) -> None:
        object.__setattr__(self, "fields", tuple(self.fields))
        if not isinstance(self.title, str):
            raise ValueError("FilterBar title must be a string")
        if not isinstance(self.submit_label, str) or not self.submit_label.strip():
            raise ValueError("FilterBar submit_label must be non-empty")


@dataclass(frozen=True)
class Section(UIBlock):
    """Collapsible or titled grouping container holding child blocks."""

    title: str
    blocks: Sequence[UIBlock] = ()
    collapsible: bool = False
    open_by_default: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "blocks", tuple(self.blocks))


@dataclass(frozen=True)
class RawHTML(UIBlock):
    """Explicit escape hatch for trusted custom SVG/HTML widgets."""

    html: str


__all__ = [
    "ActionForm",
    "ActionHandler",
    "ActionOutcome",
    "Callout",
    "CopyableText",
    "DashboardTab",
    "DataTable",
    "DownloadItem",
    "ExternalLinkBar",
    "FileDownloadList",
    "FilterBar",
    "ImageCard",
    "ImageGallery",
    "ImageProvider",
    "MarkdownBlock",
    "Metric",
    "MetricGrid",
    "RawHTML",
    "RenderFn",
    "Section",
    "UIBlock",
    "WorkflowActionBar",
    "WorkflowShortcut",
]
