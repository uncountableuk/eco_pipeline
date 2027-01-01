"""Engine dashboard: multi-pipeline registry, server, tabs and UIBlocks."""

from __future__ import annotations

from eco_pipeline.dashboard.blocks import (
    ActionForm,
    ActionOutcome,
    Callout,
    CopyableText,
    DashboardTab,
    DataTable,
    DownloadItem,
    ExternalLinkBar,
    FileDownloadList,
    ImageCard,
    ImageGallery,
    MarkdownBlock,
    Metric,
    MetricGrid,
    RawHTML,
    Section,
    UIBlock,
    WorkflowActionBar,
    WorkflowShortcut,
)
from eco_pipeline.dashboard.context import DashboardContext
from eco_pipeline.dashboard.registry import (
    DEFAULT_PIPELINE_ID,
    PIPELINE_ID_RE,
    DashboardApp,
    PipelineConstructionError,
    PipelineRegistration,
    validate_pipeline_id,
)

__all__ = [
    "DEFAULT_PIPELINE_ID",
    "PIPELINE_ID_RE",
    "ActionForm",
    "ActionOutcome",
    "Callout",
    "CopyableText",
    "DashboardApp",
    "DashboardContext",
    "DashboardTab",
    "DataTable",
    "DownloadItem",
    "ExternalLinkBar",
    "FileDownloadList",
    "ImageCard",
    "ImageGallery",
    "MarkdownBlock",
    "Metric",
    "MetricGrid",
    "PipelineConstructionError",
    "PipelineRegistration",
    "RawHTML",
    "Section",
    "UIBlock",
    "WorkflowActionBar",
    "WorkflowShortcut",
    "validate_pipeline_id",
]
