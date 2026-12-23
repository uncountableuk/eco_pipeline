"""Deterministic Markdown + Mermaid topology introspection."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from eco_pipeline.steps import Step

_SAFE_ID_RE = re.compile(r"[^A-Za-z0-9_]")


def _mermaid_id(raw: str) -> str:
    cleaned = _SAFE_ID_RE.sub("_", raw)
    if not cleaned or cleaned[0].isdigit():
        cleaned = "n_" + cleaned
    return cleaned


def _escape_cell(text: Any) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def _asset_id(asset: Any) -> str:
    value = getattr(asset, "asset_id", None)
    return str(value) if value is not None else repr(asset)


def _asset_label(asset: Any) -> str:
    value = getattr(asset, "label", None)
    return str(value) if value is not None else _asset_id(asset)


def _asset_kind(asset: Any) -> str:
    value = getattr(asset, "kind", None)
    return str(value) if value is not None else type(asset).__name__


def _asset_description(asset: Any, *, dev_mode: bool) -> str:
    method = getattr(asset, "describe_markdown", None)
    if callable(method):
        try:
            return str(method(dev_mode=dev_mode))
        except TypeError:
            return str(method())
    return "\n".join(
        [
            f"### {_asset_label(asset)}",
            "",
            f"- **Asset ID:** `{_asset_id(asset)}`",
            f"- **Kind:** `{_asset_kind(asset)}`",
        ]
    )


def _code_default(field_spec: Any) -> str:
    if field_spec.default is None:
        return "None"
    if isinstance(field_spec.default, tuple):
        return ", ".join(str(item) for item in field_spec.default)
    return str(field_spec.default)


def describe_step(step: Step) -> str:
    """Markdown summary of a step's assets and config schema."""
    lines = [f"### Step: `{step.name}`", ""]
    if step.description:
        lines.extend([step.description, ""])
    lines.append("**Inputs**")
    lines.append("")
    if step.inputs:
        for name, asset in step.inputs.items():
            lines.append(f"- `{name}`: `{_asset_id(asset)}` ({_asset_kind(asset)})")
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("**Outputs**")
    lines.append("")
    if step.outputs:
        for name, asset in step.outputs.items():
            lines.append(f"- `{name}`: `{_asset_id(asset)}` ({_asset_kind(asset)})")
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("**Configuration**")
    lines.append("")
    if step.config:
        lines.extend(
            [
                "| Key | Type | Default | Choices | Description |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for key, field_spec in step.config.items():
            display_key = f"{key} *" if field_spec.required else key
            choices = ", ".join(str(choice) for choice in field_spec.choices or ())
            lines.append(
                f"| {_escape_cell(display_key)} | {field_spec.type} |"
                f" {_escape_cell(_code_default(field_spec))} |"
                f" {_escape_cell(choices)} | {_escape_cell(field_spec.description)} |"
            )
    else:
        lines.append("_No config fields._")
    return "\n".join(lines)


def describe_database(database: Any, *, dev_mode: bool = False) -> str:
    lines = [
        f"### Database: `{getattr(database, 'name', '')}`",
        "",
        f"- **Database ID:** `{getattr(database, 'db_id', '')}`",
        f"- **Publish to GitHub:** `{getattr(database, 'publish_to_github', False)}`",
        "",
    ]
    tablesets = getattr(database, "tablesets", {})
    for tableset in tablesets.values():
        lines.append(tableset.describe_markdown(dev_mode=dev_mode))
        lines.append("")
    return "\n".join(lines).rstrip()


def _mermaid_workflow(workflow: Any, *, pipeline: Any = None, dev_mode: bool = False) -> str:
    lines = ["flowchart LR"]
    nodes: dict[str, str] = {}
    edges: list[str] = []
    subgraphs: dict[str, list[str]] = {}
    for step in workflow.steps:
        for _name, asset in step.inputs.items():
            aid = _asset_id(asset)
            mid = _mermaid_id(aid)
            nodes[mid] = _asset_label(asset)
            group = _group_label(asset, pipeline)
            subgraphs.setdefault(group, []).append(mid)
        step_id = _mermaid_id(f"step_{step.name}")
        nodes[step_id] = f"Step: {step.name}"
        subgraphs.setdefault("steps", []).append(step_id)
        for _name, asset in step.outputs.items():
            aid = _asset_id(asset)
            mid = _mermaid_id(aid)
            nodes[mid] = _asset_label(asset)
            group = _group_label(asset, pipeline)
            subgraphs.setdefault(group, []).append(mid)
    if pipeline is not None:
        for folder in getattr(pipeline, "cloud_folders", []):
            gid = _mermaid_id(f"folder_{Path(folder.local_dir).name}")
            label = f"CloudFolder: {Path(folder.local_dir).name}"
            nodes[gid] = label
            subgraphs.setdefault("folders", []).append(gid)
    for group, members in subgraphs.items():
        lines.append(f'  subgraph {_mermaid_id(group)}["{_escape_cell(group)}"]')
        for member in dict.fromkeys(members):
            lines.append(f'    {member}["{_escape_cell(nodes[member])}"]')
        lines.append("  end")
    for index, step in enumerate(workflow.steps, start=1):
        step_id = _mermaid_id(f"step_{step.name}")
        for asset in step.inputs.values():
            edges.append(f"  {_mermaid_id(_asset_id(asset))} -->|{index}. {step.name}| {step_id}")
        for asset in step.outputs.values():
            edges.append(f"  {step_id} -->|{index}. {step.name}| {_mermaid_id(_asset_id(asset))}")
    lines.extend(edges)
    return "\n".join(lines)


def _group_label(asset: Any, pipeline: Any) -> str:
    kind = _asset_kind(asset)
    if kind == "table":
        database = getattr(asset, "database", None)
        tableset = getattr(asset, "tableset", None)
        db_name = getattr(database, "name", "database")
        ts_name = getattr(tableset, "name", "tables")
        return f"Database {db_name} / TableSet {ts_name}"
    if kind in ("local_file", "local_dir"):
        folder = getattr(asset, "folder", None)
        if folder is not None:
            return f"CloudFolder {Path(folder.local_dir).name}"
        return "Local files"
    if kind == "tableset":
        database = getattr(asset, "database", None)
        return f"Database {getattr(database, 'name', 'database')}"
    return kind


def describe_workflow(
    workflow: Any,
    *,
    pipeline: Any = None,
    dev_mode: bool = False,
) -> str:
    """Markdown + Mermaid description of a Workflow."""
    from eco_pipeline.workflow import external_inputs

    lines = [f"# Workflow: `{workflow.name}`", ""]
    if workflow.description:
        lines.extend([workflow.description, ""])
    folders = getattr(pipeline, "cloud_folders", []) if pipeline is not None else []
    lines.append("## Synced CloudFolder roots")
    lines.append("")
    if folders:
        for folder in folders:
            lines.append(
                f"- `{Path(folder.local_dir).name}` -> `{folder.remote_id}`"
                f" (sync `{folder.sync_type}`)"
            )
    else:
        lines.append("_No CloudFolders registered._")
    lines.append("")
    lines.append("## External prerequisites")
    lines.append("")
    external = external_inputs(workflow)
    if external:
        for step, name, asset in external:
            lines.append(f"- `{step.name}.{name}`: `{_asset_id(asset)}`")
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("## Configuration")
    lines.append("")
    schema = workflow.config_schema()
    persisted: Mapping[tuple[str, str], Any] = {}
    if pipeline is not None and hasattr(pipeline, "_store"):
        try:
            persisted = pipeline._store().raw_values()
        except Exception:
            persisted = {}
    if schema:
        lines.extend(
            [
                "| Key | Type | Required | Code default | Persisted | Effective |"
                " Choices | Description |",
                "| --- | --- | --- | --- | --- | --- | --- | --- |",
            ]
        )
        for key, (field_spec, owners) in schema.items():
            saved_parts = []
            effective_parts = []
            for owner in owners:
                saved = persisted.get((owner, key), "<unset>")
                if saved != "<unset>":
                    saved_parts.append(f"{owner}={saved}")
                effective_parts.append(f"{owner}={_code_default(field_spec)}")
            choices = ", ".join(str(choice) for choice in field_spec.choices or ())
            lines.append(
                f"| {_escape_cell(key)} | {field_spec.type} |"
                f" {'yes *' if field_spec.required else 'no'} |"
                f" {_escape_cell(_code_default(field_spec))} |"
                f" {_escape_cell(', '.join(saved_parts) or '-')} |"
                f" {_escape_cell(', '.join(effective_parts))} |"
                f" {_escape_cell(choices)} | {_escape_cell(field_spec.description)} |"
            )
    else:
        lines.append("_No config fields._")
    lines.append("")
    lines.append("## Topology")
    lines.append("")
    lines.append("```mermaid")
    lines.append(_mermaid_workflow(workflow, pipeline=pipeline, dev_mode=dev_mode))
    lines.append("```")
    lines.append("")
    lines.append("## Steps")
    lines.append("")
    lines.extend(
        [
            "| # | Step | Inputs | Outputs | Config keys | Description |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for index, step in enumerate(workflow.steps, start=1):
        inputs = ", ".join(f"`{name}`" for name in step.inputs) or "-"
        outputs = ", ".join(f"`{name}`" for name in step.outputs) or "-"
        keys = ", ".join(f"`{key}`" for key in step.config) or "-"
        lines.append(
            f"| {index} | `{step.name}` | {inputs} | {outputs} | {keys} |"
            f" {_escape_cell(step.description)} |"
        )
    lines.append("")
    lines.append("## Asset details")
    lines.append("")
    seen: set[str] = set()
    for step in workflow.steps:
        for asset in (*step.inputs.values(), *step.outputs.values()):
            aid = _asset_id(asset)
            if aid in seen:
                continue
            seen.add(aid)
            lines.append(_asset_description(asset, dev_mode=dev_mode))
            lines.append("")
    return "\n".join(lines).rstrip()


def describe_pipeline(pipeline: Any, *, dev_mode: bool | None = None) -> str:
    """Markdown identity header, inventory, master diagram and workflow summaries."""
    effective_dev = pipeline.dev_mode if dev_mode is None else bool(dev_mode)
    site = pipeline.site_config
    lines = [f"# {site.pipeline_title}", ""]
    lines.append(f"- **Organisation:** {site.org_name}")
    lines.append(f"- **Client repo:** `{site.client_repo}`")
    lines.append(f"- **Engine repo:** `{site.eco_pipeline_repo}`")
    lines.append(f"- **Mode:** `{'dev' if effective_dev else 'prod'}`")
    lines.append("")
    lines.append("## Site rules")
    lines.append("")
    if site.rules:
        lines.extend(["| Rule | Value |", "| --- | --- |"])
        for key, value in sorted(site.rules.items()):
            lines.append(f"| `{key}` | {_escape_cell(value)} |")
    else:
        lines.append("_No site rules._")
    lines.append("")
    lines.append("## Inventory")
    lines.append("")
    lines.append("### CloudFolders")
    lines.append("")
    folders = pipeline.cloud_folders
    if folders:
        for folder in folders:
            lines.append(
                f"- `{Path(folder.local_dir).name}` -> `{folder.remote_id}`"
                f" (sync `{folder.sync_type}`)"
            )
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("### Databases & TableSets")
    lines.append("")
    for db in getattr(pipeline, "databases", {}).values():
        lines.append(db.describe_markdown(dev_mode=effective_dev))
        lines.append("")
    lines.append("### Media archives")
    lines.append("")
    archives = list(getattr(pipeline, "_archives", {}).values())
    if archives:
        for archive in archives:
            lines.append(_asset_description(archive, dev_mode=effective_dev))
            lines.append("")
    else:
        lines.append("_None_")
    lines.append("### Google auth handles")
    lines.append("")
    auths = list(getattr(pipeline, "_google_auths", {}).keys())
    if auths:
        for name in auths:
            lines.append(f"- `{name}`")
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("## Master topology")
    lines.append("")
    lines.append("```mermaid")
    lines.append("flowchart LR")
    for db in getattr(pipeline, "databases", {}).values():
        db_id = _mermaid_id(f"db_{getattr(db, 'name', 'db')}")
        lines.append(f'  {db_id}["Database: {_escape_cell(getattr(db, "name", "db"))}"]')
        for tableset in getattr(db, "tablesets", {}).values():
            ts_id = _mermaid_id(f"ts_{getattr(tableset, 'name', 'ts')}")
            lines.append(f'  {ts_id}["TableSet: {_escape_cell(getattr(tableset, "name", "ts"))}"]')
            lines.append(f"  {db_id} --> {ts_id}")
            for table in getattr(tableset, "tables", {}).values():
                t_id = _mermaid_id(f"tbl_{getattr(table, 'asset_id', 'table')}")
                lines.append(f'  {t_id}["Table: {_escape_cell(table.name)}"]')
                lines.append(f"  {ts_id} --> {t_id}")
    for folder in folders:
        f_id = _mermaid_id(f"folder_{Path(folder.local_dir).name}")
        lines.append(f'  {f_id}["CloudFolder: {_escape_cell(Path(folder.local_dir).name)}"]')
    lines.append("```")
    lines.append("")
    lines.append("## Workflows")
    lines.append("")
    workflows = list(getattr(pipeline, "workflows", {}).values())
    if not workflows:
        lines.append("_No workflows registered._")
    for workflow in workflows:
        lines.append(describe_workflow(workflow, pipeline=pipeline, dev_mode=effective_dev))
        lines.append("")
    return "\n".join(lines).rstrip()


def describe_pipeline_asset_method(pipeline: Any, *, dev_mode: bool = False) -> str:
    return describe_pipeline(pipeline, dev_mode=dev_mode)


__all__ = [
    "describe_database",
    "describe_pipeline",
    "describe_step",
    "describe_workflow",
]
