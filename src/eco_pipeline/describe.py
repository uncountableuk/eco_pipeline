"""Deterministic Markdown + Mermaid topology introspection."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from eco_pipeline.links import GoogleSheetsLinkResolver, is_safe_external_url
from eco_pipeline.steps import Step

_SAFE_ID_RE = re.compile(r"[^A-Za-z0-9_]")

# Fallback used for legacy introspection objects without a Pipeline resolver chain.
_DEFAULT_LINK_RESOLVER = GoogleSheetsLinkResolver()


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


def _resolve_rule_url(pipeline: Any, key: str, value: Any, *, dev_mode: bool) -> str | None:
    resolver = getattr(pipeline, "resolve_external_url", None)
    url: Any = None
    if callable(resolver):
        try:
            url = resolver(key, value, dev_mode=dev_mode)
        except Exception:
            url = None
    if not is_safe_external_url(url):
        try:
            url = _DEFAULT_LINK_RESOLVER.resolve_url(key, value, dev_mode=dev_mode)
        except Exception:
            url = None
    return str(url) if is_safe_external_url(url) else None


def _folder_name(folder: Any, dev_mode: bool) -> str:
    local_dir_for = getattr(folder, "local_dir_for", None)
    local_dir = (
        local_dir_for(dev_mode) if callable(local_dir_for) else getattr(folder, "local_dir", "")
    )
    return Path(local_dir).name


def _folder_remote_id(folder: Any, dev_mode: bool) -> str:
    remote_id_for = getattr(folder, "remote_id_for", None)
    if callable(remote_id_for):
        value = remote_id_for(dev_mode)
        if value:
            return str(value)
    value = getattr(folder, "remote_id", "")
    return str(value) if value else ""


def _folder_markdown_label(folder: Any, dev_mode: bool) -> str:
    name = _folder_name(folder, dev_mode)
    url: Any = None
    url_method = getattr(folder, "external_url", None)
    if callable(url_method):
        try:
            url = url_method(dev_mode=dev_mode)
        except TypeError:
            url = url_method()
    if is_safe_external_url(url):
        return f"[`{name}`]({url})"
    return f"`{name}`"


def _table_database_name(table: Any) -> str:
    tableset = getattr(table, "tableset", None)
    database = getattr(tableset, "database", None)
    return str(getattr(database, "name", "") or "")


def _table_markdown_label(table: Any, dashboard_base: str | None) -> str:
    name = str(getattr(table, "name", ""))
    db_name = _table_database_name(table)
    if dashboard_base and db_name:
        query = urlencode({"db": db_name, "table": name})
        return f"[`{name}`]({dashboard_base}/data?{query})"
    return f"`{name}`"


def _view_markdown_label(name: str, db_name: str, dashboard_base: str | None) -> str:
    if dashboard_base and db_name:
        query = urlencode({"db": db_name, "table": name})
        return f"[`{name}`]({dashboard_base}/data?{query})"
    return f"`{name}`"


def _database_markdown_label(database: Any, dashboard_base: str | None) -> str:
    name = str(getattr(database, "name", ""))
    db_id = str(getattr(database, "db_id", ""))
    if dashboard_base:
        query = urlencode({"db": name})
        return f"[`{name}`]({dashboard_base}/data?{query}) (`{db_id}`)"
    return f"`{name}` (`{db_id}`)"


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
            gid = _mermaid_id(f"folder_{_folder_name(folder, dev_mode)}")
            label = f"CloudFolder: {_folder_name(folder, dev_mode)}"
            nodes[gid] = label
            subgraphs.setdefault("folders", []).append(gid)
    for group, members in subgraphs.items():
        lines.append(f'  subgraph {_mermaid_id(group)}["{_escape_cell(group)}"]')
        for member in dict.fromkeys(members):
            lines.append(f'    {member}["{_escape_cell(nodes[member])}"]')
        lines.append("  end")
    for index, step in enumerate(workflow.steps, start=1):
        step_id = _mermaid_id(f"step_{step.name}")
        # Avoid ordered-list markdown labels ("1. name") that Mermaid renders as
        # "Unsupported markdown: list" in edge annotations.
        edge_label = f"{index} {step.name}"
        for asset in step.inputs.values():
            edges.append(f"  {_mermaid_id(_asset_id(asset))} -->|{edge_label}| {step_id}")
        for asset in step.outputs.values():
            edges.append(f"  {step_id} -->|{edge_label}| {_mermaid_id(_asset_id(asset))}")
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
            label = _folder_markdown_label(folder, dev_mode)
            remote_id = _folder_remote_id(folder, dev_mode)
            lines.append(f"- {label} -> `{remote_id}` (sync `{folder.sync_type}`)")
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
    if schema:
        lines.extend(
            [
                "| Field | Description | Code default | Used by Step |",
                "| --- | --- | --- | --- |",
            ]
        )
        for key, (field_spec, owners) in schema.items():
            display_key = f"{key} *" if field_spec.required else key
            field_cell = f"{_escape_cell(display_key)}<br>{_escape_cell(field_spec.type)}"
            used_by = ", ".join(f"`{owner}`" for owner in owners)
            lines.append(
                f"| {field_cell} | {_escape_cell(field_spec.description)} |"
                f" {_escape_cell(_code_default(field_spec))} | {_escape_cell(used_by)} |"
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
            "| # | Step | Description | Inputs | Outputs | Config keys |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for index, step in enumerate(workflow.steps, start=1):
        inputs = ", ".join(f"`{name}`" for name in step.inputs) or "-"
        outputs = ", ".join(f"`{name}`" for name in step.outputs) or "-"
        keys = ", ".join(f"`{key}`" for key in step.config) or "-"
        lines.append(
            f"| {index} | `{step.name}` | {_escape_cell(step.description)} |"
            f" {inputs} | {outputs} | {keys} |"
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


def describe_pipeline(
    pipeline: Any,
    *,
    dev_mode: bool | None = None,
    dashboard_base: str | None = None,
) -> str:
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
            url = _resolve_rule_url(pipeline, key, value, dev_mode=effective_dev)
            value_cell = f"[{_escape_cell(value)}]({url})" if url else _escape_cell(value)
            lines.append(f"| `{key}` | {value_cell} |")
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
            label = _folder_markdown_label(folder, effective_dev)
            remote_id = _folder_remote_id(folder, effective_dev)
            lines.append(f"- {label} -> `{remote_id}` (sync `{folder.sync_type}`)")
    else:
        lines.append("_None_")
    lines.append("")
    lines.append("### Databases & tables")
    lines.append("")
    databases = list(getattr(pipeline, "databases", {}).values())
    if databases:
        lines.extend(
            [
                "| Database | Table | Columns | Publish to GitHub |",
                "| --- | --- | --- | --- |",
            ]
        )
        for database in databases:
            db_label = _database_markdown_label(database, dashboard_base)
            publish = bool(getattr(database, "publish_to_github", False))
            tables: list[Any] = []
            for tableset in getattr(database, "tablesets", {}).values():
                tables.extend(getattr(tableset, "tables", {}).values())
            if tables:
                for table in tables:
                    table_label = _table_markdown_label(table, dashboard_base)
                    column_count = len(getattr(table, "spec", []))
                    lines.append(
                        f"| {db_label} | {table_label} | {column_count} columns | `{publish}` |"
                    )
            else:
                lines.append(f"| {db_label} | _No tables_ | - | `{publish}` |")
            for tableset in getattr(database, "tablesets", {}).values():
                for view_name, view_sql in getattr(tableset, "views", {}).items():
                    view_label = _view_markdown_label(
                        view_name, str(getattr(database, "name", "")), dashboard_base
                    )
                    sql_preview = _escape_cell(view_sql)
                    lines.append(
                        f"| {db_label} | {view_label} (view) | SQL: `{sql_preview}` | `{publish}` |"
                    )
    else:
        lines.append("_No databases registered._")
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
    topology_nodes: dict[str, str] = {}
    topology_edges: list[str] = []
    for db in getattr(pipeline, "databases", {}).values():
        db_node = _mermaid_id(f"db_{getattr(db, 'name', 'db')}")
        topology_nodes[db_node] = f"Database: {getattr(db, 'name', 'db')}"
        for tableset in getattr(db, "tablesets", {}).values():
            ts_node = _mermaid_id(f"ts_{getattr(tableset, 'name', 'ts')}")
            topology_nodes[ts_node] = f"TableSet: {getattr(tableset, 'name', 'ts')}"
            topology_edges.append(f"  {db_node} --> {ts_node}")
            for table in getattr(tableset, "tables", {}).values():
                t_node = _mermaid_id(f"tbl_{getattr(table, 'asset_id', 'table')}")
                topology_nodes[t_node] = f"Table: {table.name}"
                topology_edges.append(f"  {ts_node} --> {t_node}")
            for view_name in getattr(tableset, "views", {}):
                v_node = _mermaid_id(f"view_{getattr(db, 'name', 'db')}_{view_name}")
                topology_nodes[v_node] = f"View: {view_name}"
                topology_edges.append(f"  {ts_node} --> {v_node}")
    for folder in folders:
        f_node = _mermaid_id(f"folder_{_folder_name(folder, effective_dev)}")
        topology_nodes[f_node] = f"CloudFolder: {_folder_name(folder, effective_dev)}"
    for workflow in getattr(pipeline, "workflows", {}).values():
        for step in getattr(workflow, "steps", ()):
            step_node = _mermaid_id(f"master_step_{workflow.name}_{step.name}")
            topology_nodes[step_node] = f"Step: {step.name}"
            for asset in step.inputs.values():
                asset_node = _mermaid_id(_asset_id(asset))
                topology_nodes.setdefault(asset_node, _asset_label(asset))
                topology_edges.append(
                    f"  {asset_node} -->|{_escape_cell(workflow.name)}| {step_node}"
                )
            for asset in step.outputs.values():
                asset_node = _mermaid_id(_asset_id(asset))
                topology_nodes.setdefault(asset_node, _asset_label(asset))
                topology_edges.append(
                    f"  {step_node} -->|{_escape_cell(workflow.name)}| {asset_node}"
                )
    for node_id, node_label in topology_nodes.items():
        lines.append(f'  {node_id}["{_escape_cell(node_label)}"]')
    lines.extend(topology_edges)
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


def describe_pipeline_asset_method(pipeline: Any, *, dev_mode: bool | None = None) -> str:
    return describe_pipeline(pipeline, dev_mode=dev_mode)


__all__ = [
    "describe_database",
    "describe_pipeline",
    "describe_step",
    "describe_workflow",
]
