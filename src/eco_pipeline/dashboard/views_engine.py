"""Built-in dashboard tabs: Workflows & Runs, Data Health, Tables & Files, Topology."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from eco_pipeline.config import ConfigField, resolve_config_value
from eco_pipeline.dashboard.blocks import (
    Callout,
    DataTable,
    FileDownloadList,
    MarkdownBlock,
)
from eco_pipeline.dashboard.context import (
    iter_pipeline_output_assets,
    sheet_preview_path,
)
from eco_pipeline.dashboard.html_render import esc, render_blocks, render_config_field
from eco_pipeline.dashboard.markdown_render import render_markdown
from eco_pipeline.dashboard.state import lock_summary, read_log_records
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.gsheets import GoogleSheetTab
from eco_pipeline.links import is_safe_external_url
from eco_pipeline.rawstore import SystemClock
from eco_pipeline.workflow import WorkflowRunner, external_inputs


def _first(query: Mapping[str, Sequence[str]], key: str) -> str:
    values = query.get(key) or ()
    return values[0] if values else ""


def _dom_slug(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "-", value).strip("-") or "field"


def _page_head(title: str, lead: str, badges: str = "") -> str:
    badge_html = f'<div class="eco-page-badges">{badges}</div>' if badges else ""
    return (
        '<section class="eco-page-head"><div>'
        '<p class="eco-eyebrow">Control plane</p>'
        f"<h1>{esc(title)}</h1>"
        f'<p class="eco-lead">{esc(lead)}</p>'
        f"</div>{badge_html}</section>"
    )


def _format_log_record(record: Mapping[str, Any]) -> str:
    """Render one RunLog record with structured ``data`` details."""
    base = (
        f"{record.get('ts', '')} [{record.get('level', '')}]"
        f" {record.get('code', '')} {record.get('message', '')}".strip()
    )
    data = record.get("data")
    if not isinstance(data, Mapping):
        return base
    details: list[str] = []
    step_name = data.get("step") or data.get("span")
    if step_name:
        details.append(f"step={step_name}")
    metrics = data.get("metrics")
    if isinstance(metrics, Mapping) and metrics:
        metric_text = ", ".join(f"{key}={value}" for key, value in sorted(metrics.items()))
        details.append(f"metrics={metric_text}")
    duration = data.get("duration_s")
    if isinstance(duration, (int, float)) and not isinstance(duration, bool):
        details.append(f"duration={float(duration):.3f}s")
    error = data.get("exc")
    if error:
        exc_type = data.get("exc_type")
        prefix = f"{exc_type}: " if exc_type else ""
        details.append(f"error={prefix}{error}")
    if details:
        return f"{base} — " + "; ".join(details)
    return base


def _missing_prerequisites(pipeline: Any, workflow: Any) -> list[str]:
    runner = WorkflowRunner(pipeline, workflow)
    missing: list[str] = []
    for step, name, asset in external_inputs(workflow):
        try:
            problem = runner._asset_missing(asset)
        except Exception as exc:
            problem = f"prerequisite check failed: {exc}"
        if problem:
            missing.append(f"{step.name}.{name}: {problem}")
    return missing


def _effective_config_badge(
    pipeline: Any,
    workflow_name: str,
    key: str,
    field: ConfigField,
    owners: tuple[str, ...],
    effective: Mapping[str, Mapping[str, Any]],
    stored: Mapping[tuple[str, str], Any],
    clock: Any,
) -> tuple[Any, bool]:
    del workflow_name
    owner = owners[0]
    default_value = resolve_config_value(field, field.default, clock=clock)
    value = effective.get(owner, {}).get(key, default_value)
    differs = False
    if (owner, key) in stored:
        try:
            saved_value = resolve_config_value(field, stored[(owner, key)], clock=clock)
        except Exception:
            saved_value = stored[(owner, key)]
        differs = saved_value != default_value
    return value, differs


def _split_markdown_sections(markdown: str) -> list[tuple[str, str]]:
    sections: list[tuple[str, str]] = []
    title: str | None = None
    body: list[str] = []
    for line in markdown.splitlines():
        if line.startswith("## "):
            if title is not None:
                sections.append((title, "\n".join(body).strip()))
            title = line[3:].strip()
            body = []
        elif title is not None:
            body.append(line)
    if title is not None:
        sections.append((title, "\n".join(body).strip()))
    return sections


def _render_workflow_sections(markdown: str) -> str:
    sections = _split_markdown_sections(markdown)
    if not sections:
        return (
            '<details class="eco-disclosure"><summary>Workflow details</summary>'
            f'<div class="eco-markdown">{render_markdown(markdown)}</div></details>'
        )
    return "".join(
        '<details class="eco-disclosure eco-workflow-section">'
        f"<summary>{esc(title)}</summary>"
        f'<div class="eco-markdown">{render_markdown(body)}</div></details>'
        for title, body in sections
    )


def _render_pipeline_description(markdown: str) -> str:
    marker = "\n## Workflows\n"
    if marker not in markdown or "# Workflow: " not in markdown:
        return f'<div class="eco-markdown">{render_markdown(markdown)}</div>'
    before, after = markdown.split(marker, 1)
    parts = [f'<div class="eco-markdown">{render_markdown(before + marker)}</div>']
    for chunk in re.split(r"(?m)^# Workflow: ", after):
        if not chunk.strip():
            continue
        lines = chunk.splitlines()
        title = lines[0].strip().strip("`").strip()
        rest_lines = lines[1:]
        first_h2 = next(
            (index for index, line in enumerate(rest_lines) if line.startswith("## ")),
            len(rest_lines),
        )
        preamble = "\n".join(rest_lines[:first_h2]).strip()
        section_md = "\n".join(rest_lines[first_h2:]).strip()
        sections_html = _render_workflow_sections(section_md) if section_md else ""
        preamble_html = (
            f'<div class="eco-markdown">{render_markdown(preamble)}</div>' if preamble else ""
        )
        parts.append(
            '<article class="eco-card eco-topology-workflow">'
            '<div class="eco-card-head"><div><p class="eco-eyebrow">Workflow</p>'
            f"<h3>{esc(title)}</h3></div></div>"
            f"{preamble_html}"
            f'<div class="eco-workflow-details">{sections_html}</div></article>'
        )
    return "".join(parts)


def _render_log_history(pipeline: Any) -> str:
    records = read_log_records(pipeline.log.logs_dir, max_files=15, max_records=500)
    if not records:
        return '<p class="eco-muted">No run logs yet.</p>'
    grouped: dict[str, list[dict[str, Any]]] = {}
    order: list[str] = []
    for record in records:
        source = str(record.get("source", "log"))
        if source not in grouped:
            grouped[source] = []
            order.append(source)
        grouped[source].append(record)
    sections: list[str] = []
    for index, source in enumerate(order):
        lines = []
        for record in grouped[source]:
            lines.append(_format_log_record(record))
        open_attr = " open" if index == 0 else ""
        body = esc("\n".join(lines))
        sections.append(
            f"<details class='eco-log-file'{open_attr}>"
            f"<summary>{esc(source)} <span class='eco-muted'>"
            f"({len(grouped[source])} records)</span></summary>"
            f"<div class='eco-log'>{body}</div></details>"
        )
    return "".join(sections)


def render_workflows(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
) -> str:
    pipeline = ctx.pipeline
    dev_mode = ctx.dev_mode
    lock_busy = bool(lock_meta)
    workflows = list(pipeline.workflows.values())
    parts: list[str] = [
        _page_head(
            "Workflows & Runs",
            "Run registered workflows, edit default configuration and follow active runs "
            "in the selected environment.",
            f'<span class="eco-pill">{len(workflows)} workflows</span>'
            f'<span class="eco-pill {"warn" if lock_busy else "ok"}">'
            f"{'Pipeline busy' if lock_busy else 'Pipeline idle'}</span>",
        )
    ]
    if not workflows:
        parts.append(
            render_blocks(
                [Callout("info", "No workflows registered", "This pipeline has no workflows yet.")],
                ctx,
                pipeline_id=pipeline_id,
                lock_meta=lock_meta,
            )
        )
    stored = pipeline._store().raw_values()
    clock = pipeline._clock or SystemClock()
    if workflows:
        parts.append(
            '<section class="eco-card eco-activity-card" aria-labelledby="live-activity-title">'
            '<div class="eco-card-head"><div><p class="eco-eyebrow">Run activity</p>'
            '<h2 id="live-activity-title">Live activity</h2></div></div>'
            f'<div id="live-panel-placeholder" hx-get="/p/{esc(pipeline_id)}/runs/live-panel"'
            ' hx-trigger="load" hx-swap="outerHTML">'
            '<p class="eco-muted">Loading live activity…</p></div></section>'
        )
    cards: list[str] = []
    for workflow in workflows:
        schema = workflow.config_schema()
        effective = pipeline.get_config(workflow.name)
        missing = _missing_prerequisites(pipeline, workflow)
        if missing:
            missing_items = "".join(f"<li>{esc(item)}</li>" for item in missing)
            status_html = '<span class="eco-pill error">Missing Prerequisite</span>'
            status_detail = (
                '<div class="eco-callout warn"><strong>Missing Prerequisite</strong>'
                f'<ul class="eco-list">{missing_items}</ul></div>'
            )
        else:
            status_html = '<span class="eco-pill ok">Ready</span>'
            status_detail = ""
        prefix = f"wf-{_dom_slug(workflow.name)}"
        fields_html: list[str] = []
        reset_hidden: list[str] = []
        for key, (field_spec, owners) in schema.items():
            value, differs = _effective_config_badge(
                pipeline,
                workflow.name,
                key,
                field_spec,
                owners,
                effective,
                stored,
                clock,
            )
            badge = '<span class="eco-badge">modified from default</span>' if differs else ""
            owner_names = ", ".join(f"<code>{esc(owner)}</code>" for owner in owners)
            owner_html = (
                f'<div class="eco-field-meta">Used by {owner_names}</div>' if owner_names else ""
            )
            dom_id = f"{prefix}-{_dom_slug(key)}"
            fields_html.append(
                f'<div class="eco-config-field">'
                f"{render_config_field(field_spec, value, dom_id=dom_id)}"
                f"{owner_html}"
                f"{badge}</div>"
            )
            reset_hidden.append(f'<input type="hidden" name="key" value="{esc(key)}">')
        fields_block = "".join(fields_html) or '<p class="eco-muted">No config fields.</p>'
        production_confirm = ""
        if not dev_mode:
            message = f"Run workflow {workflow.name} in PRODUCTION?"
            production_confirm = f' data-confirm="{esc(message)}" hx-confirm="{esc(message)}"'
        disabled = " disabled" if lock_busy else ""
        run_action = f"/p/{esc(pipeline_id)}/workflows/{esc(workflow.name)}/run"
        config_action = f"/p/{esc(pipeline_id)}/config"
        reset_action = f"/p/{esc(pipeline_id)}/config/reset"
        save_confirm = ""
        reset_confirm = ""
        if not dev_mode:
            save_msg = f"Save {workflow.name} defaults in PRODUCTION?"
            save_confirm = f' data-confirm="{esc(save_msg)}" hx-confirm="{esc(save_msg)}"'
            reset_msg = f"Reset {workflow.name} defaults in PRODUCTION?"
            reset_confirm = f' data-confirm="{esc(reset_msg)}"'
        description = (
            f'<p class="eco-lead">{esc(workflow.description)}</p>' if workflow.description else ""
        )
        workflow_markdown = workflow.describe(dev_mode=dev_mode)
        workflow_html = (
            f'<article class="eco-card eco-workflow" id="workflow-{esc(workflow.name)}">'
            '<header class="eco-card-head"><div>'
            '<p class="eco-eyebrow">Workflow</p>'
            f"<h2>{esc(workflow.name)}</h2>{description}</div>"
            f'<div class="eco-card-badges">{status_html}</div></header>'
            f"{status_detail}"
            f'<form method="post" action="{run_action}" class="eco-form eco-workflow-form"'
            f' id="{esc(prefix)}-form">'
            f'<div class="eco-form-grid">{fields_block}</div>'
            '<div class="eco-workflow-options">'
            '<label class="eco-check-option"><input type="checkbox" name="no_cache" value="true">'
            "<span>Regenerate all <code>--no-cache</code></span></label>"
            '<label class="eco-check-option"><input type="checkbox" name="strict_quarantine"'
            ' value="true"><span>Strict quarantine <code>--strict-quarantine</code></span></label>'
            "</div>"
            '<div class="eco-form-actions">'
            f'<button type="submit" class="eco-btn primary"{production_confirm}'
            f"{disabled}>Run Now</button>"
            f'<button type="submit" class="eco-btn secondary" formaction="{config_action}"'
            f"{save_confirm}{disabled}>Save Defaults</button>"
            "</div></form>"
            f'<form method="post" action="{reset_action}"'
            f' class="eco-inline-form eco-reset-form"{reset_confirm}>'
            f"{''.join(reset_hidden)}"
            '<button type="submit" class="eco-btn ghost"'
            f"{disabled}>Reset Defaults</button></form>"
            '<div class="eco-workflow-details">'
            f"{_render_workflow_sections(workflow_markdown)}</div>"
            "</article>"
        )
        cards.append(workflow_html)
    if cards:
        parts.append('<div class="eco-workflow-list">' + "\n".join(cards) + "</div>")
    parts.append(
        '<section class="eco-card eco-log-history" aria-labelledby="run-log-title">'
        '<div class="eco-card-head"><div><p class="eco-eyebrow">History</p>'
        '<h2 id="run-log-title">Run log history</h2></div></div>'
        f"{_render_log_history(pipeline)}</section>"
    )
    return "\n".join(parts)


def _safe_query(
    ctx: Any,
    db_name: str,
    sql: str,
    params: Sequence[Any] = (),
) -> list[tuple[Any, ...]]:
    try:
        conn = ctx.open_database_ro(db_name)
    except Exception:
        return []
    try:
        return [tuple(row) for row in conn.execute(sql, params).fetchall()]
    except Exception:
        return []
    finally:
        conn.close()


def render_health(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
) -> str:
    pipeline = ctx.pipeline
    lock_busy = bool(lock_meta)
    if not pipeline.databases:
        return render_blocks(
            [Callout("info", "No databases registered", "This pipeline has no databases yet.")],
            ctx,
            pipeline_id=pipeline_id,
            lock_meta=lock_meta,
        )
    parts: list[str] = [
        _page_head(
            "Data Health",
            "Inspect database consumability, batch receipts, quarantine rows and media "
            "index coverage for the active environment.",
        )
    ]
    for database in pipeline.databases.values():
        try:
            path = ctx.database_path(database.name)
            exists = path.is_file()
        except Exception:
            exists = False
        try:
            consumable = database.is_consumable()
            consumable_error = ""
        except Exception as exc:
            consumable = False
            consumable_error = str(exc)
        blocks: list[Any] = [
            MarkdownBlock(f"## Database: `{database.name}` (`{database.db_id}`)"),
            Callout(
                "ok" if consumable else "warn",
                f"Consumable: {'yes' if consumable else 'no'}",
                consumable_error,
            ),
        ]
        if not exists:
            blocks.append(Callout("warn", "Database file not found", "No local SQLite file yet."))
        else:
            batches = _safe_query(
                ctx,
                database.name,
                "SELECT batch_id, kind, ok, started_at, finished_at, detail_json"
                " FROM batches ORDER BY batch_id DESC LIMIT 20",
            )
            blocks.append(MarkdownBlock("### Batches receipts"))
            blocks.append(
                DataTable(
                    columns=["batch", "kind", "ok", "started", "finished", "detail"],
                    rows=batches,
                    empty_message="No batch receipts.",
                )
            )
            quarantine = _safe_query(
                ctx,
                database.name,
                "SELECT quarantine_id, table_id, version_id, source_pk, error_code,"
                " error_detail, quarantined_at FROM raw_quarantine"
                " ORDER BY quarantine_id DESC LIMIT 50",
            )
            blocks.append(MarkdownBlock("### raw_quarantine dead-letter inspection"))
            blocks.append(
                DataTable(
                    columns=[
                        "quarantine_id",
                        "table",
                        "version",
                        "source_pk",
                        "error_code",
                        "error_detail",
                        "quarantined_at",
                    ],
                    rows=quarantine,
                    empty_message="Quarantine is empty.",
                )
            )
            media_counts = _safe_query(
                ctx,
                database.name,
                "SELECT status, COUNT(*) FROM media_index GROUP BY status ORDER BY status",
            )
            blocks.append(MarkdownBlock("### media_index status counts"))
            blocks.append(
                DataTable(
                    columns=["status", "count"],
                    rows=media_counts,
                    empty_message="No media index rows.",
                )
            )
        resync_html = ""
        if ctx.dev_mode:
            disabled = " disabled" if lock_busy else ""
            resync_html = (
                f'<form method="post" action="/p/{esc(pipeline_id)}/health/resync"'
                ' class="eco-inline-form eco-resync-form">'
                f'<input type="hidden" name="db" value="{esc(database.name)}">'
                f'<button type="submit" class="eco-btn secondary"{disabled}>'
                "Reset Sandbox from Production (resync)</button></form>"
            )
        parts.append(
            '<article class="eco-card eco-health-card">'
            + render_blocks(blocks, ctx, pipeline_id=pipeline_id, lock_meta=lock_meta)
            + resync_html
            + "</article>"
        )
    return "\n".join(parts)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _database_tables(ctx: Any, db_name: str) -> list[tuple[str, str]]:
    rows = _safe_query(
        ctx,
        db_name,
        "SELECT name, type FROM sqlite_master WHERE type IN ('table', 'view') ORDER BY type, name",
    )
    return [(str(row[0]), str(row[1])) for row in rows]


def _download_assets(ctx: Any) -> list[tuple[str, Any]]:
    """Output-only LocalFile/LocalDir assets, deduped root-first."""
    pipeline = ctx.pipeline
    candidates: list[tuple[str, Any, Path]] = []
    for asset_id, asset in iter_pipeline_output_assets(pipeline).items():
        if not isinstance(asset, (LocalFile, LocalDir)):
            continue
        try:
            resolved = asset.resolve(dev_mode=ctx.dev_mode).resolve()
        except (OSError, TypeError, ValueError):
            continue
        candidates.append((asset_id, asset, resolved))
    candidates.sort(key=lambda item: (len(item[2].parts), str(item[2])))
    selected_dirs: list[Path] = []
    seen_files: set[Path] = set()
    selected: list[tuple[str, Any]] = []
    for asset_id, asset, path in candidates:
        if isinstance(asset, LocalDir):
            if any(path == chosen or path.is_relative_to(chosen) for chosen in selected_dirs):
                continue
            selected_dirs.append(path)
            selected.append((asset_id, asset))
        else:
            if path in seen_files or any(
                path == chosen or path.is_relative_to(chosen) for chosen in selected_dirs
            ):
                continue
            seen_files.add(path)
            selected.append((asset_id, asset))
    return selected


def _sheet_outputs(pipeline: Any) -> list[tuple[str, Any]]:
    return [
        (asset_id, asset)
        for asset_id, asset in iter_pipeline_output_assets(pipeline).items()
        if isinstance(asset, GoogleSheetTab)
    ]


def _schema_markdown(
    ctx: Any,
    db_name: str,
    table_name: str,
    registered: Any,
    columns: Sequence[str],
) -> str:
    if registered is not None:
        return str(registered.describe_markdown(dev_mode=ctx.dev_mode))
    view_sql: str | None = None
    database = ctx.pipeline.database(db_name)
    for tableset in getattr(database, "tablesets", {}).values():
        views = getattr(tableset, "views", {})
        if table_name in views:
            view_sql = str(views[table_name])
            break
    if view_sql is None:
        sql_rows = _safe_query(
            ctx,
            db_name,
            "SELECT sql FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?",
            (table_name,),
        )
        if sql_rows and sql_rows[0][0]:
            view_sql = str(sql_rows[0][0])
    lines = [f"### `{table_name}`", ""]
    if view_sql:
        lines.extend([f"```sql\n{view_sql}\n```", ""])
    if columns:
        lines.append("**Columns:** " + ", ".join(f"`{col}`" for col in columns))
    return "\n".join(lines).rstrip()


def render_data(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
    query: Mapping[str, Sequence[str]],
) -> str:
    pipeline = ctx.pipeline
    parts: list[str] = [
        _page_head(
            "Tables & Files",
            "Browse read-only SQLite tables and download registered deliverables for the "
            "active environment.",
        )
    ]
    databases = list(pipeline.databases.values())
    if databases:
        selected_db = _first(query, "db") or databases[0].name
        db_names = {db.name for db in databases}
        if selected_db not in db_names:
            parts.append(
                render_blocks(
                    [Callout("error", "Unknown database", selected_db)],
                    ctx,
                    pipeline_id=pipeline_id,
                    lock_meta=lock_meta,
                )
            )
        else:
            tables = _database_tables(ctx, selected_db)
            table_names = {name for name, _kind in tables}
            for table in pipeline.database(selected_db).all_tables():
                if table.name not in table_names:
                    tables.append((table.name, "table"))
                    table_names.add(table.name)
            selected_table = _first(query, "table")
            search = _first(query, "q")
            db_links = "".join(
                f'<a class="eco-pill {"active" if db.name == selected_db else ""}"'
                f' href="/p/{esc(pipeline_id)}/data?{urlencode({"db": db.name})}">'
                f"{esc(db.name)}</a>"
                for db in databases
            )
            table_links = "".join(
                f'<li><a class="{"active" if name == selected_table else ""}"'
                f' href="/p/{esc(pipeline_id)}/data?'
                f'{urlencode({"db": selected_db, "table": name})}">{esc(name)}</a>'
                f'<span class="eco-kind">{esc(kind)}</span></li>'
                for name, kind in tables
            )
            if not table_links:
                table_links = '<li class="eco-muted">No tables.</li>'
            main_parts: list[str] = [
                f'<div class="eco-card-head"><div>'
                f'<p class="eco-eyebrow">Database</p>'
                f"<h2>Database: {esc(selected_db)}</h2></div></div>"
            ]
            if selected_table:
                if selected_table not in table_names:
                    main_parts.append(
                        render_blocks(
                            [
                                Callout(
                                    "error",
                                    "Unknown table",
                                    selected_table,
                                )
                            ],
                            ctx,
                            pipeline_id=pipeline_id,
                            lock_meta=lock_meta,
                        )
                    )
                else:
                    registered = None
                    for candidate in pipeline.database(selected_db).all_tables():
                        if candidate.name == selected_table:
                            registered = candidate
                            break
                    columns_rows = _safe_query(
                        ctx,
                        selected_db,
                        f"PRAGMA table_info({_quote_ident(selected_table)})",
                    )
                    columns = [str(row[1]) for row in columns_rows]
                    schema_md = _schema_markdown(
                        ctx, selected_db, selected_table, registered, columns
                    )
                    main_parts.append(
                        f'<details class="eco-disclosure"><summary>Schema: '
                        f"{esc(selected_table)}</summary>"
                        f'<div class="eco-markdown">{render_markdown(schema_md)}</div>'
                        "</details>"
                    )
                    try:
                        offset = max(0, int(_first(query, "offset") or "0"))
                    except ValueError:
                        offset = 0
                    rows: list[tuple[Any, ...]] = []
                    total = 0
                    if columns:
                        quoted_table = _quote_ident(selected_table)
                        where_sql = ""
                        params: list[Any] = []
                        if search:
                            clauses = [
                                f"CAST({_quote_ident(col)} AS TEXT) LIKE ?" for col in columns
                            ]
                            where_sql = " WHERE " + " OR ".join(clauses)
                            params.extend([f"%{search}%"] * len(columns))
                        count_rows = _safe_query(
                            ctx,
                            selected_db,
                            f"SELECT COUNT(*) FROM {quoted_table}{where_sql}",  # noqa: S608 - allowlisted identifier/params
                            params,
                        )
                        total = int(count_rows[0][0]) if count_rows else 0
                        rows = _safe_query(
                            ctx,
                            selected_db,
                            f"SELECT * FROM {quoted_table}{where_sql} LIMIT 200 OFFSET ?",  # noqa: S608
                            [*params, offset],
                        )
                    main_parts.append(
                        f'<form method="get" action="/p/{esc(pipeline_id)}/data"'
                        ' class="eco-search-form">'
                        f'<input type="hidden" name="db" value="{esc(selected_db)}">'
                        f'<input type="hidden" name="table" value="{esc(selected_table)}">'
                        f'<input type="search" name="q" value="{esc(search)}"'
                        ' placeholder="Search rows" aria-label="Search rows">'
                        '<button type="submit" class="eco-btn secondary">Search</button>'
                        "</form>"
                    )
                    main_parts.append(
                        '<p class="eco-muted eco-row-hint">'
                        f"{len(rows)} row(s) shown of {total} (limit 200, offset {offset}).</p>"
                    )
                    if offset > 0 or offset + len(rows) < total:
                        nav: list[str] = []
                        base_query: dict[str, Any] = {
                            "db": selected_db,
                            "table": selected_table,
                            "q": search,
                        }
                        if offset > 0:
                            prev_query = {**base_query, "offset": max(0, offset - 200)}
                            nav.append(
                                f'<a class="eco-pill" href="/p/{esc(pipeline_id)}/data?'
                                f'{urlencode(prev_query)}">Previous</a>'
                            )
                        if offset + len(rows) < total:
                            next_query = {**base_query, "offset": offset + 200}
                            nav.append(
                                f'<a class="eco-pill" href="/p/{esc(pipeline_id)}/data?'
                                f'{urlencode(next_query)}">Next</a>'
                            )
                        main_parts.append("".join(nav))
                    main_parts.append(
                        render_blocks(
                            [
                                DataTable(
                                    columns=columns,
                                    rows=rows,
                                    empty_message="No matching rows.",
                                )
                            ],
                            ctx,
                            pipeline_id=pipeline_id,
                            lock_meta=lock_meta,
                        )
                    )
            else:
                main_parts.append(
                    '<div class="eco-empty-state"><h3>Select a table</h3>'
                    '<p class="eco-muted">Choose a table or view from the list to browse '
                    "its schema and rows.</p></div>"
                )
            parts.append(
                '<div class="eco-db-pills"><span class="eco-muted">Databases</span>'
                f"{db_links}</div>"
                '<div class="eco-data-layout">'
                '<aside class="eco-card eco-table-list"><h2>Tables &amp; views</h2>'
                f"<ul>{table_links}</ul></aside>"
                f'<section class="eco-card eco-table-view">{"".join(main_parts)}</section>'
                "</div>"
            )
    else:
        parts.append(
            render_blocks(
                [Callout("info", "No databases registered", "No tables to browse.")],
                ctx,
                pipeline_id=pipeline_id,
                lock_meta=lock_meta,
            )
        )
    downloads_by_asset: dict[str, list[Any]] = {}
    for asset_id, _asset in _download_assets(ctx):
        items = ctx.list_downloads(asset_id)
        if items:
            downloads_by_asset[asset_id] = items
    downloads = [item for items in downloads_by_asset.values() for item in items]
    parts.append('<section class="eco-card eco-downloads-card"><h2>Files &amp; downloads</h2>')
    if downloads:
        if len(downloads) <= 8:
            parts.append(
                render_blocks(
                    [FileDownloadList(downloads)],
                    ctx,
                    pipeline_id=pipeline_id,
                    lock_meta=lock_meta,
                )
            )
        else:
            groups: list[str] = []
            parts.append(
                f'<p class="eco-muted">{len(downloads)} files across '
                f"{len(downloads_by_asset)} assets. Expand an asset to download files.</p>"
            )
            for asset_id, items in downloads_by_asset.items():
                body = render_blocks(
                    [FileDownloadList(items)],
                    ctx,
                    pipeline_id=pipeline_id,
                    lock_meta=lock_meta,
                )
                open_attr = " open" if len(items) <= 4 else ""
                groups.append(
                    f'<details class="eco-disclosure eco-download-group"{open_attr}>'
                    f"<summary>{esc(asset_id)}"
                    f' <span class="eco-muted">({len(items)} files)</span></summary>'
                    f"{body}</details>"
                )
            parts.append("".join(groups))
    else:
        parts.append('<p class="eco-muted">No downloadable LocalFile/LocalDir assets.</p>')
    parts.append("</section>")
    sheet_outputs = _sheet_outputs(pipeline)
    if sheet_outputs:
        parts.append('<section class="eco-card eco-sheets-card"><h2>Google Sheet outputs</h2>')
        for asset_id, tab in sheet_outputs:
            title = esc(getattr(tab, "tab_name", "sheet"))
            if ctx.dev_mode:
                preview = sheet_preview_path(pipeline, tab, dev_mode=True)
                if preview.is_file():
                    href = (
                        f"/p/{esc(pipeline_id)}/files/download?"
                        f"{urlencode({'root': asset_id, 'path': preview.name})}"
                    )
                    parts.append(
                        f'<div class="eco-download-item"><a href="{href}">'
                        f"{title} — preview CSV</a></div>"
                    )
                else:
                    parts.append(
                        f'<div class="eco-download-item">{title} — '
                        '<span class="eco-muted">preview CSV not generated yet</span></div>'
                    )
            else:
                resolver = getattr(pipeline, "resolve_external_url", None)
                url = (
                    resolver(
                        "spreadsheet_id",
                        getattr(tab, "spreadsheet_id", ""),
                        dev_mode=False,
                    )
                    if callable(resolver)
                    else None
                )
                if is_safe_external_url(url):
                    parts.append(
                        f'<div class="eco-download-item"><a class="eco-external-link"'
                        f' href="{esc(str(url))}" target="_blank"'
                        f' rel="noopener noreferrer">{title} — open Google Sheet</a></div>'
                    )
                else:
                    parts.append(f'<div class="eco-download-item">{title}</div>')
        parts.append("</section>")
    return "\n".join(parts)


def render_topology(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
) -> str:
    pipeline = ctx.pipeline
    site = ctx.site_config
    parts: list[str] = [
        _page_head(
            "Topology",
            "Live architecture documentation generated from the registered pipeline, "
            "databases, steps and workflows.",
        )
    ]
    identity = (
        f"Organisation: {site.org_name}\nClient repo: {site.client_repo}\n"
        f"Engine repo: {site.eco_pipeline_repo}"
    )
    parts.append(
        '<section class="eco-card">'
        + render_blocks(
            [Callout("info", "Identity", identity)],
            ctx,
            pipeline_id=pipeline_id,
            lock_meta=lock_meta,
        )
        + "</section>"
    )
    description = pipeline.describe(
        dev_mode=ctx.dev_mode,
        dashboard_base=f"/p/{pipeline_id}",
    )
    parts.append(
        '<section class="eco-card eco-topology-doc">'
        "<h2>Architecture &amp; workflow diagrams</h2>"
        f"{_render_pipeline_description(description)}</section>"
    )
    return "\n".join(parts)


def render_live_panel(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
) -> str:
    pipeline = ctx.pipeline
    busy = bool(lock_meta)
    status = lock_summary(lock_meta)
    records = read_log_records(pipeline.log.logs_dir, max_files=5, max_records=80)
    lines = [_format_log_record(record) for record in records]
    recent = "\n".join(lines)
    progress = [
        record
        for record in records
        if str(record.get("code", "")).startswith(("WORKFLOW_", "span_"))
    ][-10:]
    progress_lines = "\n".join(_format_log_record(record) for record in progress)
    lock_class = "busy" if busy else "idle"
    interval = "2s" if busy else "15s"
    return (
        f'<div id="live-panel" class="eco-live-panel"'
        f' hx-get="/p/{esc(pipeline_id)}/runs/live-panel"'
        f' hx-trigger="every {interval}" hx-swap="outerHTML">'
        '<div class="eco-live-head">'
        f'<span class="eco-live-dot {lock_class}" aria-hidden="true"></span>'
        f'<span class="eco-lock {lock_class}">{esc(status)}</span>'
        f'<span class="eco-muted">Auto-refreshes every {interval}</span></div>'
        '<div class="eco-live-grid">'
        "<div><h3>Step progress</h3>"
        f'<div class="eco-log">{esc(progress_lines or "No active progress.")}</div></div>'
        "<div><h3>Recent RunLog lines</h3>"
        f'<div class="eco-log">{esc(recent or "No run log records yet.")}</div></div>'
        "</div></div>"
    )


__all__ = [
    "render_data",
    "render_health",
    "render_live_panel",
    "render_topology",
    "render_workflows",
]
