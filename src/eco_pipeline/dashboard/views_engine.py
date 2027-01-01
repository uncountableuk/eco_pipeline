"""Built-in dashboard tabs: Workflows & Runs, Data Health, Tables & Files, Topology."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import urlencode

from eco_pipeline.config import ConfigField, resolve_config_value
from eco_pipeline.dashboard.blocks import (
    Callout,
    DataTable,
    FileDownloadList,
    MarkdownBlock,
)
from eco_pipeline.dashboard.context import iter_pipeline_assets
from eco_pipeline.dashboard.html_render import esc, render_blocks, render_config_field
from eco_pipeline.dashboard.markdown_render import render_markdown
from eco_pipeline.dashboard.state import lock_summary, read_log_records
from eco_pipeline.folders import LocalDir, LocalFile
from eco_pipeline.rawstore import SystemClock
from eco_pipeline.workflow import WorkflowRunner, external_inputs


def _first(query: Mapping[str, Sequence[str]], key: str) -> str:
    values = query.get(key) or ()
    return values[0] if values else ""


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
            ts = record.get("ts", "")
            level = record.get("level", "")
            code = record.get("code", "")
            message = record.get("message", "")
            lines.append(f"{ts} [{level}] {code} {message}".strip())
        open_attr = " open" if index == 0 else ""
        body = esc("\n".join(lines))
        sections.append(
            f"<details class='eco-log-file'{open_attr}>"
            f"<summary>{esc(source)}</summary><div class='eco-log'>{body}</div></details>"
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
    parts: list[str] = []
    workflows = list(pipeline.workflows.values())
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
    for workflow in workflows:
        schema = workflow.config_schema()
        effective = pipeline.get_config(workflow.name)
        missing = _missing_prerequisites(pipeline, workflow)
        if missing:
            status_html = (
                '<div class="eco-callout warn"><strong>Missing Prerequisite</strong>'
                f"<p>{esc('; '.join(missing))}</p></div>"
            )
        else:
            status_html = '<span class="eco-pill">Ready</span>'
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
            fields_html.append(
                f'<div class="eco-config-field">{render_config_field(field_spec, value)}'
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
            save_confirm = f' data-confirm="Save {esc(workflow.name)} defaults in PRODUCTION?"'
            reset_confirm = f' data-confirm="Reset {esc(workflow.name)} defaults in PRODUCTION?"'
        description = f"<p>{esc(workflow.description)}</p>" if workflow.description else ""
        workflow_markdown = workflow.describe(dev_mode=dev_mode)
        workflow_html = (
            f'<section class="eco-workflow" id="workflow-{esc(workflow.name)}">'
            f"<h2>{esc(workflow.name)}</h2>{description}"
            f"<p>Status: {status_html}</p>"
            f'<form method="post" action="{run_action}"{production_confirm}>'
            f"{fields_block}"
            '<div class="eco-actions">'
            '<label><input type="checkbox" name="no_cache" value="true">'
            " Regenerate all (--no-cache)</label>"
            '<label><input type="checkbox" name="strict_quarantine" value="true">'
            " Strict quarantine (--strict-quarantine)</label>"
            f'<button type="submit"{disabled}>Run Now</button></div></form>'
            f'<form method="post" action="{config_action}"{save_confirm}>'
            f"{fields_block}"
            '<button type="submit">Save Defaults</button></form>'
            f'<form method="post" action="{reset_action}"{reset_confirm}>'
            f"{''.join(reset_hidden)}"
            '<button type="submit" class="secondary">Reset Defaults</button></form>'
            f"<details><summary>Workflow topology &amp; notes</summary>"
            f"{render_markdown(workflow_markdown)}</details>"
            "</section>"
        )
        parts.append(workflow_html)
    parts.append("<h2>Run log history</h2>")
    parts.append(_render_log_history(pipeline))
    parts.append(
        f'<div id="live-panel-placeholder" hx-get="/p/{esc(pipeline_id)}/runs/live-panel"'
        ' hx-trigger="load" hx-swap="outerHTML"></div>'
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
    parts: list[str] = []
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
        parts.append(render_blocks(blocks, ctx, pipeline_id=pipeline_id, lock_meta=lock_meta))
        if ctx.dev_mode:
            disabled = " disabled" if lock_busy else ""
            parts.append(
                f'<form method="post" action="/p/{esc(pipeline_id)}/health/resync">'
                f'<input type="hidden" name="db" value="{esc(database.name)}">'
                f'<button type="submit" class="secondary"{disabled}>'
                "Reset Sandbox from Production (resync)</button></form>"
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


def render_data(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
    query: Mapping[str, Sequence[str]],
) -> str:
    pipeline = ctx.pipeline
    parts: list[str] = []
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
            db_links = " ".join(
                f'<a href="/p/{esc(pipeline_id)}/data?{urlencode({"db": db.name})}">'
                f"{esc(db.name)}</a>"
                for db in databases
            )
            parts.append(f"<p><strong>Databases:</strong> {db_links}</p>")
            table_links = (
                " ".join(
                    f'<a href="/p/{esc(pipeline_id)}/data?'
                    f'{urlencode({"db": selected_db, "table": name})}">{esc(name)}</a>'
                    f" <span class='eco-muted'>({esc(kind)})</span>"
                    for name, kind in tables
                )
                or '<span class="eco-muted">No tables.</span>'
            )
            parts.append(f"<h2>Database: {esc(selected_db)}</h2><p>{table_links}</p>")
            selected_table = _first(query, "table")
            search = _first(query, "q")
            if selected_table:
                known_tables = {name for name, _kind in tables}
                if selected_table not in known_tables:
                    parts.append(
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
                    schema_md = (
                        registered.describe_markdown(dev_mode=ctx.dev_mode)
                        if registered is not None
                        else f"### `{selected_table}`"
                    )
                    parts.append(
                        f"<details><summary>Schema: {esc(selected_table)}</summary>"
                        f"{render_markdown(schema_md)}</details>"
                    )
                    columns_rows = _safe_query(
                        ctx,
                        selected_db,
                        f"PRAGMA table_info({_quote_ident(selected_table)})",
                    )
                    columns = [str(row[1]) for row in columns_rows]
                    rows: list[tuple[Any, ...]] = []
                    if columns:
                        quoted_table = _quote_ident(selected_table)
                        select_sql = f"SELECT * FROM {quoted_table}"  # noqa: S608 - allowlisted table identifier
                        params: list[Any] = []
                        if search:
                            clauses = [
                                f"CAST({_quote_ident(col)} AS TEXT) LIKE ?" for col in columns
                            ]
                            select_sql += " WHERE " + " OR ".join(clauses)
                            params.extend([f"%{search}%"] * len(columns))
                        select_sql += " LIMIT 200"
                        rows = _safe_query(ctx, selected_db, select_sql, params)
                    parts.append(
                        f'<form method="get" action="/p/{esc(pipeline_id)}/data">'
                        f'<input type="hidden" name="db" value="{esc(selected_db)}">'
                        f'<input type="hidden" name="table" value="{esc(selected_table)}">'
                        f'<input type="search" name="q" value="{esc(search)}"'
                        ' placeholder="Search rows"> <button type="submit">Search</button>'
                        "</form>"
                    )
                    parts.append(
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
        parts.append(
            render_blocks(
                [Callout("info", "No databases registered", "No tables to browse.")],
                ctx,
                pipeline_id=pipeline_id,
                lock_meta=lock_meta,
            )
        )
    downloads = []
    for asset_id, asset in iter_pipeline_assets(pipeline).items():
        if isinstance(asset, (LocalFile, LocalDir)):
            downloads.extend(ctx.list_downloads(asset_id))
    parts.append("<h2>Files &amp; downloads</h2>")
    if downloads:
        parts.append(
            render_blocks(
                [FileDownloadList(downloads)],
                ctx,
                pipeline_id=pipeline_id,
                lock_meta=lock_meta,
            )
        )
    else:
        parts.append('<p class="eco-muted">No downloadable LocalFile/LocalDir assets.</p>')
    return "\n".join(parts)


def render_topology(
    ctx: Any,
    *,
    pipeline_id: str,
    lock_meta: Mapping[str, Any] | None,
) -> str:
    pipeline = ctx.pipeline
    site = ctx.site_config
    blocks: list[Any] = [
        Callout(
            "info",
            "Identity",
            f"Organisation: {site.org_name}\nClient repo: {site.client_repo}\n"
            f"Engine repo: {site.eco_pipeline_repo}",
        )
    ]
    if site.rules:
        rules_rows = [(key, site.rules[key]) for key in sorted(site.rules)]
        blocks.append(MarkdownBlock("## Site rules"))
        blocks.append(DataTable(columns=["Rule", "Value"], rows=rules_rows))
    blocks.append(MarkdownBlock(pipeline.describe(dev_mode=ctx.dev_mode)))
    return render_blocks(blocks, ctx, pipeline_id=pipeline_id, lock_meta=lock_meta)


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
    lines = []
    for record in records:
        lines.append(
            f"{record.get('ts', '')} [{record.get('level', '')}]"
            f" {record.get('code', '')} {record.get('message', '')}".strip()
        )
    recent = "\n".join(lines)
    progress = [
        record
        for record in records
        if str(record.get("code", "")).startswith(("WORKFLOW_", "span_"))
    ][-10:]
    progress_lines = "\n".join(
        f"{record.get('code', '')} {record.get('message', '')}".strip() for record in progress
    )
    lock_class = "busy" if busy else "idle"
    return (
        f'<div id="live-panel" class="eco-live-panel"'
        f' hx-get="/p/{esc(pipeline_id)}/runs/live-panel"'
        f' hx-trigger="every 2s" hx-swap="outerHTML">'
        f'<p class="eco-lock {lock_class}">{esc(status)}</p>'
        f"<p><strong>Step progress</strong></p>"
        f'<div class="eco-log">{esc(progress_lines or "No active progress.")}</div>'
        f"<p><strong>Recent RunLog lines</strong></p>"
        f'<div class="eco-log">{esc(recent or "No run log records yet.")}</div>'
        "</div>"
    )


__all__ = [
    "render_data",
    "render_health",
    "render_live_panel",
    "render_topology",
    "render_workflows",
]
