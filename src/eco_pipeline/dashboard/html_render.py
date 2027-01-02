"""HTML5 + HTMX page/block/ConfigField assembler (html.escape enforced)."""

from __future__ import annotations

import html
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import quote

from eco_pipeline.config import ConfigField
from eco_pipeline.dashboard.blocks import (
    ActionForm,
    Callout,
    CopyableText,
    DataTable,
    ExternalLinkBar,
    FileDownloadList,
    FilterBar,
    ImageCard,
    ImageGallery,
    MarkdownBlock,
    MetricGrid,
    RawHTML,
    Section,
    UIBlock,
    WorkflowActionBar,
)
from eco_pipeline.dashboard.markdown_render import render_markdown

_SAFE_COLOR_RE = re.compile(r"^(?:#[0-9A-Fa-f]{3,8}|[A-Za-z]+|(?:rgb|hsl)a?\([0-9.,%\s]+\))$")
_TRUTHY = frozenset({"1", "true", "yes", "on"})


def esc(value: Any) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in _TRUTHY


def _safe_color(value: str | None) -> str | None:
    if not value:
        return None
    text = value.strip()
    if _SAFE_COLOR_RE.match(text):
        return text
    return None


def _field_value_text(field: ConfigField, value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    return str(value)


def render_config_field(
    field: ConfigField,
    value: Any,
    *,
    name: str | None = None,
    dom_id: str | None = None,
) -> str:
    """Render one typed ConfigField input with label, required marker and help text."""
    field_type = str(field.type)
    input_name = esc(name or field.name)
    input_id = esc(dom_id or f"field-{name or field.name}")
    label = f"{esc(field.name)}"
    if field.required:
        label += ' <span class="eco-required" aria-hidden="true">*</span>'
    required_attr = " required" if field.required and field_type != "bool" else ""
    value_text = _field_value_text(field, value)
    if field.choices is not None:
        options: list[str] = ['<option value="">-- choose --</option>']
        for choice in field.choices:
            choice_text = str(choice)
            selected = " selected" if value_text == choice_text else ""
            options.append(
                f'<option value="{esc(choice_text)}"{selected}>{esc(choice_text)}</option>'
            )
        control = (
            f'<select id="{input_id}" name="{input_name}"{required_attr}>'
            + "".join(options)
            + "</select>"
        )
    elif field_type == "bool":
        checked = " checked" if _truthy(value) else ""
        control = (
            f'<input type="hidden" name="{input_name}" value="false">'
            f'<span class="eco-checkbox-wrap">'
            f'<input id="{input_id}" type="checkbox" name="{input_name}"'
            f' value="true"{checked}>'
            "</span>"
        )
    elif field_type == "int":
        control = (
            f'<input id="{input_id}" type="number" step="1" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    elif field_type == "float":
        control = (
            f'<input id="{input_id}" type="number" step="any" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    elif field_type == "date":
        control = (
            f'<input id="{input_id}" type="date" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    else:
        control = (
            f'<input id="{input_id}" type="text" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    description = (
        f'<p class="eco-field-help">{esc(field.description)}</p>' if field.description else ""
    )
    required_mark = ' <span class="eco-visually-hidden">(required)</span>' if field.required else ""
    return (
        f'<div class="eco-field eco-field-{esc(field_type)}">'
        f'<div class="eco-field-head">'
        f'<label for="{input_id}">{label}{required_mark}</label>'
        f'<span class="eco-field-type">{esc(field_type)}</span>'
        "</div>"
        f'<div class="eco-field-control">{control}</div>'
        f"{description}</div>"
    )


def collect_image_ids(blocks: Sequence[UIBlock]) -> set[str]:
    ids: set[str] = set()
    for block in blocks:
        if isinstance(block, ImageGallery):
            for card in block.cards:
                ids.add(card.image_id)
        elif isinstance(block, Section):
            ids.update(collect_image_ids(block.blocks))
    return ids


def _render_image_card(
    card: ImageCard,
    *,
    pipeline_id: str,
    tab_id: str | None,
    query_string: str = "",
) -> str:
    if tab_id is None:
        return ""
    src = f"/p/{esc(pipeline_id)}/images/{esc(tab_id)}/{esc(card.image_id)}"
    if query_string:
        src = f"{src}?{esc(query_string)}"
    alt = card.alt or card.title
    classes = "eco-image-card full-width" if card.full_width else "eco-image-card"
    caption = f"<figcaption>{esc(card.caption)}</figcaption>" if card.caption else ""
    return (
        f'<figure class="{classes}">'
        f'<a class="eco-image-link" href="{src}" target="_blank" rel="noopener noreferrer">'
        f'<img src="{src}" alt="{esc(alt)}" loading="lazy"></a>'
        f"<figcaption><strong>{esc(card.title)}</strong> {caption}"
        f'<a class="eco-image-download" href="{src}" download="{esc(card.image_id)}">'
        "Download image</a></figcaption>"
        f"</figure>"
    )


def _render_workflow_action_bar(
    block: WorkflowActionBar,
    *,
    pipeline_id: str,
    lock_busy: bool,
    dev_mode: bool,
) -> str:
    buttons: list[str] = []
    for shortcut in block.shortcuts:
        action = f"/p/{esc(pipeline_id)}/workflows/{esc(shortcut.workflow)}/run"
        hidden = "".join(
            f'<input type="hidden" name="{esc(key)}" value="{esc(shortcut.overrides[key])}">'
            for key in sorted(shortcut.overrides)
        )
        confirm = ""
        if not dev_mode:
            msg = f"Run workflow {shortcut.workflow} in PRODUCTION?"
            confirm = f' data-confirm="{esc(msg)}" hx-confirm="{esc(msg)}"'
        disabled = " disabled" if lock_busy else ""
        style_class = "secondary" if shortcut.style == "secondary" else "primary"
        buttons.append(
            f'<form method="post" action="{action}" class="eco-inline-form"{confirm}>'
            f"{hidden}"
            f'<button type="submit" class="eco-btn {style_class}"{disabled}>'
            f"{esc(shortcut.label)}</button></form>"
        )
    return f'<div class="eco-actions">{"".join(buttons)}</div>'


def render_block(
    block: UIBlock,
    ctx: Any,
    *,
    pipeline_id: str,
    tab_id: str | None = None,
    lock_meta: Mapping[str, Any] | None = None,
    dev_mode: bool | None = None,
) -> str:
    """Render one UIBlock to escaped HTML in the active pipeline context."""
    effective_dev = ctx.dev_mode if dev_mode is None else dev_mode
    lock_busy = bool(lock_meta)
    if isinstance(block, WorkflowActionBar):
        return _render_workflow_action_bar(
            block, pipeline_id=pipeline_id, lock_busy=lock_busy, dev_mode=effective_dev
        )
    if isinstance(block, MetricGrid):
        cards = []
        for metric in block.metrics:
            subtitle = (
                f'<div class="eco-muted">{esc(metric.subtitle)}</div>' if metric.subtitle else ""
            )
            cards.append(
                f'<div class="eco-metric tone-{esc(metric.tone)}">'
                f'<div class="label">{esc(metric.label)}</div>'
                f'<div class="value">{esc(metric.value)}</div>{subtitle}</div>'
            )
        return f'<div class="eco-grid">{"".join(cards)}</div>'
    if isinstance(block, ImageGallery):
        query_string = str(getattr(ctx, "query_string", "") or "")
        gallery_cards = "".join(
            _render_image_card(
                card,
                pipeline_id=pipeline_id,
                tab_id=tab_id,
                query_string=query_string,
            )
            for card in block.cards
        )
        return f'<div class="eco-images">{gallery_cards}</div>'
    if isinstance(block, MarkdownBlock):
        return f'<div class="eco-markdown">{render_markdown(block.markdown)}</div>'
    if isinstance(block, DataTable):
        headers = "".join(f'<th scope="col">{esc(col)}</th>' for col in block.columns)
        if block.rows:
            rows = "".join(
                "<tr>" + "".join(f"<td>{esc(cell)}</td>" for cell in row) + "</tr>"
                for row in block.rows
            )
        else:
            rows = (
                f'<tr><td colspan="{max(1, len(block.columns))}" class="eco-muted">'
                f"{esc(block.empty_message)}</td></tr>"
            )
        return (
            '<div class="eco-table-wrap"><table>'
            f"<thead><tr>{headers}</tr></thead><tbody>{rows}</tbody></table></div>"
        )
    if isinstance(block, CopyableText):
        return (
            f'<div class="eco-copyable"><p class="eco-copyable-label"><strong>{esc(block.label)}'
            f"</strong></p>"
            f'<div class="eco-copy"><pre>{esc(block.text)}</pre>'
            f'<button type="button" class="eco-btn secondary eco-copy-button"'
            f' data-copy="{esc(block.text)}">Copy</button></div></div>'
        )
    if isinstance(block, FileDownloadList):
        links = []
        for item in block.files:
            href = (
                f"/p/{esc(pipeline_id)}/files/download"
                f"?root={quote(item.asset_id, safe='')}&path={quote(item.rel_path, safe='')}"
            )
            label = item.label or item.rel_path
            description = (
                f'<div class="eco-muted">{esc(item.description)}</div>' if item.description else ""
            )
            links.append(
                f'<div class="eco-download-item"><a href="{href}">{esc(label)}</a>'
                f"{description}</div>"
            )
        body = "".join(links) or '<p class="eco-muted">No downloads available.</p>'
        return f'<div class="eco-downloads">{body}</div>'
    if isinstance(block, ExternalLinkBar):
        links = []
        for url, label_text in block.links:
            safe_url = url if url.startswith(("http://", "https://")) else "#"
            links.append(
                f'<a class="eco-pill eco-external-link" href="{esc(safe_url)}" target="_blank"'
                f' rel="noopener noreferrer">{esc(label_text)}</a>'
            )
        return f'<div class="eco-actions">{"".join(links)}</div>'
    if isinstance(block, Callout):
        body = f"<p>{esc(block.body).replace(chr(10), '<br>')}</p>" if block.body else ""
        return (
            f'<div class="eco-callout {esc(block.kind)}">'
            f"<strong>{esc(block.title)}</strong>{body}</div>"
        )
    if isinstance(block, FilterBar):
        if tab_id is None:
            return ""
        field_html: list[str] = []
        for field in block.fields:
            getter = getattr(ctx, "query_param", None)
            raw_value = getter(field.name) if callable(getter) else None
            value: Any = field.default if raw_value is None else raw_value
            if field.type == "bool" and isinstance(value, str):
                value = value.strip().lower() in _TRUTHY
            field_html.append(
                render_config_field(
                    field,
                    value,
                    dom_id=f"filter-{tab_id}-{field.name}",
                )
            )
        action = f"/p/{esc(pipeline_id)}/tabs/{esc(tab_id)}"
        heading = f"<h3>{esc(block.title)}</h3>" if block.title else ""
        return (
            f'<form method="get" action="{action}" class="eco-form eco-filter-bar">'
            f"{heading}"
            f'<div class="eco-form-grid">{"".join(field_html)}</div>'
            '<div class="eco-form-actions">'
            f'<button type="submit" class="eco-btn secondary">{esc(block.submit_label)}</button>'
            "</div></form>"
        )
    if isinstance(block, ActionForm):
        if tab_id is None:
            return ""
        fields = "".join(
            render_config_field(
                field,
                field.default,
                dom_id=f"action-{block.action_id}-{field.name}",
            )
            for field in block.fields
        )
        action = f"/p/{esc(pipeline_id)}/tabs/{esc(tab_id)}/action/{esc(block.action_id)}"
        disabled = " disabled" if (block.require_lock and lock_busy) else ""
        confirm = ""
        if not effective_dev:
            msg = f"Submit {block.title} in PRODUCTION?"
            confirm = f' data-confirm="{esc(msg)}" hx-confirm="{esc(msg)}"'
        return (
            f'<form method="post" action="{action}" class="eco-form eco-action-form"{confirm}>'
            f"<h3>{esc(block.title)}</h3>"
            f'<div class="eco-form-grid">{fields}</div>'
            f'<div class="eco-form-actions">'
            f'<button type="submit" class="eco-btn primary"{disabled}>'
            f"{esc(block.submit_label)}</button></div></form>"
        )
    if isinstance(block, Section):
        inner = render_blocks(
            block.blocks,
            ctx,
            pipeline_id=pipeline_id,
            tab_id=tab_id,
            lock_meta=lock_meta,
            dev_mode=effective_dev,
        )
        if block.collapsible:
            open_attr = " open" if block.open_by_default else ""
            return (
                f'<details class="eco-section"{open_attr}>'
                f"<summary>{esc(block.title)}</summary>{inner}</details>"
            )
        return f'<section class="eco-section"><h3>{esc(block.title)}</h3>{inner}</section>'
    if isinstance(block, RawHTML):
        return block.html
    raise TypeError(f"unsupported UIBlock type: {type(block).__name__}")


def render_blocks(
    blocks: Sequence[UIBlock],
    ctx: Any,
    *,
    pipeline_id: str,
    tab_id: str | None = None,
    lock_meta: Mapping[str, Any] | None = None,
    dev_mode: bool | None = None,
) -> str:
    if isinstance(blocks, (str, bytes)):
        raise TypeError("blocks must be a sequence of UIBlock instances")
    return "\n".join(
        render_block(
            block,
            ctx,
            pipeline_id=pipeline_id,
            tab_id=tab_id,
            lock_meta=lock_meta,
            dev_mode=dev_mode,
        )
        for block in blocks
    )


def _repo_link(repo: str) -> str:
    if not repo:
        return ""
    return (
        f'<a href="https://github.com/{esc(repo)}" target="_blank" rel="noopener noreferrer">'
        f"{esc(repo)}</a>"
    )


def render_page(
    *,
    title: str,
    pipeline_id: str,
    pipeline: Any,
    dev_mode: bool,
    site_config: Any,
    nav_items: Sequence[tuple[str, str, bool]],
    switcher_items: Sequence[tuple[str, str, bool]],
    content: str,
    lock_meta: Mapping[str, Any] | None = None,
) -> str:
    """Assemble one complete branded dashboard page."""
    safe_title = site_config.pipeline_title or site_config.org_name or "Dashboard"
    org_name = site_config.org_name or ""
    logo = site_config.logo_path
    show_logo = logo is not None and Path(logo).is_file()
    logo_html = (
        f'<img src="/p/{esc(pipeline_id)}/brand/logo" alt="{esc(org_name)} logo">'
        if show_logo
        else ""
    )
    favicon_html = f'<link rel="icon" href="/p/{esc(pipeline_id)}/brand/logo">' if show_logo else ""
    org_html = (
        f'<span class="eco-brand-org">{esc(org_name)}</span>'
        if org_name and org_name != safe_title
        else ""
    )
    mode_label = "DEV SANDBOX" if dev_mode else "PRODUCTION"
    mode_class = "dev" if dev_mode else "prod"
    if dev_mode:
        banner_text = (
            "DEV SANDBOX — reads/writes .dev_sandbox DBs, pipeline_config.dev.sqlite"
            " & dev cloud folders. Production untouched."
        )
        next_mode = "prod"
        mode_button = "Switch to PRODUCTION"
        mode_confirm = (
            ' data-confirm="Switch to PRODUCTION? Production runs publish to GitHub'
            ' Releases and production cloud folders."'
        )
    else:
        banner_text = "PRODUCTION — publishes to GitHub Releases & production cloud folders."
        next_mode = "dev"
        mode_button = "Switch to DEV SANDBOX"
        mode_confirm = ""
    lock_busy = bool(lock_meta)
    if lock_meta:
        owner_pipeline = lock_meta.get("pipeline_id")
        workflow = lock_meta.get("workflow") or "unknown workflow"
        if owner_pipeline:
            lock_text = f"Busy — Running {owner_pipeline} / {workflow}"
        else:
            lock_text = f"Busy — Running {workflow}"
    else:
        lock_text = "Idle"
    current_attr = ' aria-current="page"'

    def _nav_link(label: str, href: str, active: bool) -> str:
        cls = "eco-link active" if active else "eco-link"
        current = current_attr if active else ""
        return f'<a href="{esc(href)}" class="{cls}"{current}>{esc(label)}</a>'

    switcher_links = "".join(
        _nav_link(label, href, active) for label, href, active in switcher_items
    )
    nav_links = "".join(_nav_link(label, href, active) for label, href, active in nav_items)
    style_parts: list[str] = []
    primary = _safe_color(site_config.primary_color)
    accent = _safe_color(site_config.accent_color)
    if primary:
        style_parts.append(f"--eco-accent: {primary}")
    if accent:
        style_parts.append(f"--pico-primary: {accent}")
    style_attr = f' style="{esc("; ".join(style_parts))}"' if style_parts else ""
    client_repo = _repo_link(str(getattr(site_config, "client_repo", "") or ""))
    engine_repo = _repo_link(str(getattr(site_config, "eco_pipeline_repo", "") or ""))
    footer_links = " · ".join(part for part in (client_repo, engine_repo) if part)
    footer_html = (
        f'<footer class="eco-footer"><div class="eco-footer-inner">'
        f"<span>{esc(org_name)} · {esc(safe_title)}</span>"
        f'<span class="eco-footer-links">{footer_links}</span>'
        "</div></footer>"
        if footer_links
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en" data-theme="light">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(title)} · {esc(safe_title)}</title>
{favicon_html}
<link rel="stylesheet" href="/static/pico.min.css">
<link rel="stylesheet" href="/static/dashboard.css">
<script src="/static/htmx.min.js" defer></script>
<script src="/static/mermaid.min.js" defer></script>
<script src="/static/dashboard.js" defer></script>
</head>
<body{style_attr}>
<a class="eco-skip-link" href="#main-content">Skip to main content</a>
<header class="eco-topbar" role="banner">
  <div class="eco-topbar-inner">
    <a class="eco-brand" href="/p/{esc(pipeline_id)}" aria-label="{esc(safe_title)} home">
      {logo_html}
      <span class="eco-brand-text">
        <span class="eco-brand-title">{esc(safe_title)}</span>
        {org_html}
      </span>
    </a>
    <div class="eco-topbar-controls">
      <nav class="eco-switcher" aria-label="Pipeline switcher">
        <span class="eco-switcher-label">Pipelines</span>
        {switcher_links}
      </nav>
      <span class="eco-mode {mode_class}" title="Active environment">{mode_label}</span>
      <form method="post" action="/p/{esc(pipeline_id)}/mode"
            class="eco-inline-form eco-mode-form"{mode_confirm}>
        <input type="hidden" name="next_mode" value="{next_mode}">
        <button type="submit" class="eco-btn secondary eco-btn-sm">{esc(mode_button)}</button>
      </form>
      <span class="eco-lock {"busy" if lock_busy else "idle"}" role="status"
            aria-live="polite">{esc(lock_text)}</span>
    </div>
  </div>
</header>
<div class="eco-banner {mode_class}" role="status"><div
  class="eco-banner-inner">{esc(banner_text)}</div></div>
<nav class="eco-nav" aria-label="Pipeline tabs"><div class="eco-nav-inner">{nav_links}</div></nav>
<main id="main-content" class="eco-main" tabindex="-1">
{content}
</main>
{footer_html}
</body>
</html>"""


def render_error_page(status: int, message: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en" data-theme="light">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Error {status}</title>
<link rel="stylesheet" href="/static/pico.min.css">
<link rel="stylesheet" href="/static/dashboard.css">
</head>
<body class="eco-error-body">
<main class="eco-error-main">
  <div class="eco-card eco-error-card">
    <p class="eco-eyebrow">Dashboard error</p>
    <h1>Error {status}</h1>
    <p>{esc(message)}</p>
    <p><a class="eco-btn primary" href="/">Return to dashboard</a></p>
  </div>
</main>
</body>
</html>"""


__all__ = [
    "collect_image_ids",
    "esc",
    "render_block",
    "render_blocks",
    "render_config_field",
    "render_error_page",
    "render_page",
]
