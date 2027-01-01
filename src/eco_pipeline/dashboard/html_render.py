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
) -> str:
    """Render one typed ConfigField input with label, required marker and help text."""
    input_name = esc(name or field.name)
    label = f"{esc(field.name)}{' *' if field.required else ''}"
    required_attr = " required" if field.required and field.type != "bool" else ""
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
            f'<select id="field-{input_name}" name="{input_name}"{required_attr}>'
            + "".join(options)
            + "</select>"
        )
    elif field.type == "bool":
        checked = " checked" if _truthy(value) else ""
        control = (
            f'<input type="hidden" name="{input_name}" value="false">'
            f'<input id="field-{input_name}" type="checkbox" name="{input_name}"'
            f' value="true"{checked}>'
        )
    elif field.type == "int":
        control = (
            f'<input id="field-{input_name}" type="number" step="1" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    elif field.type == "float":
        control = (
            f'<input id="field-{input_name}" type="number" step="any" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    elif field.type == "date":
        control = (
            f'<input id="field-{input_name}" type="date" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    else:
        control = (
            f'<input id="field-{input_name}" type="text" name="{input_name}"'
            f' value="{esc(value_text)}"{required_attr}>'
        )
    description = f"<small>{esc(field.description)}</small>" if field.description else ""
    return (
        f'<div class="eco-field"><label for="field-{input_name}">{label}{control}</label>'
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
) -> str:
    if tab_id is None:
        return ""
    src = f"/p/{esc(pipeline_id)}/images/{esc(tab_id)}/{esc(card.image_id)}"
    alt = card.alt or card.title
    classes = "eco-image-card full-width" if card.full_width else "eco-image-card"
    caption = f"<figcaption>{esc(card.caption)}</figcaption>" if card.caption else ""
    return (
        f'<figure class="{classes}">'
        f'<a href="{src}" target="_blank" rel="noopener noreferrer">'
        f'<img src="{src}" alt="{esc(alt)}" loading="lazy"></a>'
        f"<figcaption><strong>{esc(card.title)}</strong> {caption}</figcaption>"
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
        style_class = "secondary" if shortcut.style == "secondary" else ""
        buttons.append(
            f'<form method="post" action="{action}" class="eco-inline-form"{confirm}>'
            f"{hidden}"
            f'<button type="submit" class="{style_class}"{disabled}>'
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
        gallery_cards = "".join(
            _render_image_card(card, pipeline_id=pipeline_id, tab_id=tab_id) for card in block.cards
        )
        return f'<div class="eco-images">{gallery_cards}</div>'
    if isinstance(block, MarkdownBlock):
        return f'<div class="eco-markdown">{render_markdown(block.markdown)}</div>'
    if isinstance(block, DataTable):
        headers = "".join(f"<th>{esc(col)}</th>" for col in block.columns)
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
            f'<div class="eco-copyable"><p><strong>{esc(block.label)}</strong></p>'
            f'<div class="eco-copy"><pre>{esc(block.text)}</pre>'
            f'<button type="button" data-copy="{esc(block.text)}">Copy</button></div></div>'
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
                f'<a class="eco-pill" href="{esc(safe_url)}" target="_blank"'
                f' rel="noopener noreferrer">{esc(label_text)}</a>'
            )
        return f'<div class="eco-actions">{"".join(links)}</div>'
    if isinstance(block, Callout):
        body = f"<p>{esc(block.body).replace(chr(10), '<br>')}</p>" if block.body else ""
        return (
            f'<div class="eco-callout {esc(block.kind)}">'
            f"<strong>{esc(block.title)}</strong>{body}</div>"
        )
    if isinstance(block, ActionForm):
        if tab_id is None:
            return ""
        fields = "".join(render_config_field(field, field.default) for field in block.fields)
        action = f"/p/{esc(pipeline_id)}/tabs/{esc(tab_id)}/action/{esc(block.action_id)}"
        disabled = " disabled" if (block.require_lock and lock_busy) else ""
        confirm = ""
        if not effective_dev:
            msg = f"Submit {block.title} in PRODUCTION?"
            confirm = f' data-confirm="{esc(msg)}" hx-confirm="{esc(msg)}"'
        return (
            f'<form method="post" action="{action}" class="eco-action-form"{confirm}>'
            f"<h3>{esc(block.title)}</h3>{fields}"
            f'<button type="submit"{disabled}>{esc(block.submit_label)}</button></form>'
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
    logo = site_config.logo_path
    show_logo = logo is not None and Path(logo).is_file()
    logo_html = (
        f'<img src="/p/{esc(pipeline_id)}/brand/logo" alt="{esc(site_config.org_name)} logo">'
        if show_logo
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
        cls = "active" if active else ""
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
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(title)} · {esc(safe_title)}</title>
<link rel="stylesheet" href="/static/pico.min.css">
<link rel="stylesheet" href="/static/dashboard.css">
<script src="/static/htmx.min.js" defer></script>
<script src="/static/mermaid.min.js" defer></script>
<script src="/static/dashboard.js" defer></script>
</head>
<body{style_attr}>
<header class="eco-topbar">
  <a class="eco-brand" href="/p/{esc(pipeline_id)}">{logo_html}<span>{esc(safe_title)}</span></a>
  <span class="eco-mode {mode_class}">{mode_label}</span>
  <form method="post" action="/p/{esc(pipeline_id)}/mode" class="eco-inline-form"{mode_confirm}>
    <input type="hidden" name="next_mode" value="{next_mode}">
    <button type="submit" class="secondary">{esc(mode_button)}</button>
  </form>
  <span class="eco-lock {"busy" if lock_busy else ""}">{esc(lock_text)}</span>
  <nav class="eco-switcher" aria-label="Pipeline switcher">{switcher_links}</nav>
</header>
<div class="eco-banner {mode_class}">{esc(banner_text)}</div>
<nav class="eco-nav" aria-label="Pipeline tabs">{nav_links}</nav>
<main id="main-content">
{content}
</main>
</body>
</html>"""


def render_error_page(status: int, message: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Error {status}</title>
<link rel="stylesheet" href="/static/pico.min.css">
<link rel="stylesheet" href="/static/dashboard.css">
</head>
<body>
<main>
<h1>Error {status}</h1>
<p>{esc(message)}</p>
<p><a href="/">Return to dashboard</a></p>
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
