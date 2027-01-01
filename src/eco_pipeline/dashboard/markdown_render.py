"""Governed GFM Markdown renderer for dashboard content.

This is the only module allowed to import a third-party runtime package
(``markdown_it``); the AST guard in ``tests/test_dependency_guard.py``
enforces that boundary. Raw HTML is disabled and fenced ``mermaid`` blocks
become ``<pre class="mermaid">`` elements rendered offline in the browser.
"""

from __future__ import annotations

import html
from typing import Any, cast

from markdown_it import MarkdownIt
from markdown_it.token import Token


def _build_renderer() -> MarkdownIt:
    md = MarkdownIt("commonmark", {"html": False, "typographer": False}).enable("table")
    renderer = cast(Any, md.renderer)
    default_fence = renderer.fence

    def _fence(
        tokens: Any,
        idx: int,
        options: Any,
        env: Any,
    ) -> str:
        token = tokens[idx]
        if not isinstance(token, Token):
            return cast(str, default_fence(tokens, idx, options, env))
        info = (token.info or "").strip().split()
        if info and info[0].lower() == "mermaid":
            body = html.escape(token.content)
            return f'<div class="mermaid-diagram"><pre class="mermaid">{body}</pre></div>\n'
        return cast(str, default_fence(tokens, idx, options, env))

    def _link_open(tokens: Any, idx: int, options: Any, env: Any) -> str:
        token = tokens[idx]
        href = str(token.attrGet("href") or "")
        attrs = [f'href="{html.escape(href, quote=True)}"']
        if href.startswith(("http://", "https://")):
            attrs.extend(['target="_blank"', 'rel="noopener noreferrer"'])
        title = token.attrGet("title")
        if title:
            attrs.append(f'title="{html.escape(str(title), quote=True)}"')
        return f"<a {' '.join(attrs)}>"

    renderer.rules["fence"] = _fence
    renderer.rules["link_open"] = _link_open
    return md


_RENDERER = _build_renderer()


def render_markdown(text: str) -> str:
    """Render GFM Markdown safely, turning Mermaid fences into browser diagrams."""
    if not text:
        return ""
    rendered = cast(str, _RENDERER.render(text))
    # Permit a tiny, attribute-free line-break tag in table cells; raw HTML
    # remains disabled so all other markup stays escaped.
    return (
        rendered.replace("&lt;br&gt;", "<br>")
        .replace("&lt;br/&gt;", "<br>")
        .replace("&lt;br /&gt;", "<br>")
    )


__all__ = ["render_markdown"]
