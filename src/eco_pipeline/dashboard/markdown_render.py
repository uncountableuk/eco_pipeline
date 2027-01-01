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

    renderer.rules["fence"] = _fence
    return md


_RENDERER = _build_renderer()


def render_markdown(text: str) -> str:
    """Render GFM Markdown safely, turning Mermaid fences into browser diagrams."""
    if not text:
        return ""
    return cast(str, _RENDERER.render(text))


__all__ = ["render_markdown"]
