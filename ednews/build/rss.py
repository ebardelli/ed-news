"""RSS feed rendering: research.rss, headlines.rss and the combined index.rss."""

from __future__ import annotations

import hashlib
import html
import logging
from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader, TemplateNotFound

from .. import config
from .dates import EPOCH, parse_date

COMBINED_FEED_LIMIT = 40

logger = logging.getLogger("ednews.build")


def _decode_html_entities(text: str | None) -> str:
    """Decode HTML entities from text so downstream XML escaping happens once."""
    if text is None:
        return ""
    return html.unescape(str(text))


def item_has_content(item: dict) -> bool:
    """Return True if the given feed/article-like item has any usable content.

    We treat an item as having content if at least one of title, link or
    content/abstract is present and non-empty after stripping.
    """
    if not item or not isinstance(item, dict):
        return False
    title = (item.get("title") or "").strip()
    link = (item.get("link") or "").strip()
    content = (item.get("content") or item.get("abstract") or "").strip()
    return bool(title or link or content)


def _make_rss_description(item: dict, paragraphs: bool = True) -> str:
    """Return a compact HTML description string for RSS from an item dict.

    Prefers abstract over content, includes an optional source line, and
    renders similar items as a bulleted list. With ``paragraphs`` each block
    is wrapped in ``<p>``; otherwise blocks are separated by blank lines
    (the combined index.rss format).
    """
    parts = []
    src = item.get("source")
    if src:
        line = f"<strong>Source:</strong> {src}"
        parts.append(f"<p>{line}</p>" if paragraphs else line)

    main = str(item.get("abstract") or item.get("content") or "").strip()
    if main:
        parts.append(f"<p>{main}</p>" if paragraphs else main)

    sims_li = []
    for s in item.get("similar_headlines") or []:
        label = (s.get("title") or s.get("text") or "").strip()
        if not label:
            continue
        if s.get("link"):
            sims_li.append(f"<li><a href=\"{s.get('link')}\">{label}</a></li>")
        else:
            sims_li.append(f"<li>{label}</li>")
    if sims_li:
        heading = "<p><strong>Related:</strong></p>" if paragraphs else "<strong>Related:</strong>"
        parts.append(heading + "\n<ul>" + "\n".join(sims_li) + "</ul>")

    return ("\n" if paragraphs else "\n\n").join(parts).strip()


def _make_guid(item: dict) -> str:
    """Stable RSS guid: hash of the link, else title|published|content."""
    key = item.get("link") or (
        f"{item.get('title') or ''}|{item.get('published') or ''}|{item.get('content') or ''}"
    )
    return hashlib.sha1(str(key).encode("utf-8")).hexdigest()


def _feed_meta(title: str, build_time: str | None) -> dict[str, Any]:
    return {
        "title": title,
        "link": config.FEED_SITE_LINK,
        "description": title,
        "last_build_date": build_time,
        "pub_date": build_time,
    }


def _similar_articles_as_items(sims: list[dict]) -> list[dict]:
    """Convert similar_articles (doi/title/abstract) to the generic RSS shape."""
    return [
        {
            "title": s.get("title"),
            "text": s.get("abstract"),
            "link": ("https://doi.org/" + s["doi"]) if s.get("doi") else None,
            "distance": s.get("distance"),
        }
        for s in sims
    ]


def _article_rss_item(a: dict, paragraphs: bool = True) -> dict:
    it = dict(a)
    it["title"] = _decode_html_entities(a.get("title"))
    raw: dict = a["raw"] if isinstance(a.get("raw"), dict) else {}
    src = a.get("source") or a.get("feed_title") or raw.get("source")
    if src:
        it["source"] = src
    it["content"] = a.get("content") or a.get("abstract") or ""
    it["similar_headlines"] = a.get("similar_headlines") or _similar_articles_as_items(
        a.get("similar_articles") or []
    )
    it["published_dt"] = parse_date(raw.get("published") if raw else a.get("published")) or EPOCH
    it["rss_description"] = _make_rss_description(it, paragraphs=paragraphs)
    return it


def _headline_rss_item(h: dict, paragraphs: bool = True) -> dict:
    raw: dict = h["raw"] if isinstance(h.get("raw"), dict) else {}
    # headlines.rss labels untitled items; the combined feed leaves them blank.
    default_title = "Untitled" if paragraphs else ""
    item = {
        "title": _decode_html_entities(h.get("title") or default_title),
        "link": h.get("link") or "",
        "content": h.get("text") or "",
        "abstract": None,
        "published": h.get("published") or None,
        "published_dt": parse_date(raw.get("published") if raw else h.get("published")) or EPOCH,
        "source": h.get("feed_title") or h.get("source") or None,
        "similar_headlines": h.get("similar_headlines") or [],
    }
    item["rss_description"] = _make_rss_description(item, paragraphs=paragraphs)
    return item


def _with_guids(items: list[dict]) -> list[dict]:
    for it in items:
        if not it.get("guid"):
            it["guid"] = _make_guid(it)
    return items


def render_rss_feeds(
    ctx: dict[str, Any], out_dir: Path, templates_dir: Path, rss_articles: list[dict]
) -> None:
    """Write research.rss, headlines.rss and the combined index.rss.

    ``rss_articles`` feeds research.rss and index.rss; headlines come from
    ``ctx["news_headlines"]``.
    """
    env = Environment(loader=FileSystemLoader(str(templates_dir)))
    try:
        tpl_index = env.get_template("index.rss.jinja2")
    except TemplateNotFound:
        logger.warning("index.rss.jinja2 not found in %s; skipping RSS feeds", templates_dir)
        return

    def template_or_index(name: str):
        try:
            return env.get_template(name)
        except TemplateNotFound:
            return tpl_index

    tpl_research = template_or_index("research.rss.jinja2")
    tpl_headlines = template_or_index("headlines.rss.jinja2")
    build_time = ctx.get("build_time")

    headlines = ctx.get("news_headlines") or []

    # research.rss
    research_items = [
        _article_rss_item(a) for a in rss_articles if item_has_content(a)
    ][: config.ARTICLES_DEFAULT_LIMIT]
    _write(
        out_dir / "research.rss",
        tpl_research.render(
            {**_feed_meta(config.FEED_TITLE_ARTICLES, build_time), "research": _with_guids(research_items)}
        ),
    )

    # headlines.rss
    headline_items = [
        it for it in (_headline_rss_item(h) for h in headlines) if item_has_content(it)
    ][: config.HEADLINES_DEFAULT_LIMIT]
    _write(
        out_dir / "headlines.rss",
        tpl_headlines.render(
            {**_feed_meta(config.FEED_TITLE_HEADLINES, build_time), "articles": _with_guids(headline_items)}
        ),
    )
    logger.info(
        "articles_items_count=%d headlines_items_count=%d",
        len(research_items),
        len(headline_items),
    )

    # index.rss: articles + headlines merged newest-first
    merged = [
        it
        for it in (
            [_article_rss_item(a, paragraphs=False) for a in rss_articles]
            + [_headline_rss_item(h, paragraphs=False) for h in headlines]
        )
        if item_has_content(it)
    ]
    merged.sort(key=lambda x: x["published_dt"], reverse=True)
    combined = _with_guids(merged[:COMBINED_FEED_LIMIT])
    logger.info("combined_items_count=%d", len(combined))
    _write(
        out_dir / "index.rss",
        tpl_index.render(
            {**_feed_meta(config.FEED_TITLE_COMBINED, build_time), "articles": combined, "research": combined}
        ),
    )


def _write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    logger.info("wrote %s", path)
