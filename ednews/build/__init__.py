"""Build utilities for ed-news.

Renders the static site from the SQLite database: loads site metadata and
recent articles/headlines, attaches embedding-based "similar items", renders
the HTML/RSS templates, copies static assets and exports selected tables to
Parquet.

Failure policy: optional pieces (embeddings / sqlite-vec, the parquet export,
missing tables in a fresh database) degrade gracefully with a logged warning.
Anything else propagates so a broken build fails loudly instead of publishing
a site with silently empty sections.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from jinja2 import Environment, FileSystemLoader

from .. import config
from .dates import format_short_date, parse_date
from .parquet import export_db_parquet
from .readers import read_articles, read_firehose_by_source, read_news_headlines
from .rss import item_has_content, render_rss_feeds
from .similarity import (
    attach_similar_articles,
    attach_similar_headlines,
    get_similar_articles_by_doi,
    _log_headline_stats,
)

__all__ = [
    "attach_similar_articles",
    "attach_similar_headlines",
    "build",
    "copy_static",
    "export_db_parquet",
    "format_short_date",
    "get_similar_articles_by_doi",
    "item_has_content",
    "load_site_metadata",
    "parse_date",
    "read_articles",
    "read_firehose_by_source",
    "read_news_headlines",
    "render_rss_feeds",
    "render_templates",
]

# Build output directory
BUILD_DIR = Path("build")
# Package-relative template/static dirs, falling back to top-level paths in
# dev checkouts.
PKG_DIR = Path(__file__).parent.parent
TEMPLATES_DIR = (
    (PKG_DIR / "templates") if (PKG_DIR / "templates").exists() else Path("templates")
)
STATIC_DIR = (PKG_DIR / "static") if (PKG_DIR / "static").exists() else Path("static")
# Module-level so tests (and callers) can repoint them with monkeypatch.
FEEDS_FILE = config.RESEARCH_JSON
DB_FILE = config.DB_PATH

DEFAULT_SITE_TITLE = "Latest Research Articles in Education"
SITE_TZ = ZoneInfo("America/Los_Angeles")

logger = logging.getLogger("ednews.build")


# ---------------------------------------------------------------------------
# Site metadata, templates, static files
# ---------------------------------------------------------------------------


def load_site_metadata(feeds_path: Path) -> dict[str, Any]:
    """Site title and feed list from research.json."""
    if not feeds_path.exists():
        return {"title": DEFAULT_SITE_TITLE, "feeds": []}
    data = json.loads(feeds_path.read_text(encoding="utf-8"))
    feeds = [
        {
            "id": key,
            "title": info.get("title", key),
            "link": info.get("link", ""),
            "feed": info.get("feed", ""),
        }
        for key, info in (data.get("feeds") or {}).items()
    ]
    return {"title": data.get("title", DEFAULT_SITE_TITLE), "feeds": feeds}


def render_templates(context, out_dir: Path):
    """Render every ``*.jinja2`` template in TEMPLATES_DIR into ``out_dir``."""
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)))
    for tmpl_name in os.listdir(TEMPLATES_DIR):
        if tmpl_name.endswith(".jinja2"):
            tpl = env.get_template(tmpl_name)
            out_path = out_dir / tmpl_name.replace(".jinja2", "")
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(tpl.render(context), encoding="utf-8")
            logger.info("wrote %s", out_path)


def copy_static(out_dir: Path):
    """Copy the ``static/`` directory into the build output (replacing it)."""
    dest = out_dir / "static"
    if dest.exists():
        shutil.rmtree(dest)
    if STATIC_DIR.exists():
        shutil.copytree(STATIC_DIR, dest)
        logger.info("copied static -> %s", dest)


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _group_by_publication(articles: list[dict]) -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    for article in articles:
        grouped.setdefault(article.get("feed_title", "Unknown Publication"), []).append(article)
    return grouped


def build(out_dir: Path = BUILD_DIR):
    """Render the static site into ``out_dir``.

    Loads the most recent ARTICLES_DEFAULT_LIMIT articles (expanded to include
    every article sharing the Nth article's date, see :func:`read_articles`),
    recent headlines and the per-source firehose, attaches similar-item
    suggestions from stored embeddings, then renders templates and RSS feeds,
    copies static assets and exports the DB to Parquet.
    """
    logger.info("building static site into %s", out_dir)
    ctx = load_site_metadata(FEEDS_FILE)
    ctx["build_time"] = datetime.now(SITE_TZ).strftime("%a, %d %b %Y %H:%M %Z")

    articles = read_articles(DB_FILE, limit=config.ARTICLES_DEFAULT_LIMIT)
    logger.info("loaded %d articles from %s", len(articles), DB_FILE)
    headlines = read_news_headlines(DB_FILE, limit=config.HEADLINES_DEFAULT_LIMIT)
    ctx["firehose"] = read_firehose_by_source(DB_FILE)

    if DB_FILE.exists():
        with closing(sqlite3.connect(str(DB_FILE))) as conn:
            attach_similar_articles(conn, articles)
            attach_similar_headlines(conn, headlines)
            _log_headline_stats(conn, headlines)
    else:
        for art in articles:
            art.setdefault("similar_articles", [])
        for nh in headlines:
            nh.setdefault("similar_headlines", [])

    # Templates use the `research` / `similar_research` names.
    for art in articles:
        art.setdefault("similar_research", art.get("similar_articles") or [])
    ctx["articles"] = articles
    ctx["research"] = articles
    ctx["news_headlines"] = headlines
    ctx["grouped_articles"] = _group_by_publication(articles)
    ctx["feed_links"] = {
        "combined": {"title": config.FEED_TITLE_COMBINED, "href": "index.rss"},
        "headlines": {"title": config.FEED_TITLE_HEADLINES, "href": "headlines.rss"},
        "research": {"title": config.FEED_TITLE_RESEARCH, "href": "research.rss"},
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    render_templates(ctx, out_dir)
    days = config.ARTICLES_INCLUDE_LAST_DAYS
    rss_articles = read_articles(DB_FILE, days=days) if days is not None else articles
    render_rss_feeds(ctx, out_dir, TEMPLATES_DIR, rss_articles)
    copy_static(out_dir)
    export_db_parquet(out_dir, DB_FILE)
    logger.info("done")
