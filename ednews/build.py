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

import hashlib
import html
import json
import logging
import os
import re
import shutil
import sqlite3
from configparser import ConfigParser
from contextlib import closing
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import sqlite_vec
from jinja2 import Environment, FileSystemLoader, TemplateNotFound

from . import config

MODEL_NAME = config.DEFAULT_MODEL

# Build output directory
BUILD_DIR = Path("build")
# Package-relative template/static dirs, falling back to top-level paths in
# dev checkouts.
PKG_DIR = Path(__file__).parent
TEMPLATES_DIR = (
    (PKG_DIR / "templates") if (PKG_DIR / "templates").exists() else Path("templates")
)
STATIC_DIR = (PKG_DIR / "static") if (PKG_DIR / "static").exists() else Path("static")
PLANET_FILE = config.RESEARCH_JSON
DB_FILE = config.DB_PATH

DEFAULT_SITE_TITLE = "Latest Research Articles in Education"
SITE_TZ = ZoneInfo("America/Los_Angeles")
COMBINED_FEED_LIMIT = 40
SIMILAR_TOP_N = 5
# Sort key / date key for rows with missing or unparseable dates.
MISSING_DATE_KEY = config.DEFAULT_MISSING_DATE
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

ARTICLE_COLUMNS = "doi, title, link, feed_title, content, published, authors"

logger = logging.getLogger("ednews.build")


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

_DATE_FORMATS = (
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
)
_YMD_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def parse_date(value: Any) -> datetime | None:
    """Parse the assorted date formats found in feeds and Crossref data.

    Tries RFC 2822 (RSS), ISO 8601, a few common layouts, and finally any
    embedded ``YYYY-MM-DD``. Naive results are assumed to be UTC. Returns
    None when nothing matches.
    """
    if not value:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        s = str(value).strip()
        dt = None
        try:
            dt = parsedate_to_datetime(s)
        except (TypeError, ValueError, IndexError):
            pass
        if dt is None:
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            except ValueError:
                pass
        if dt is None:
            for fmt in _DATE_FORMATS:
                try:
                    dt = datetime.strptime(s, fmt)
                    break
                except ValueError:
                    continue
        if dt is None:
            m = _YMD_RE.search(s)
            if m:
                try:
                    dt = datetime.strptime(m.group(1), "%Y-%m-%d")
                except ValueError:
                    pass
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _date_key(value: Any) -> str:
    """Return ``YYYY-MM-DD`` for ``value``, or MISSING_DATE_KEY if unparseable."""
    dt = parse_date(value)
    return dt.date().isoformat() if dt else MISSING_DATE_KEY


def format_short_date(value: Any) -> str | None:
    """Format as e.g. ``Mon, 03 Nov 2025``; unparseable strings pass through."""
    if not value:
        return None
    dt = parse_date(value)
    return dt.strftime("%a, %d %b %Y") if dt else str(value)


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


def _strip_img_tags(html_text: str | None) -> str:
    """Return the input HTML with any <img ...> tags removed.

    A small, conservative sanitizer so embedded images from upstream feeds
    aren't rendered into the static site. Other markup is kept.
    """
    if not html_text:
        return ""
    return re.sub(r"<img\b[^>]*>", "", str(html_text), flags=re.IGNORECASE)


def _make_guid(item: dict) -> str:
    """Stable RSS guid: hash of the link, else title|published|content."""
    key = item.get("link") or (
        f"{item.get('title') or ''}|{item.get('published') or ''}|{item.get('content') or ''}"
    )
    return hashlib.sha1(str(key).encode("utf-8")).hexdigest()


def _load_feed_titles(path: Path) -> dict[str, dict]:
    """Return ``{feed_key: info}`` from a research.json/news.json-style file."""
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    return {
        key: info
        for key, info in (data.get("feeds") or {}).items()
        if isinstance(info, dict)
    }


def _news_json_path() -> Path:
    return config.RESEARCH_JSON.parent / "news.json"


# ---------------------------------------------------------------------------
# Similarity (sqlite-vec embeddings)
# ---------------------------------------------------------------------------


def get_similar_articles_by_doi(
    conn, doi, top_n=SIMILAR_TOP_N, model=MODEL_NAME, store_if_missing: bool = True
):
    """Return a list of similar articles for the given DOI using stored embeddings.

    Looks up the article by DOI, retrieves its embedding from the
    ``articles_vec`` virtual table and performs a cosine-distance nearest-
    neighbors query using sqlite-vec.

    Args:
        conn (sqlite3.Connection): Open SQLite connection.
        doi (str): DOI of the target article.
        top_n (int): Maximum number of similar articles to return.
        model (str): Unused; kept for API compatibility.
        store_if_missing (bool): Unused; kept for API compatibility.

    Returns:
        list: dicts with keys 'doi', 'title', 'abstract', 'distance'.
    """
    conn.enable_load_extension(True)
    sqlite_vec.load(conn)
    cur = conn.cursor()

    cur.execute("SELECT id FROM articles WHERE doi = ? LIMIT 1", (doi,))
    row = cur.fetchone()
    if not row:
        logger.debug("No article found with DOI: %s", doi)
        return []
    article_id = row[0]

    cur.execute("SELECT embedding FROM articles_vec WHERE rowid = ?", (article_id,))
    res = cur.fetchone()
    if not res or not res[0]:
        logger.debug("No embedding found for DOI %s (id=%s)", doi, article_id)
        return []

    results = cur.execute(
        """
        SELECT A.doi, A.title, A.abstract, vec_distance_cosine(V.embedding, ?) AS distance
        FROM articles AS A, articles_vec AS V
        WHERE A.id = V.rowid AND A.id != ?
        ORDER BY distance ASC
        LIMIT ?
        """,
        (res[0], article_id, top_n),
    ).fetchall()

    return [
        {
            "doi": doi_r,
            "title": title_r,
            "abstract": abstract_r,
            "distance": float(distance) if distance is not None else None,
        }
        for doi_r, title_r, abstract_r, distance in results
    ]


def _article_doi(art: dict) -> str | None:
    """DOI for an article row: top-level, raw row, or parsed from a doi.org link."""
    if art.get("doi"):
        return art["doi"]
    raw = art.get("raw")
    if isinstance(raw, dict) and raw.get("doi"):
        return raw["doi"]
    link = art.get("link")
    if isinstance(link, str) and link.startswith("https://doi.org/"):
        return link[len("https://doi.org/") :]
    return None


def attach_similar_articles(conn: sqlite3.Connection, articles: list[dict]) -> None:
    """Set ``similar_articles`` on each article (empty when unavailable)."""
    for art in articles:
        art["similar_articles"] = []
    if not articles:
        return
    for art in articles:
        doi = _article_doi(art)
        if not doi:
            continue
        try:
            art["similar_articles"] = get_similar_articles_by_doi(
                conn, doi, top_n=SIMILAR_TOP_N, store_if_missing=False
            )
        except sqlite3.OperationalError as e:
            # articles_vec missing or sqlite-vec unavailable: skip the rest.
            logger.warning("article similarity unavailable: %s", e)
            return


def attach_similar_headlines(conn: sqlite3.Connection, headlines: list[dict]) -> None:
    """Set ``similar_headlines`` on each headline (empty when unavailable)."""
    for nh in headlines:
        nh["similar_headlines"] = []
    if not headlines:
        return
    try:
        from . import embeddings
    except ImportError as e:
        logger.warning("embeddings backend unavailable; skipping similar headlines: %s", e)
        return
    try:
        embeddings.create_headlines_vec(conn)
        for nh in headlines:
            nid = nh.get("id")
            if nid:
                nh["similar_headlines"] = embeddings.find_similar_headlines_by_rowid(
                    conn, nid, top_n=SIMILAR_TOP_N
                )
    except sqlite3.OperationalError as e:
        logger.warning("headline similarity unavailable: %s", e)


def _log_headline_stats(conn: sqlite3.Connection, headlines: list[dict]) -> None:
    try:
        emb_count = conn.execute("SELECT COUNT(rowid) FROM headlines_vec").fetchone()[0]
    except sqlite3.OperationalError:
        emb_count = None
    logger.info(
        "headlines: total=%d with_suggestions=%d embeddings=%s",
        len(headlines),
        sum(1 for nh in headlines if nh.get("similar_headlines")),
        emb_count,
    )


# ---------------------------------------------------------------------------
# Site metadata, templates, static files
# ---------------------------------------------------------------------------


def read_planet(planet_path: Path):
    """Read a planet.ini-style file and return site metadata and feeds.

    The file is wrapped with a ``[global]`` section so that
    :class:`configparser.ConfigParser` can parse top-level key/value pairs.

    Returns:
        dict: ``{"title": str, "feeds": [{"id", "title", "link", "feed"}, ...]}``
    """
    raw = planet_path.read_text(encoding="utf-8")
    cfg = ConfigParser()
    cfg.read_string("[global]\n" + raw)
    site_title = cfg.get("global", "title", fallback=DEFAULT_SITE_TITLE)
    feeds = [
        {
            "id": section,
            "title": cfg.get(section, "title", fallback=section),
            "link": cfg.get(section, "link", fallback=""),
            "feed": cfg.get(section, "feed", fallback=""),
        }
        for section in cfg.sections()
        if section != "global"
    ]
    return {"title": site_title, "feeds": feeds}


def load_site_metadata(planet_path: Path) -> dict[str, Any]:
    """Site title and feed list from research.json (or a legacy planet.ini)."""
    if not planet_path.exists():
        return {"title": DEFAULT_SITE_TITLE, "feeds": []}
    if planet_path.suffix != ".json":
        return read_planet(planet_path)
    data = json.loads(planet_path.read_text(encoding="utf-8"))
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
    ctx = load_site_metadata(PLANET_FILE)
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
    render_rss_feeds(ctx, out_dir)
    copy_static(out_dir)
    export_db_parquet(out_dir)
    logger.info("done")


# ---------------------------------------------------------------------------
# RSS feeds
# ---------------------------------------------------------------------------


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


def render_rss_feeds(ctx: dict[str, Any], out_dir: Path) -> None:
    """Write research.rss, headlines.rss and the combined index.rss.

    The research and combined feeds use a days-based article window
    (ARTICLES_INCLUDE_LAST_DAYS) when configured, else the HTML article list.
    """
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)))
    try:
        tpl_index = env.get_template("index.rss.jinja2")
    except TemplateNotFound:
        logger.warning("index.rss.jinja2 not found in %s; skipping RSS feeds", TEMPLATES_DIR)
        return

    def template_or_index(name: str):
        try:
            return env.get_template(name)
        except TemplateNotFound:
            return tpl_index

    tpl_research = template_or_index("research.rss.jinja2")
    tpl_headlines = template_or_index("headlines.rss.jinja2")
    build_time = ctx.get("build_time")

    days = config.ARTICLES_INCLUDE_LAST_DAYS
    rss_articles = read_articles(DB_FILE, days=days) if days is not None else ctx["articles"]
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


# ---------------------------------------------------------------------------
# DB readers
# ---------------------------------------------------------------------------


def _connect_ro(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    return conn


def _latest_publication_rows(all_rows: list[dict], publications: int) -> list[dict]:
    """Articles from the `publications` most recently updated feeds, limited to
    each feed's most recent date."""
    latest_per_feed: dict[str, str] = {}
    for r in all_rows:
        ft = r["feed_title"]  # query filters feed_title IS NOT NULL
        pub = r.get("published") or ""
        if ft not in latest_per_feed or (pub and pub > latest_per_feed[ft]):
            latest_per_feed[ft] = pub
    top_feeds = sorted(latest_per_feed.items(), key=lambda kv: kv[1], reverse=True)[:publications]
    feeds_latest_date = {ft: pub[:10] for ft, pub in top_feeds if pub}
    filtered = [
        r
        for r in all_rows
        if r.get("feed_title") in feeds_latest_date
        and (r.get("published") or "")[:10] == feeds_latest_date[r["feed_title"]]
    ]
    return sorted(filtered, key=lambda r: r.get("published") or "", reverse=True)


def _first_n_dates(keyed_rows: list[tuple[str, dict]], n: int) -> set[str]:
    """The first ``n`` distinct date keys in iteration order."""
    dates: list[str] = []
    for dk, _ in keyed_rows:
        if dk not in dates:
            dates.append(dk)
        if len(dates) >= n:
            break
    return set(dates)


def _limit_with_same_date(keyed_sorted: list[tuple[str, dict]], limit: int) -> list[dict]:
    """First ``limit`` rows plus any others sharing the Nth row's date (capped)."""
    nth_date = keyed_sorted[min(max(0, limit - 1), len(keyed_sorted) - 1)][0]
    seen: set = set()
    merged = []
    candidates = [r for _, r in keyed_sorted[:limit]] + [
        r for dk, r in keyed_sorted if dk == nth_date
    ]
    for r in candidates:
        key = (r.get("doi"), r.get("link"))
        if key not in seen:
            seen.add(key)
            merged.append(r)
    max_allowed = limit + config.ARTICLES_MAX_SAME_DATE_EXTRA
    if len(merged) > max_allowed:
        logger.warning(
            "merged articles (%d) exceed max_allowed (%d); truncating to max_allowed",
            len(merged),
            max_allowed,
        )
        merged = merged[:max_allowed]
    return merged


def read_articles(
    db_path: Path,
    limit: int = config.ARTICLES_DEFAULT_LIMIT,
    days: int | None = None,
    publications: int | None = None,
):
    """Read recent articles from the ``combined_articles`` view in the DB.

    Retrieval modes:
    * ``publications``: all articles from the latest N publications (each
      limited to that publication's most recent date).
    * else ``days``: articles whose DATE(published) is among the latest
      ``days`` distinct dates.
    * otherwise (or when the above select nothing): the most recent ``limit``
      articles, expanded to include all articles sharing the Nth article's
      date (capped at ARTICLES_MAX_SAME_DATE_EXTRA extra).

    Returns:
        list[dict]: dicts with ``title``, ``doi``, ``link``, ``feed_title``,
            ``content``, ``published`` (short date string) and ``raw`` (DB row).
    """
    if not db_path.exists():
        return []

    rows: list[dict] = []
    with closing(_connect_ro(db_path)) as conn:
        try:
            if publications is not None:
                all_rows = [
                    dict(r)
                    for r in conn.execute(
                        f"SELECT {ARTICLE_COLUMNS} FROM combined_articles "
                        "WHERE published IS NOT NULL AND feed_title IS NOT NULL"
                    )
                ]
                rows = _latest_publication_rows(all_rows, publications)
            elif days is not None:
                keyed = sorted(
                    (
                        (_date_key(r["published"]), dict(r))
                        for r in conn.execute(
                            f"SELECT {ARTICLE_COLUMNS} FROM combined_articles WHERE published IS NOT NULL"
                        )
                    ),
                    key=lambda x: x[0],
                    reverse=True,
                )
                allowed = _first_n_dates(keyed, days)
                rows = [r for dk, r in keyed if dk in allowed]

            if not rows:
                keyed = sorted(
                    (
                        (_date_key(r["published"]), dict(r))
                        for r in conn.execute(
                            f"SELECT {ARTICLE_COLUMNS} FROM combined_articles WHERE published IS NOT NULL"
                        )
                    ),
                    key=lambda x: x[0],
                    reverse=True,
                )
                if keyed:
                    rows = _limit_with_same_date(keyed, limit)
                else:
                    rows = [
                        dict(r)
                        for r in conn.execute(
                            f"SELECT {ARTICLE_COLUMNS} FROM combined_articles "
                            "ORDER BY published DESC LIMIT ?",
                            (limit,),
                        )
                    ]
        except sqlite3.OperationalError as e:
            logger.warning("combined_articles view missing or query failed: %s", e)
            return []

    keyed_rows = [(_date_key(r.get("published")), r) for r in rows]
    if days is not None:
        allowed = _first_n_dates(keyed_rows, days)
        keyed_rows = [kr for kr in keyed_rows if kr[0] in allowed]

    return [
        {
            "title": r.get("title"),
            "doi": r.get("doi"),
            "link": r.get("link"),
            "feed_title": r.get("feed_title"),
            "content": _strip_img_tags(r.get("content")),
            "published": format_short_date(r.get("published")),
            "raw": r,
        }
        for _, r in keyed_rows
    ]


def read_news_headlines(db_path: Path, limit: int | None = None):
    """Read the most recent news headlines from the `headlines` table.

    Selects the newest ``limit`` headlines, expanded to every headline dated
    on or after the Nth one. Returns dicts with keys: id, title, link, text,
    published (short string), feed_title.
    """
    if not db_path.exists():
        return []
    if limit is None:
        limit = config.HEADLINES_DEFAULT_LIMIT
    source_title_map = {
        key: info["title"]
        for key, info in _load_feed_titles(_news_json_path()).items()
        if info.get("title")
    }

    with closing(_connect_ro(db_path)) as conn:
        try:
            rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT id, source, title, link, text, published, first_seen FROM headlines"
                )
            ]
        except sqlite3.OperationalError as e:
            logger.warning("headlines query failed: %s", e)
            return []

    missing_dt = datetime.fromisoformat(MISSING_DATE_KEY).replace(tzinfo=timezone.utc)
    enriched = [
        (parse_date(r.get("published")) or parse_date(r.get("first_seen")) or missing_dt, r)
        for r in rows
    ]
    enriched.sort(key=lambda x: x[0], reverse=True)
    if not enriched:
        return []

    if limit > 0 and len(enriched) >= limit:
        nth_date = enriched[limit - 1][0].date().isoformat()
        selected = [r for dt, r in enriched if dt.date().isoformat() >= nth_date]
    else:
        selected = [r for _, r in enriched[:limit]]

    out = []
    for r in selected:
        raw_source = r.get("source") or ""
        out.append(
            {
                "id": r.get("id"),
                "title": r.get("title"),
                "link": r.get("link"),
                "text": _strip_img_tags(r.get("text")),
                "published": format_short_date(r.get("published") or r.get("first_seen")),
                "feed_title": source_title_map.get(raw_source, raw_source) if raw_source else None,
            }
        )
    return out


def _format_age(dt: datetime, now: datetime) -> str:
    seconds = max(0, (now - dt).total_seconds())
    hours = int(seconds / 3600)
    days = int(seconds / 86400)
    weeks = int(days / 7)
    if hours < 1:
        return f"{int(seconds / 60)}m"
    if hours < 24:
        return f"{hours}h"
    if days < 7:
        return f"{days}d"
    if weeks < 52:
        return f"{weeks}w"
    return f"{int(weeks / 52)}y"


def read_firehose_by_source(db_path: Path, per_source_limit: int = 5):
    """Return all content (headlines + research articles) grouped by source.

    Sources are ordered by their most recent item (descending); within each
    source items are newest-first, capped at ``per_source_limit``.

    Returns:
        list[dict]: ``{"source", "source_link", "articles": [{"title",
            "link", "published", "age"}]}``
    """
    if not db_path.exists():
        return []

    source_title_map: dict[str, str] = {}
    source_link_map: dict[str, str] = {}
    for path in (_news_json_path(), config.RESEARCH_JSON):
        for key, info in _load_feed_titles(path).items():
            title = info.get("title")
            if title:
                source_title_map[key] = title
                if info.get("link"):
                    source_link_map[title] = info["link"]

    rows = []
    with closing(_connect_ro(db_path)) as conn:
        try:
            for r in conn.execute(
                "SELECT source, title, link, COALESCE(published, first_seen) AS pub "
                "FROM headlines WHERE source IS NOT NULL AND title IS NOT NULL"
            ):
                src = source_title_map.get(r["source"], r["source"])
                rows.append({"source": src, "title": r["title"], "link": r["link"], "pub": r["pub"]})
            for r in conn.execute(
                "SELECT feed_title AS source, title, link, published AS pub "
                "FROM combined_articles WHERE feed_title IS NOT NULL AND title IS NOT NULL"
            ):
                rows.append(dict(r))
        except sqlite3.OperationalError as e:
            logger.warning("firehose query failed: %s", e)
            return []

    now = datetime.now(timezone.utc)
    for r in rows:
        r["dt"] = parse_date(r["pub"]) or EPOCH
    rows.sort(key=lambda r: r["dt"], reverse=True)

    grouped: dict[str, list] = {}
    for r in rows:
        items = grouped.setdefault(r["source"], [])
        if len(items) < per_source_limit:
            items.append(
                {
                    "title": r["title"],
                    "link": r["link"],
                    "published": r["pub"],
                    "age": _format_age(r["dt"], now),
                }
            )

    # dict preserves insertion order, and rows were sorted newest-first, so
    # sources are already ordered by their most recent item.
    return [
        {"source": s, "source_link": source_link_map.get(s) or "", "articles": items}
        for s, items in grouped.items()
    ]


# ---------------------------------------------------------------------------
# Parquet export
# ---------------------------------------------------------------------------


def _sql_str(value: str) -> str:
    """Quote a string literal for DuckDB SQL."""
    return "'" + value.replace("'", "''") + "'"


def export_db_parquet(out_dir: Path, tables: list | None = None):
    """Export SQLite tables to ``out_dir/db/{table}.parquet`` via DuckDB.

    Args:
        out_dir: Base output directory (typically the build dir).
        tables: Table names to export; defaults to articles, items,
            publications and headlines.
    """
    if tables is None:
        tables = ["articles", "items", "publications", "headlines"]

    if not DB_FILE.exists():
        logger.debug("DB file %s does not exist; skipping parquet export", DB_FILE)
        return

    db_out = out_dir / "db"
    db_out.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(database=":memory:") as con:
        try:
            con.execute("INSTALL sqlite")
            con.execute("LOAD sqlite")
        except duckdb.Error as e:
            logger.error("duckdb sqlite extension unavailable; skipping parquet export: %s", e)
            return

        for table in tables:
            dest = db_out / f"{table}.parquet"
            try:
                con.execute(
                    f"COPY (SELECT * FROM sqlite_scan({_sql_str(str(DB_FILE))}, {_sql_str(table)})) "
                    f"TO {_sql_str(str(dest))} (FORMAT PARQUET)"
                )
                logger.info("exported table %s -> %s", table, dest)
            except duckdb.Error as e:
                logger.error("failed to export table %s: %s", table, e)
