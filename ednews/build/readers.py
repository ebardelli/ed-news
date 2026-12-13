"""Read articles, headlines and the per-source firehose from the SQLite DB."""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from .. import config
from .dates import EPOCH, MISSING_DATE_KEY, _date_key, _format_age, format_short_date, parse_date

ARTICLE_COLUMNS = "doi, title, link, feed_title, content, published, authors"

logger = logging.getLogger("ednews.build")


def _strip_img_tags(html_text: str | None) -> str:
    """Return the input HTML with any <img ...> tags removed.

    A small, conservative sanitizer so embedded images from upstream feeds
    aren't rendered into the static site. Other markup is kept.
    """
    if not html_text:
        return ""
    return re.sub(r"<img\b[^>]*>", "", str(html_text), flags=re.IGNORECASE)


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
