"""Embedding-based "similar items" for articles and headlines (sqlite-vec).

Neighbours come from the vec0 KNN index (``embeddings.knn``), then are
filtered: anything farther than ``config.SIMILAR_MAX_DISTANCE`` is dropped,
title-only articles with very short titles are skipped (as source and as
suggestion), and repeated titles are collapsed so near-duplicate records
don't fill the list.
"""

from __future__ import annotations

import logging
import sqlite3

from .. import config

SIMILAR_TOP_N = config.SIMILAR_TOP_N

# Over-fetch from the index so filtering still leaves ``top_n`` candidates.
_OVERFETCH = 4

logger = logging.getLogger("ednews.build")


def _norm_title(title: str | None) -> str:
    return " ".join((title or "").lower().split())


def _is_weak_article(title: str | None, abstract: str | None) -> bool:
    """Title-only articles with a generic short title ("Editorial")."""
    if (abstract or "").strip():
        return False
    return len((title or "").split()) < config.SIMILAR_MIN_TITLE_WORDS


def _pick(
    candidates: list[dict], source_title: str | None, top_n: int, max_distance: float
) -> list[dict]:
    """Apply the distance cutoff and drop repeated titles, keeping order."""
    seen = {_norm_title(source_title)}
    out = []
    for c in candidates:
        if c["distance"] > max_distance:
            break  # candidates are sorted by distance
        key = _norm_title(c.get("title"))
        if key in seen:
            continue
        seen.add(key)
        out.append(c)
        if len(out) == top_n:
            break
    return out


def _fetch_rows(conn, sql: str, ids: list[int]) -> dict[int, tuple]:
    if not ids:
        return {}
    placeholders = ",".join("?" for _ in ids)
    return {r[0]: r[1:] for r in conn.execute(sql.format(placeholders), ids)}


def similar_articles_for_id(
    conn: sqlite3.Connection,
    article_id: int,
    top_n: int = SIMILAR_TOP_N,
    max_distance: float = config.SIMILAR_MAX_DISTANCE,
) -> list[dict]:
    """Similar articles for an ``articles.id``.

    Returns dicts with keys 'doi', 'title', 'abstract', 'distance' (cosine).
    """
    src = conn.execute(
        "SELECT title, abstract FROM articles WHERE id = ?", (article_id,)
    ).fetchone()
    if not src or _is_weak_article(*src):
        return []
    from .. import embeddings

    hits = embeddings.knn(conn, "articles_vec", article_id, top_n * _OVERFETCH)
    rows = _fetch_rows(
        conn,
        "SELECT id, doi, title, abstract FROM articles WHERE id IN ({})",
        [h[0] for h in hits],
    )
    candidates = []
    for rid, dist in hits:
        row = rows.get(rid)
        if row is None:  # orphaned vector
            continue
        doi, title, abstract = row
        if _is_weak_article(title, abstract):
            continue
        candidates.append(
            {"doi": doi, "title": title, "abstract": abstract, "distance": dist}
        )
    return _pick(candidates, src[0], top_n, max_distance)


def get_similar_articles_by_doi(
    conn: sqlite3.Connection,
    doi: str,
    top_n: int = SIMILAR_TOP_N,
    max_distance: float = config.SIMILAR_MAX_DISTANCE,
) -> list[dict]:
    """Similar articles for the article with ``doi`` (see similar_articles_for_id)."""
    row = conn.execute(
        "SELECT id FROM articles WHERE doi = ? LIMIT 1", (doi,)
    ).fetchone()
    if not row:
        logger.debug("No article found with DOI: %s", doi)
        return []
    return similar_articles_for_id(conn, row[0], top_n, max_distance)


def similar_headlines_for_id(
    conn: sqlite3.Connection,
    headline_id: int,
    top_n: int = SIMILAR_TOP_N,
    max_distance: float = config.SIMILAR_MAX_DISTANCE,
) -> list[dict]:
    """Similar headlines for a ``headlines.id``.

    Returns dicts with keys 'id', 'title', 'text', 'link', 'distance' (cosine).
    """
    from .. import embeddings

    src = conn.execute(
        "SELECT title FROM headlines WHERE id = ?", (headline_id,)
    ).fetchone()
    if not src:
        return []
    hits = embeddings.knn(conn, "headlines_vec", headline_id, top_n * _OVERFETCH)
    rows = _fetch_rows(
        conn,
        "SELECT id, title, text, link FROM headlines WHERE id IN ({})",
        [h[0] for h in hits],
    )
    candidates = []
    for rid, dist in hits:
        row = rows.get(rid)
        if row is None:
            continue
        title, text, link = row
        candidates.append(
            {"id": rid, "title": title, "text": text, "link": link, "distance": dist}
        )
    return _pick(candidates, src[0], top_n, max_distance)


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


def _load_vec(conn: sqlite3.Connection, what: str) -> bool:
    try:
        from .. import embeddings

        embeddings.load_vec(conn)
        return True
    except (ImportError, sqlite3.OperationalError, AttributeError) as e:
        logger.warning("%s similarity unavailable: %s", what, e)
        return False


def attach_similar_articles(conn: sqlite3.Connection, articles: list[dict]) -> None:
    """Set ``similar_articles`` on each article (empty when unavailable)."""
    for art in articles:
        art["similar_articles"] = []
    if not articles or not _load_vec(conn, "article"):
        return
    for art in articles:
        doi = _article_doi(art)
        if not doi:
            continue
        try:
            art["similar_articles"] = get_similar_articles_by_doi(conn, doi)
        except sqlite3.OperationalError as e:
            # articles_vec missing: skip the rest.
            logger.warning("article similarity unavailable: %s", e)
            return


def attach_similar_headlines(conn: sqlite3.Connection, headlines: list[dict]) -> None:
    """Set ``similar_headlines`` on each headline (empty when unavailable)."""
    for nh in headlines:
        nh["similar_headlines"] = []
    if not headlines or not _load_vec(conn, "headline"):
        return
    try:
        for nh in headlines:
            nid = nh.get("id")
            if nid:
                nh["similar_headlines"] = similar_headlines_for_id(conn, nid)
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
