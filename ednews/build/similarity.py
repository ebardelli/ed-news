"""Embedding-based "similar items" for articles and headlines (sqlite-vec)."""

from __future__ import annotations

import logging
import sqlite3

import sqlite_vec

from .. import config

MODEL_NAME = config.DEFAULT_MODEL
SIMILAR_TOP_N = 5

logger = logging.getLogger("ednews.build")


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
        from .. import embeddings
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
