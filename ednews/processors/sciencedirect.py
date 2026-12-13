"""Helpers specific to ScienceDirect items.

Provides utilities to find ScienceDirect-hosted items in the DB and to
attempt enrichment by resolving DOIs and fetching Crossref metadata.
"""

import logging
from typing import List
import sqlite3

import requests

from .. import config
from .. import crossref
from .. import db as eddb

logger = logging.getLogger("ednews.processors.sciencedirect")


def find_sciencedirect_items_missing_metadata(
    conn: sqlite3.Connection, limit: int | None = None
) -> List[dict]:
    """Return ScienceDirect items from `items` joining articles where available.

    This helper selects rows from `items` whose link contains 'sciencedirect.com'
    and returns a list of dicts describing each candidate for enrichment.
    """
    cur = conn.cursor()
    q = (
        "SELECT i.id, i.doi, i.link, i.title, a.id as article_id, a.authors, a.abstract, a.crossref_raw "
        "FROM items i LEFT JOIN articles a ON a.doi = i.doi "
        "WHERE i.link LIKE '%sciencedirect.com%'"
    )
    if limit:
        q = q + f" LIMIT {int(limit)}"
    cur.execute(q)
    rows = cur.fetchall()
    results = []
    for r in rows:
        item_id, doi, link, title, article_id, authors, abstract, crossref_raw = r
        results.append(
            {
                "item_id": item_id,
                "doi": doi,
                "link": link,
                "title": title,
                "article_id": article_id,
                "authors": authors,
                "abstract": abstract,
                "crossref_raw": crossref_raw,
            }
        )
    return results


def enrich_sciencedirect(
    conn: sqlite3.Connection,
    limit: int | None = None,
    apply: bool = False,
    delay: float = 0.05,
) -> int:
    """Enrich ScienceDirect items by attempting to resolve DOIs and Crossref metadata.

    If `apply` is False this function performs a dry-run and logs actions it
    would take. When `apply` is True it will insert or update article rows
    accordingly and commit changes.
    """
    cur = conn.cursor()
    candidates = find_sciencedirect_items_missing_metadata(conn, limit=limit)
    updated = 0
    if not candidates:
        logger.info("No ScienceDirect items found for enrichment")
        return 0

    logger.info("Found %d ScienceDirect items to examine", len(candidates))
    for c in candidates:
        doi = c.get("doi")
        link = c.get("link")
        title = c.get("title")
        article_id = c.get("article_id")

        if doi:
            norm = None
            try:
                from ..feeds import normalize_doi

                norm = normalize_doi(doi)
            except Exception:
                norm = None
        else:
            norm = None

        logger.debug("Candidate: %s doi=%s article_id=%s", link, doi, article_id)

        if not norm and title:
            try:
                found = crossref.query_crossref_doi_by_title(title)
                if found:
                    norm = found
            except Exception:
                logger.debug("CrossRef title lookup failed for title: %s", title)

        if not norm:
            logger.info("Could not determine DOI for %s; skipping", link)
            continue

        # If the DOI already exists in the articles table, skip the Crossref
        # network lookup to avoid unnecessary API requests.
        cr = None
        try:
            if eddb.article_exists(conn, norm):
                logger.debug(
                    "Skipping CrossRef lookup for DOI %s because it already exists in DB; loading stored metadata",
                    norm,
                )
                cr = eddb.get_article_metadata(conn, norm) or None
            else:
                cr = crossref.fetch_crossref_metadata(norm, conn=conn)
        except (sqlite3.Error, requests.RequestException) as e:
            logger.warning("Metadata lookup failed for DOI %s: %s", norm, e)
            cr = None
        if not cr:
            logger.info("CrossRef returned no metadata for DOI %s", norm)
            continue

        authors = cr.get("authors")
        abstract = cr.get("abstract")
        raw = cr.get("raw")

        logger.info(
            "CrossRef: doi=%s authors=%s abstract=%s raw_len=%d",
            norm,
            bool(authors),
            bool(abstract),
            len(raw) if raw else 0,
        )

        if not apply:
            logger.info("Dry-run: would upsert article with DOI %s", norm)
            continue

        try:
            from ..db import ensure_article_row

            aid = ensure_article_row(
                conn,
                norm,
                title=title,
                authors=authors,
                abstract=abstract,
                feed_id=None,
                publication_id=None,
                issn=None,
            )
            if aid:
                updated += 1
                logger.info("Updated article id=%s for DOI %s", aid, norm)
        except Exception as e:
            logger.warning("Failed to upsert article for DOI %s: %s", norm, e)

    if apply:
        conn.commit()
    return updated


def sciencedirect_feed_processor(
    session, feed_url: str, publication_id: str | None = None, issn: str | None = None
):
    """Fetch a ScienceDirect RSS/Atom feed and augment entries with DOI when possible.

    This behaves like a feed fetcher: it returns a list of entry dicts similar
    to what `feeds.fetch_feed` returns in its `entries` list so callers can
    pass the result to `ednews.feeds.save_entries` unchanged.

    The processor attempts a CrossRef title->DOI lookup for items whose link
    contains 'sciencedirect.com' and which do not already include a DOI.
    If a DOI is found, the returned entry will include a top-level 'doi' key
    so the downstream `save_entries` flow can attach and upsert articles.
    """
    import feedparser
    from .. import crossref

    try:
        resp = session.get(
            feed_url, timeout=20, headers={"User-Agent": config.USER_AGENT}
        )
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
    except Exception as e:
        logger.warning("sciencedirect_processor: failed to fetch %s: %s", feed_url, e)
        return []

    # Preprocessors run in fetch worker threads, so open a thread-local,
    # read-only lookup connection here rather than sharing the caller's.
    db_conn = _open_lookup_conn()
    try:
        return _process_sciencedirect_entries(
            parsed.entries, db_conn, publication_id=publication_id, issn=issn
        )
    finally:
        if db_conn is not None:
            db_conn.close()


def _open_lookup_conn() -> sqlite3.Connection | None:
    """Open a connection to the configured DB for title->DOI lookups, if it exists."""
    from ednews import config as _cfg

    if not _cfg.DB_PATH.exists():
        return None
    try:
        return eddb.get_connection(str(_cfg.DB_PATH))
    except sqlite3.Error:
        logger.warning("sciencedirect_processor: could not open DB for title lookups")
        return None


def _lookup_doi_by_title(conn: sqlite3.Connection | None, title: str) -> str | None:
    if conn is None:
        return None
    try:
        art = eddb.get_article_by_title(conn, title)
    except sqlite3.Error:
        logger.debug("sciencedirect_processor: DB title lookup failed for %s", title)
        return None
    return art.get("doi") if art else None


def _process_sciencedirect_entries(
    entries, db_conn: sqlite3.Connection | None, publication_id=None, issn=None
) -> list[dict]:
    out = []
    for e in entries:
        guid = e.get("id") or e.get("guid") or e.get("link") or e.get("title")
        title = e.get("title", "")
        link = e.get("link", "")
        published = e.get("published") or e.get("updated") or ""
        summary = e.get("summary", "")

        entry = {
            "guid": guid,
            "title": title,
            "link": link,
            "published": published,
            "summary": summary,
            "_entry": e,
            "_feed_publication_id": publication_id,
            "_feed_issn": issn,
        }

        # If no DOI is present, and this looks like a ScienceDirect link,
        # try a Crossref title lookup (prefer the provided publication id).
        try:
            # extract existing doi-like fields from the feedparser entry
            existing_doi = None
            for k in ("doi", "dc:identifier"):
                v = e.get(k) if isinstance(e, dict) else None
                if v:
                    existing_doi = v
                    break
            if not existing_doi and (
                "sciencedirect.com" in (link or "")
                or "sciencedirect.com" in (e.get("link") or "")
            ):
                # Ensure title is a plain string for DB lookup / Crossref
                t_title = (
                    title
                    if isinstance(title, str)
                    else (
                        " ".join([str(x) for x in title])
                        if isinstance(title, list)
                        else str(title)
                    )
                )
                if t_title and len(t_title) > 10:
                    # Try the local DB first to avoid a Crossref title lookup
                    # when the article is already known.
                    known_doi = _lookup_doi_by_title(db_conn, t_title)
                    if known_doi:
                        entry["doi"] = known_doi
                        logger.debug(
                            "sciencedirect_processor: found DOI %s for title %s from local DB",
                            known_doi,
                            title,
                        )
                        out.append(entry)
                        continue

                    try:
                        found = crossref.query_crossref_doi_by_title(
                            title, preferred_publication_id=publication_id
                        )
                        if found:
                            entry["doi"] = found
                            logger.info(
                                "sciencedirect_processor: found DOI %s for title %s",
                                found,
                                title,
                            )
                    except Exception:
                        logger.debug(
                            "sciencedirect_processor: CrossRef title lookup failed for %s",
                            title,
                        )
        except Exception:
            logger.debug(
                "sciencedirect_processor: DOI extraction/lookup failed for entry %s",
                title,
            )

        out.append(entry)
    return out


# Backwards-compatible preprocessor alias
def sciencedirect_preprocessor(
    session, feed_url: str, publication_id: str | None = None, issn: str | None = None
):
    return sciencedirect_feed_processor(
        session, feed_url, publication_id=publication_id, issn=issn
    )


# DB-level postprocessor alias for enrichment
def sciencedirect_postprocessor_db(
    conn,
    feed_key: str,
    entries,
    session=None,
    publication_id: str | None = None,
    issn: str | None = None,
):
    """DB-level postprocessor that processes the provided entries.

    For each entry, attempt to determine a DOI (from the entry, via feed helpers,
    or via a Crossref title lookup). When a DOI is found it will fetch Crossref
    metadata (when needed), upsert an articles row and attach the DOI to the
    corresponding items row(s) for this feed.

    Returns the number of articles upserted/updated.
    """
    updated = 0
    if not entries:
        return 0

    try:
        from .. import crossref as crossref_mod
        from .. import db as eddb
        from .. import feeds as feeds_mod
    except Exception:
        return 0

    cur = conn.cursor()
    for e in entries:
        try:
            # Determine DOI from entry fields or by title lookup
            doi = None
            try:
                if e.get("doi"):
                    doi = feeds_mod.normalize_doi(e.get("doi"))
                else:
                    src = e.get("_entry") or e
                    doi = feeds_mod.extract_and_normalize_doi(src) if src else None
            except Exception:
                doi = None

            title = (
                e.get("title") or (e.get("_entry") or {}).get("title")
                if isinstance(e.get("_entry"), dict)
                else e.get("title")
            )

            if (
                not doi
                and title
                and feeds_mod.title_suitable_for_crossref_lookup(title)
            ):
                try:
                    found = crossref_mod.query_crossref_doi_by_title(
                        title, preferred_publication_id=publication_id
                    )
                    if found:
                        doi = found
                except Exception:
                    doi = None

            if not doi:
                continue

            # Normalize DOI
            try:
                doi = feeds_mod.normalize_doi(doi) or doi
            except (AttributeError, TypeError):
                logger.debug("DOI normalization failed", exc_info=True)

            # If article exists, try to reuse stored metadata; otherwise fetch from Crossref
            cr = None
            try:
                if eddb.article_exists(conn, doi):
                    cr = eddb.get_article_metadata(conn, doi) or None
                else:
                    cr = crossref_mod.fetch_crossref_metadata(doi, conn=conn)
            except (sqlite3.Error, requests.RequestException) as e:
                logger.warning("Metadata lookup failed for DOI %s: %s", doi, e)
                cr = None

            authors = cr.get("authors") if isinstance(cr, dict) else None
            abstract = cr.get("abstract") if isinstance(cr, dict) else None
            raw = cr.get("raw") if isinstance(cr, dict) else None
            published = (
                cr.get("published")
                if isinstance(cr, dict)
                else (e.get("published") or None)
            )

            # Prefer Crossref values when available, otherwise fall back to feed values
            title_final = title or e.get("title")
            authors_final = authors or (e.get("authors") if e.get("authors") else None)
            abstract_final = abstract or (
                e.get("abstract") if e.get("abstract") else None
            )
            published_final = published

            try:
                aid = eddb.upsert_article(
                    conn,
                    doi,
                    title=title_final,
                    authors=authors_final,
                    abstract=abstract_final,
                    feed_id=feed_key,
                    publication_id=publication_id,
                    issn=issn,
                    published=published_final,
                )
                if aid:
                    updated += 1
                    # store crossref raw if present
                    if raw:
                        try:
                            eddb.update_article_crossref(
                                conn,
                                doi,
                                authors=authors_final,
                                abstract=abstract_final,
                                raw=raw,
                                published=published_final,
                            )
                        except sqlite3.Error:
                            logger.warning("sciencedirect postprocessor: failed to upsert article", exc_info=True)

                    # Attach DOI to corresponding items rows matching this feed and link/guid
                    try:
                        link = (e.get("link") or "").strip()
                        guid = (e.get("guid") or "").strip()
                        if link:
                            cur.execute(
                                "UPDATE items SET doi = ? WHERE feed_id = ? AND link = ?",
                                (doi, feed_key, link),
                            )
                        if guid:
                            cur.execute(
                                "UPDATE items SET doi = ? WHERE feed_id = ? AND guid = ?",
                                (doi, feed_key, guid),
                            )
                        # Also attempt to update by url_hash if available on the entry
                        try:
                            import hashlib

                            if link:
                                url_hash = hashlib.sha256(
                                    link.encode("utf-8")
                                ).hexdigest()
                                cur.execute(
                                    "UPDATE items SET doi = ? WHERE feed_id = ? AND url_hash = ?",
                                    (doi, feed_key, url_hash),
                                )
                        except sqlite3.Error:
                            logger.warning("sciencedirect postprocessor: failed to attach DOI to item", exc_info=True)
                        conn.commit()
                    except Exception:
                        logger.debug(
                            "failed to attach doi %s to items for feed %s",
                            doi,
                            feed_key,
                        )
            except Exception:
                logger.exception("failed to upsert article for doi=%s", doi)
        except Exception:
            # continue processing other entries even if one fails
            continue
    return updated
