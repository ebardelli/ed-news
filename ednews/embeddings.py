"""Embedding utilities for ed-news.

This module provides a small, test-friendly wrapper around sqlite-vec and
the local nomic embed API. It supports creating named virtual tables (for
articles and headlines), generating embeddings for arbitrary (id, text)
tuples, nearest-neighbour lookups (``knn``) and pruning embeddings whose
source row was deleted (``prune_orphan_embeddings``).
"""

import sqlite3
import numpy as np
import sqlite_vec
from typing import Optional, Iterable, List, Tuple, Union, Any, cast
from . import config
from nomic import embed

DATABASE_NAME = str(config.DB_PATH)
MODEL_NAME = config.DEFAULT_MODEL


# vec table -> the table whose ``id`` its rowids mirror.
VEC_TABLES = {"articles_vec": "articles", "headlines_vec": "headlines"}


def load_vec(conn: sqlite3.Connection) -> None:
    """Load the sqlite-vec extension into ``conn`` unless it is already loaded."""
    try:
        conn.execute("SELECT vec_version()")
        return
    except sqlite3.OperationalError:
        pass
    conn.enable_load_extension(True)
    sqlite_vec.load(conn)


def knn(
    conn: sqlite3.Connection, table_name: str, rowid: int, k: int
) -> List[Tuple[int, float]]:
    """Nearest neighbours of ``rowid`` in a vec0 table, excluding itself.

    Uses the vec0 KNN index (``MATCH`` + ``k``) rather than scanning every
    row. Returns up to ``k`` ``(rowid, cosine_distance)`` pairs, closest
    first. Raises ``sqlite3.OperationalError`` when the table or extension
    is unavailable.
    """
    load_vec(conn)
    row = conn.execute(
        f"SELECT embedding FROM {table_name} WHERE rowid = ?", (rowid,)
    ).fetchone()
    if not row or not row[0]:
        return []
    target = row[0]
    rows = conn.execute(
        f"""
        SELECT rowid, vec_distance_cosine(embedding, ?)
        FROM {table_name}
        WHERE embedding MATCH ? AND k = ?
        ORDER BY distance
        """,
        (target, target, k + 1),
    ).fetchall()
    return [(r, float(d)) for r, d in rows if r != rowid][:k]


def prune_orphan_embeddings(
    conn: sqlite3.Connection, dry_run: bool = False
) -> dict[str, int]:
    """Delete vec rows whose source article/headline no longer exists.

    Returns ``{vec_table: count}`` of rows deleted (or that would be, with
    ``dry_run``). Tables that don't exist are skipped.
    """
    load_vec(conn)
    out: dict[str, int] = {}
    for vec_table, base in VEC_TABLES.items():
        try:
            orphans = [
                r[0]
                for r in conn.execute(
                    f"SELECT rowid FROM {vec_table} "
                    f"WHERE rowid NOT IN (SELECT id FROM {base})"
                )
            ]
        except sqlite3.OperationalError:
            continue
        if orphans and not dry_run:
            conn.executemany(
                f"DELETE FROM {vec_table} WHERE rowid = ?", [(r,) for r in orphans]
            )
            conn.commit()
        out[vec_table] = len(orphans)
    return out


def compact_vec_tables(
    conn: sqlite3.Connection, dry_run: bool = False
) -> dict[str, dict[str, int]]:
    """Rebuild vec0 tables that hold more chunks than their rows need.

    vec0 allocates storage in fixed-size chunks and never frees a chunk
    once rows are deleted, so a table that has been pruned keeps the space.
    Rebuilding (copy out, drop, recreate from the original DDL, reinsert in
    rowid order) packs the rows into the minimum number of chunks. Run
    VACUUM afterwards to return the space to the filesystem.

    Returns ``{vec_table: {"rows", "chunks_before", "chunks_after"}}`` for
    each table that exists; ``chunks_after`` equals ``chunks_before`` when
    the table was already compact (or with ``dry_run``).
    """
    load_vec(conn)
    out: dict[str, dict[str, int]] = {}
    for vec_table in VEC_TABLES:
        ddl_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
            (vec_table,),
        ).fetchone()
        if not ddl_row:
            continue
        rows = conn.execute(f"SELECT COUNT(*) FROM {vec_table}").fetchone()[0]
        chunk_row = conn.execute(
            f"SELECT COUNT(*), MAX(size) FROM {vec_table}_chunks"
        ).fetchone()
        chunks, chunk_size = chunk_row[0], chunk_row[1] or 1
        needed = -(-rows // chunk_size)  # ceil
        stats = {"rows": rows, "chunks_before": chunks, "chunks_after": chunks}
        out[vec_table] = stats
        if chunks <= needed or dry_run:
            continue
        data = conn.execute(
            f"SELECT rowid, embedding FROM {vec_table} ORDER BY rowid"
        ).fetchall()
        conn.execute(f"SAVEPOINT compact_{vec_table}")
        try:
            conn.execute(f"DROP TABLE {vec_table}")
            conn.execute(ddl_row[0])
            conn.executemany(
                f"INSERT INTO {vec_table} (rowid, embedding) VALUES (?, ?)", data
            )
            conn.execute(f"RELEASE compact_{vec_table}")
        except Exception:
            conn.execute(f"ROLLBACK TO compact_{vec_table}")
            conn.execute(f"RELEASE compact_{vec_table}")
            raise
        conn.commit()
        stats["chunks_after"] = conn.execute(
            f"SELECT COUNT(*) FROM {vec_table}_chunks"
        ).fetchone()[0]
    return out


def _ensure_vec_table(conn: sqlite3.Connection, table_name: str, dim: int = 768):
    """Create a vec0 virtual table with the given name if possible.

    The function silently logs and returns if the vec0 extension is not
    available (useful for CI/test environments).
    """
    load_vec(conn)
    cur = conn.cursor()
    try:
        cur.execute(
            f"CREATE VIRTUAL TABLE IF NOT EXISTS {table_name} USING vec0(embedding float[{dim}])"
        )
        conn.commit()
    except sqlite3.OperationalError as e:
        import logging

        logging.getLogger("ednews.embeddings").warning(
            "vec0 virtual table not available: %s", e
        )
        return


def _batches(lst: Iterable, n: int):
    lst = list(lst)
    for i in range(0, len(lst), n):
        yield lst[i : i + n]


def _generate_embeddings(
    texts: List[str], model: Optional[str] = None
) -> List[List[float]]:
    model = model or MODEL_NAME
    output = embed.text(
        texts=texts, task_type="search_document", model=model, inference_mode="local"
    )
    return output.get("embeddings", [])


def _serialize(vec: Any) -> bytes:
    """Serialize a numeric vector to sqlite_vec float32 blob.

    Accepts either a numpy ndarray or any iterable of numbers.
    """
    # If numpy is available and vec is an ndarray, use its astype method.
    try:
        if isinstance(vec, np.ndarray):
            # cast to numpy.ndarray for the type checker and call astype
            arr = cast("np.ndarray", vec)
            lst = arr.astype(np.float32).tolist()
        else:
            # coerce items to float to be safe when input contains other numeric types
            lst = [float(x) for x in vec]
    except Exception:
        # Fallback: ensure we return a serialized empty vector on unexpected input
        lst = []
    return sqlite_vec.serialize_float32(lst)


def upsert_embeddings(
    conn: sqlite3.Connection,
    table_name: str,
    items: List[Tuple[int, str]],
    model: Optional[str] = None,
    batch_size: int = 64,
) -> int:
    """Generate embeddings for (id, text) items and upsert into named vec table.

    Returns the number of embeddings written.
    """
    if not items:
        return 0
    load_vec(conn)
    cur = conn.cursor()
    total = 0
    for batch in _batches(items, batch_size):
        ids = [it[0] for it in batch]
        texts = [it[1] for it in batch]
        try:
            embeddings = _generate_embeddings(texts, model=model)
        except Exception as e:
            import logging

            logging.getLogger("ednews.embeddings").error(
                "Error generating embeddings for batch starting with id %s: %s",
                ids[0] if ids else None,
                e,
            )
            continue

        for _id, emb in zip(ids, embeddings):
            blob = _serialize(emb)
            try:
                cur.execute(
                    f"UPDATE {table_name} SET embedding = ? WHERE rowid = ?",
                    (blob, _id),
                )
                if cur.rowcount == 0:
                    cur.execute(
                        f"INSERT INTO {table_name} (rowid, embedding) VALUES (?, ?)",
                        (_id, blob),
                    )
            except sqlite3.OperationalError:
                # Some sqlite builds don't allow UPDATE on virtual tables; fallback to delete/insert
                try:
                    cur.execute(f"DELETE FROM {table_name} WHERE rowid = ?", (_id,))
                    cur.execute(
                        f"INSERT INTO {table_name} (rowid, embedding) VALUES (?, ?)",
                        (_id, blob),
                    )
                except Exception:
                    raise
            total += 1
        conn.commit()
    return total


def create_articles_vec(conn: sqlite3.Connection, dim: int = 768):
    _ensure_vec_table(conn, "articles_vec", dim=dim)


def create_headlines_vec(conn: sqlite3.Connection, dim: int = 768):
    _ensure_vec_table(conn, "headlines_vec", dim=dim)


def generate_and_insert_article_embeddings(
    conn: sqlite3.Connection,
    model: Optional[str] = None,
    batch_size: int = 64,
    force: bool = False,
):
    """Generate and insert embeddings for articles.

    If force is False (default), only articles missing embeddings are processed.
    If force is True, all eligible articles are re-embedded.
    """
    model = model or MODEL_NAME
    cur = conn.cursor()
    cur.execute("SELECT id, title, abstract FROM articles")
    rows = cur.fetchall()
    if not rows:
        return 0
    items = []
    for _id, title, abstract in rows:
        title = title or ""
        abstract = abstract or ""
        combined = title.strip()
        if abstract.strip():
            combined = (
                combined + "\n\n" + abstract.strip() if combined else abstract.strip()
            )
        if not combined:
            continue
        items.append((_id, combined))

    # determine existing embeddings
    try:
        cur.execute("SELECT rowid FROM articles_vec")
        existing = {r[0] for r in cur.fetchall()}
    except Exception:
        existing = set()

    if force:
        to_process = items
    else:
        to_process = [it for it in items if it[0] not in existing]

    if not to_process:
        return 0
    return upsert_embeddings(
        conn, "articles_vec", to_process, model=model, batch_size=batch_size
    )


def generate_and_insert_embeddings_for_ids(
    conn: sqlite3.Connection, ids: List[int], model: Optional[str] = None
) -> int:
    """Compatibility wrapper: generate embeddings for the provided article ids.

    Returns the number of embeddings written.
    """
    if not ids:
        return 0
    cur = conn.cursor()
    placeholders = ",".join("?" for _ in ids)
    cur.execute(
        f"SELECT id, title, abstract FROM articles WHERE id IN ({placeholders})",
        tuple(ids),
    )
    rows = cur.fetchall()
    items = []
    for _id, title, abstract in rows:
        title = title or ""
        abstract = abstract or ""
        combined = title.strip()
        if abstract.strip():
            combined = (
                combined + "\n\n" + abstract.strip() if combined else abstract.strip()
            )
        if not combined:
            continue
        items.append((_id, combined))
    if not items:
        return 0
    return upsert_embeddings(conn, "articles_vec", items, model=model, batch_size=64)


def generate_and_insert_headline_embeddings(
    conn: sqlite3.Connection, model: Optional[str] = None, batch_size: int = 64
) -> int:
    """Generate and insert embeddings for news headlines by concatenating title and text.

    Embeddings are stored in `headlines_vec` with rowid equal to `headlines.id`.
    """
    model = model or MODEL_NAME
    cur = conn.cursor()
    cur.execute("SELECT id, title, text FROM headlines")
    rows = cur.fetchall()
    if not rows:
        return 0
    items = []
    for _id, title, text in rows:
        title = (title or "").strip()
        text = (text or "").strip()
        combined = title
        if text:
            combined = combined + "\n\n" + text if combined else text
        if not combined.strip():
            continue
        items.append((_id, combined))

    try:
        cur.execute("SELECT rowid FROM headlines_vec")
        existing = {r[0] for r in cur.fetchall()}
    except Exception:
        existing = set()
    to_process = [it for it in items if it[0] not in existing]
    if not to_process:
        return 0
    return upsert_embeddings(
        conn, "headlines_vec", to_process, model=model, batch_size=batch_size
    )

