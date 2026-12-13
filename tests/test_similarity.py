"""Similarity engine: vec0 KNN, filtering, and orphan pruning (real sqlite-vec)."""

import math
import sqlite3

import pytest
import sqlite_vec

from ednews import embeddings
from ednews.build import similarity

DIM = 4


def _unit(angle_deg: float) -> list[float]:
    """Unit vector in the first two dims; cosine distance to _unit(0) is 1-cos(angle)."""
    a = math.radians(angle_deg)
    return [math.cos(a), math.sin(a), 0.0, 0.0]


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    try:
        embeddings.load_vec(c)
    except (sqlite3.OperationalError, AttributeError):
        pytest.skip("sqlite-vec extension unavailable")
    c.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, doi TEXT, title TEXT, abstract TEXT)")
    c.execute("CREATE TABLE headlines (id INTEGER PRIMARY KEY, title TEXT, text TEXT, link TEXT)")
    embeddings._ensure_vec_table(c, "articles_vec", dim=DIM)
    embeddings._ensure_vec_table(c, "headlines_vec", dim=DIM)
    yield c
    c.close()


def _add_article(c, aid, title, abstract, angle, vec=True):
    c.execute(
        "INSERT INTO articles (id, doi, title, abstract) VALUES (?, ?, ?, ?)",
        (aid, f"10.1/{aid}", title, abstract),
    )
    if vec:
        c.execute(
            "INSERT INTO articles_vec (rowid, embedding) VALUES (?, ?)",
            (aid, sqlite_vec.serialize_float32(_unit(angle))),
        )


# 1 - cos(angle): 10° -> 0.015, 20° -> 0.060, 30° -> 0.134, 45° -> 0.293
def test_knn_excludes_self_and_orders_by_cosine(conn):
    for aid, angle in [(1, 0), (2, 30), (3, 10), (4, 20)]:
        _add_article(conn, aid, f"t{aid}", "abs", angle)
    hits = embeddings.knn(conn, "articles_vec", 1, k=3)
    assert [h[0] for h in hits] == [3, 4, 2]
    assert hits[0][1] == pytest.approx(1 - math.cos(math.radians(10)), abs=1e-5)


def test_similar_articles_applies_cutoff_dedupe_and_weak_titles(conn):
    _add_article(conn, 1, "Teacher noticing in mathematics classrooms", "abs", 0)
    _add_article(conn, 2, "Responsive teaching and student thinking", "abs", 10)
    _add_article(conn, 3, "Responsive  Teaching and student thinking", "abs", 12)  # dup title
    _add_article(conn, 4, "Editorial", None, 5)  # weak: title-only, short
    _add_article(conn, 5, "Editorial", "A real abstract", 15)  # has abstract: kept
    _add_article(conn, 6, "Far away topic about school finance", "abs", 45)  # > cutoff
    res = similarity.get_similar_articles_by_doi(conn, "10.1/1", top_n=5, max_distance=0.25)
    assert [r["doi"] for r in res] == ["10.1/2", "10.1/5"]
    assert all(r["distance"] <= 0.25 for r in res)


def test_weak_source_gets_no_suggestions(conn):
    _add_article(conn, 1, "Erratum", None, 0)
    _add_article(conn, 2, "A substantive related article title", "abs", 5)
    assert similarity.get_similar_articles_by_doi(conn, "10.1/1") == []


def test_orphan_vectors_are_skipped_and_pruned(conn):
    _add_article(conn, 1, "Source article with a long title", "abs", 0)
    _add_article(conn, 2, "Neighbour article with a long title", "abs", 10)
    conn.execute(
        "INSERT INTO articles_vec (rowid, embedding) VALUES (99, ?)",
        (sqlite_vec.serialize_float32(_unit(1)),),
    )
    res = similarity.get_similar_articles_by_doi(conn, "10.1/1")
    assert [r["doi"] for r in res] == ["10.1/2"]

    assert embeddings.prune_orphan_embeddings(conn, dry_run=True)["articles_vec"] == 1
    assert conn.execute("SELECT COUNT(*) FROM articles_vec").fetchone()[0] == 3
    assert embeddings.prune_orphan_embeddings(conn) == {"articles_vec": 1, "headlines_vec": 0}
    assert [r[0] for r in conn.execute("SELECT rowid FROM articles_vec ORDER BY rowid")] == [1, 2]


def test_attach_similar_headlines(conn):
    for hid, title, angle in [(1, "School budgets cut", 0), (2, "District budget cuts", 10), (3, "Sports", 60)]:
        conn.execute("INSERT INTO headlines VALUES (?, ?, '', ?)", (hid, title, f"https://x/{hid}"))
        conn.execute(
            "INSERT INTO headlines_vec (rowid, embedding) VALUES (?, ?)",
            (hid, sqlite_vec.serialize_float32(_unit(angle))),
        )
    items = [{"id": 1}, {"id": 3}]
    similarity.attach_similar_headlines(conn, items)
    assert [s["id"] for s in items[0]["similar_headlines"]] == [2]
    assert items[1]["similar_headlines"] == []


def test_attach_without_vec_tables_degrades(conn):
    conn.execute("DROP TABLE articles_vec")
    _add_article(conn, 1, "Some article with a long title", "abs", 0, vec=False)
    arts = [{"doi": "10.1/1"}]
    similarity.attach_similar_articles(conn, arts)
    assert arts[0]["similar_articles"] == []
