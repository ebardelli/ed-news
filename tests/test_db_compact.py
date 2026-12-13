"""Tests for the DB footprint work: slimmed Crossref JSON, the
crossref_xml -> crossref_raw / enriched_at migration, vec compaction,
maintenance_runs trimming and the Parquet column exclusion."""

import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from ednews import crossref, embeddings
from ednews.db import init_db, manage_db
from ednews.db.articles import (
    enrich_articles_from_crossref,
    get_missing_crossref_dois,
    update_article_crossref,
)
from ednews.db.migrations import migrate_articles_crossref_columns


def _crossref_json(**extra):
    msg = {"DOI": "10.1/x", "title": ["T"], "author": [{"family": "A"}]}
    msg.update(extra)
    return json.dumps({"status": "ok", "message": msg})


def test_slim_crossref_raw_drops_bulky_keys_and_is_idempotent():
    raw = _crossref_json(reference=[{"key": "r1"}] * 50, license=[{}], link=[{}])
    slim = crossref.slim_crossref_raw(raw)
    msg = json.loads(slim)["message"]
    assert "reference" not in msg and "license" not in msg and "link" not in msg
    assert msg["author"] == [{"family": "A"}]
    assert crossref.slim_crossref_raw(slim) == slim


def test_slim_crossref_raw_leaves_xml_and_garbage_alone():
    xml = "<?xml version='1.0'?><doi_records/>"
    assert crossref.slim_crossref_raw(xml) == xml
    assert crossref.slim_crossref_raw("{not json") == "{not json"
    assert crossref.slim_crossref_raw(None) is None


def _old_schema_db():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, doi TEXT, published TEXT, fetched_at TEXT)")
    conn.execute(
        """CREATE TABLE articles (
            id INTEGER PRIMARY KEY AUTOINCREMENT, doi TEXT, title TEXT,
            authors TEXT, abstract TEXT, crossref_xml TEXT, feed_id TEXT,
            publication_id TEXT, issn TEXT, published TEXT, fetched_at TEXT,
            UNIQUE(doi))"""
    )
    conn.execute(
        "INSERT INTO articles (doi, crossref_xml, fetched_at) VALUES ('10.1/a', ?, '2026-01-01')",
        (_crossref_json(),),
    )
    conn.execute("INSERT INTO articles (doi, crossref_xml) VALUES ('10.1/b', '')")
    conn.commit()
    return conn


def test_migration_renames_column_and_backfills_enriched_at():
    conn = _old_schema_db()
    res = migrate_articles_crossref_columns(conn)
    assert res == {"renamed": True, "added_enriched_at": True, "backfilled": 1}
    cols = {c[1] for c in conn.execute("PRAGMA table_info(articles)")}
    assert "crossref_raw" in cols and "enriched_at" in cols and "crossref_xml" not in cols
    rows = dict(conn.execute("SELECT doi, enriched_at FROM articles"))
    assert rows == {"10.1/a": "2026-01-01", "10.1/b": None}
    # second run is a no-op
    assert migrate_articles_crossref_columns(conn) == {
        "renamed": False, "added_enriched_at": False, "backfilled": 0,
    }
    assert get_missing_crossref_dois(conn) == ["10.1/b"]


def test_init_db_migrates_existing_db():
    conn = _old_schema_db()
    conn.execute("DROP TABLE items")  # stub; let init_db create the real one
    init_db(conn)
    cols = {c[1] for c in conn.execute("PRAGMA table_info(articles)")}
    assert {"crossref_raw", "enriched_at"} <= cols


def test_enriched_at_set_only_when_raw_stored():
    conn = sqlite3.connect(":memory:")
    init_db(conn)
    conn.execute("INSERT INTO articles (doi) VALUES ('10.1/a'), ('10.1/b')")
    conn.commit()
    update_article_crossref(conn, "10.1/a", authors="X")
    assert set(get_missing_crossref_dois(conn)) == {"10.1/a", "10.1/b"}
    update_article_crossref(conn, "10.1/a", raw=_crossref_json())
    assert get_missing_crossref_dois(conn) == ["10.1/b"]

    n = enrich_articles_from_crossref(conn, lambda doi: {"raw": _crossref_json()})
    assert n == 1
    assert get_missing_crossref_dois(conn) == []


def test_slim_crossref_raw_rows_backfill():
    conn = sqlite3.connect(":memory:")
    init_db(conn)
    conn.execute(
        "INSERT INTO articles (doi, crossref_raw) VALUES ('10.1/a', ?), ('10.1/b', '<xml/>')",
        (_crossref_json(reference=[{"k": "v"}] * 100),),
    )
    conn.commit()
    res = manage_db.slim_crossref_raw_rows(conn, dry_run=True)
    assert res["rows"] == 1 and res["bytes_saved"] > 0
    assert "reference" in conn.execute(
        "SELECT crossref_raw FROM articles WHERE doi = '10.1/a'"
    ).fetchone()[0]
    assert manage_db.slim_crossref_raw_rows(conn)["rows"] == 1
    assert manage_db.slim_crossref_raw_rows(conn)["rows"] == 0
    assert conn.execute(
        "SELECT crossref_raw FROM articles WHERE doi = '10.1/b'"
    ).fetchone()[0] == "<xml/>"


def test_prune_maintenance_runs_keeps_recent_and_minimum():
    conn = sqlite3.connect(":memory:")
    init_db(conn)
    now = datetime.now(timezone.utc)
    old = (now - timedelta(days=200)).isoformat()
    new = now.isoformat()
    conn.executemany(
        "INSERT INTO maintenance_runs (command, started) VALUES ('x', ?)",
        [(old,)] * 10 + [(new,)] * 2,
    )
    conn.commit()
    assert manage_db.prune_maintenance_runs(conn, keep_days=90, keep_min=5, dry_run=True) == 7
    assert manage_db.prune_maintenance_runs(conn, keep_days=90, keep_min=5) == 7
    assert conn.execute("SELECT COUNT(*) FROM maintenance_runs").fetchone()[0] == 5


def test_compact_vec_tables_drops_empty_chunks():
    conn = sqlite3.connect(":memory:")
    try:
        embeddings.load_vec(conn)
    except Exception as e:  # pragma: no cover - extension unavailable
        pytest.skip(f"sqlite-vec unavailable: {e}")
    conn.execute(
        "CREATE VIRTUAL TABLE articles_vec USING vec0(embedding float[4], chunk_size=8)"
    )
    vecs = [(i, embeddings._serialize([float(i), 1.0, 0.0, 0.0])) for i in range(1, 41)]
    conn.executemany("INSERT INTO articles_vec (rowid, embedding) VALUES (?, ?)", vecs)
    # scattered deletes leave every chunk partly used
    conn.execute("DELETE FROM articles_vec WHERE rowid % 2 = 0")
    conn.commit()

    stats = embeddings.compact_vec_tables(conn, dry_run=True)["articles_vec"]
    assert stats == {"rows": 20, "chunks_before": 5, "chunks_after": 5}

    stats = embeddings.compact_vec_tables(conn)["articles_vec"]
    assert stats == {"rows": 20, "chunks_before": 5, "chunks_after": 3}
    kept = conn.execute("SELECT rowid, embedding FROM articles_vec ORDER BY rowid").fetchall()
    assert kept == vecs[::2]
    assert embeddings.compact_vec_tables(conn)["articles_vec"]["chunks_after"] == 3
    assert embeddings.knn(conn, "articles_vec", 1, 2)


def test_parquet_export_excludes_crossref_raw(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    from ednews.build.parquet import export_db_parquet

    db = tmp_path / "t.db"
    conn = sqlite3.connect(db)
    init_db(conn)
    conn.execute(
        "INSERT INTO articles (doi, title, crossref_raw) VALUES ('10.1/a', 'T', ?)",
        (_crossref_json(),),
    )
    conn.commit()
    conn.close()
    export_db_parquet(tmp_path, db, tables=["articles"])
    out = tmp_path / "db" / "articles.parquet"
    if not out.exists():
        pytest.skip("duckdb sqlite extension unavailable")
    cols = duckdb.sql(f"SELECT * FROM '{out}'").columns
    assert "crossref_raw" not in cols and "title" in cols
