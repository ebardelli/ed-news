"""Export SQLite tables to Parquet (served from R2 by the Worker)."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

logger = logging.getLogger("ednews.build")

# Columns left out of the public export. ``crossref_raw`` is the stored
# Crossref response: bulky, and nothing downstream needs it.
EXCLUDE_COLUMNS: dict[str, tuple[str, ...]] = {"articles": ("crossref_raw",)}


def _sql_str(value: str) -> str:
    """Quote a string literal for DuckDB SQL."""
    return "'" + value.replace("'", "''") + "'"


def export_db_parquet(out_dir: Path, db_path: Path, tables: list | None = None):
    """Export SQLite tables to ``out_dir/db/{table}.parquet`` via DuckDB.

    Args:
        out_dir: Base output directory (typically the build dir).
        db_path: SQLite database to export.
        tables: Table names to export; defaults to articles, items,
            publications and headlines.
    """
    if tables is None:
        tables = ["articles", "items", "publications", "headlines"]

    if not db_path.exists():
        logger.debug("DB file %s does not exist; skipping parquet export", db_path)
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
            scan = f"sqlite_scan({_sql_str(str(db_path))}, {_sql_str(table)})"
            try:
                cols = {
                    r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
                }
                excluded = [c for c in EXCLUDE_COLUMNS.get(table, ()) if c in cols]
                select = "*"
                if excluded:
                    select += " EXCLUDE (" + ", ".join(f'"{c}"' for c in excluded) + ")"
                con.execute(
                    f"COPY (SELECT {select} FROM {scan}) "
                    f"TO {_sql_str(str(dest))} (FORMAT PARQUET, COMPRESSION ZSTD)"
                )
                logger.info("exported table %s -> %s", table, dest)
            except duckdb.Error as e:
                logger.error("failed to export table %s: %s", table, e)
