"""Space-reclaiming maintenance: slim stored Crossref JSON, trim the run log."""

import logging
import sqlite3
from datetime import datetime, timedelta, timezone

from .. import config

logger = logging.getLogger("ednews.manage_db.maintenance.compact")


def slim_crossref_raw_rows(conn: sqlite3.Connection, dry_run: bool = False) -> dict:
    """Apply ``crossref.slim_crossref_raw`` to every stored ``articles.crossref_raw``.

    Returns ``{"rows": n_changed, "bytes_saved": n}``. Idempotent: rows that
    are already slim (or are XML / unparseable) are left alone.
    """
    from ..crossref import slim_crossref_raw

    cur = conn.cursor()
    rows = cur.execute(
        "SELECT id, crossref_raw FROM articles WHERE crossref_raw LIKE '{%'"
    ).fetchall()
    updates = []
    saved = 0
    for aid, raw in rows:
        slim = slim_crossref_raw(raw)
        if slim is not None and slim != raw:
            updates.append((slim, aid))
            saved += len(raw.encode()) - len(slim.encode())
    if updates and not dry_run:
        cur.executemany("UPDATE articles SET crossref_raw = ? WHERE id = ?", updates)
        conn.commit()
    logger.info(
        "slim_crossref_raw_rows: %s %d rows, %.1f MB",
        "would slim" if dry_run else "slimmed",
        len(updates),
        saved / 1e6,
    )
    return {"rows": len(updates), "bytes_saved": saved}


def prune_maintenance_runs(
    conn: sqlite3.Connection,
    keep_days: int | None = None,
    keep_min: int | None = None,
    dry_run: bool = False,
) -> int:
    """Delete ``maintenance_runs`` rows started more than ``keep_days`` ago,
    always keeping the newest ``keep_min`` rows. Returns the count deleted."""
    if keep_days is None:
        keep_days = config.MAINTENANCE_RUNS_KEEP_DAYS
    if keep_min is None:
        keep_min = config.MAINTENANCE_RUNS_KEEP_MIN
    cutoff = (datetime.now(timezone.utc) - timedelta(days=keep_days)).isoformat()
    cur = conn.cursor()
    where = (
        "COALESCE(started, '') != '' AND started < ? "
        "AND id NOT IN (SELECT id FROM maintenance_runs ORDER BY id DESC LIMIT ?)"
    )
    params = (cutoff, keep_min)
    if dry_run:
        row = cur.execute(
            f"SELECT COUNT(*) FROM maintenance_runs WHERE {where}", params
        ).fetchone()
        return int(row[0]) if row else 0
    cur.execute(f"DELETE FROM maintenance_runs WHERE {where}", params)
    conn.commit()
    return cur.rowcount or 0


__all__ = ["slim_crossref_raw_rows", "prune_maintenance_runs"]
