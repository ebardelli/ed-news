from .common import get_conn, start_maintenance_run, finalize_maintenance_run
import logging

logger = logging.getLogger("ednews.cli.manage_db")


def cmd_manage_db_cleanup(args):
    from ..db import manage_db

    conn = get_conn()
    started, run_id = start_maintenance_run(
        conn, "cleanup-empty-articles", {"args": vars(args)}
    )
    status = "failed"
    details = {}
    try:
        if getattr(args, "dry_run", False):
            cur = conn.cursor()
            params = []
            where_clauses = [
                "(COALESCE(title, '') = '' AND COALESCE(abstract, '') = '')"
            ]
            if getattr(args, "older_than_days", None) is not None:
                from datetime import datetime, timezone, timedelta

                cutoff = (
                    datetime.now(timezone.utc)
                    - timedelta(days=int(args.older_than_days))
                ).isoformat()
                where_clauses.append(
                    "(COALESCE(fetched_at, '') != '' AND COALESCE(fetched_at, '') < ? OR COALESCE(published, '') != '' AND COALESCE(published, '') < ?)"
                )
                params.extend([cutoff, cutoff])
            where_sql = " AND ".join(where_clauses)
            cur.execute(
                f"SELECT COUNT(1) FROM articles WHERE {where_sql}", tuple(params)
            )
            row = cur.fetchone()
            count_empty = row[0] if row and row[0] else 0

            try:
                count_filtered = manage_db.cleanup_filtered_titles(
                    conn, filters=None, dry_run=True
                )
            except Exception:
                count_filtered = 0

            print(
                f"dry-run: would delete {count_empty} empty rows and {count_filtered} filtered-title rows"
            )
            status = "dry-run"
            details = {
                "would_delete_empty": count_empty,
                "would_delete_filtered": count_filtered,
            }
        else:
            deleted_empty = manage_db.cleanup_empty_articles(
                conn, older_than_days=getattr(args, "older_than_days", None)
            )
            deleted_filtered = manage_db.cleanup_filtered_titles(
                conn, filters=None, dry_run=False
            )
            total_deleted = (deleted_empty or 0) + (deleted_filtered or 0)
            print(
                f"deleted {total_deleted} rows ({deleted_empty} empty, {deleted_filtered} filtered-title)"
            )
            status = "ok"
            details = {
                "deleted_empty": deleted_empty,
                "deleted_filtered": deleted_filtered,
                "total_deleted": total_deleted,
            }
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(
            conn, "cleanup-empty-articles", run_id, started, status, details
        )
        conn.close()


def cmd_manage_db_cleanup_filtered_title(args):
    from ..db import manage_db

    conn = get_conn()
    started, run_id = start_maintenance_run(
        conn, "cleanup-filtered-title", {"args": vars(args)}
    )
    status = "failed"
    details = {}
    try:
        filters = None
        if getattr(args, "filter", None):
            filters = list(args.filter)
        elif getattr(args, "filters", None):
            filters = [f.strip() for f in str(args.filters).split(",") if f.strip()]

        if getattr(args, "dry_run", False):
            count = manage_db.cleanup_filtered_titles(
                conn, filters=filters, dry_run=True
            )
            print(f"dry-run: would delete {count} rows")
            status = "dry-run"
            details = {"would_delete_filtered": count}
        else:
            deleted = manage_db.cleanup_filtered_titles(
                conn, filters=filters, dry_run=False
            )
            print(f"deleted {deleted} rows")
            status = "ok"
            details = {"deleted_filtered": deleted}
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(
            conn, "cleanup-filtered-title", run_id, started, status, details
        )
        conn.close()


def cmd_manage_db_fix_encoding(args):
    from ..db import manage_db

    conn = get_conn()
    started, run_id = start_maintenance_run(
        conn, "fix-encoding", {"args": vars(args)}
    )
    status = "failed"
    details = {}
    try:
        result = manage_db.repair_text_encoding(
            conn, dry_run=getattr(args, "dry_run", False)
        )
        by_column = result.get("by_column", {}) or {}
        touched = ", ".join(
            f"{key}={count}" for key, count in by_column.items() if count
        )
        touched = touched or "no changes"
        if getattr(args, "dry_run", False):
            print(
                f"dry-run: would update {result.get('total_updates', 0)} fields ({touched})"
            )
            status = "dry-run"
        else:
            print(
                f"updated {result.get('total_updates', 0)} fields ({touched})"
            )
            status = "ok"
        details = result
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(conn, "fix-encoding", run_id, started, status, details)
        conn.close()


def _prune_embeddings(conn, dry_run: bool) -> None:
    try:
        from ednews import embeddings
    except ImportError as e:
        print(f"prune-embeddings: skipped ({e})")
        return
    counts = embeddings.prune_orphan_embeddings(conn, dry_run=dry_run)
    verb = "would delete" if dry_run else "deleted"
    summary = ", ".join(f"{n} from {t}" for t, n in counts.items()) or "no vec tables"
    print(f"prune-embeddings: {verb} {summary}")


def cmd_manage_db_prune_embeddings(args):
    """Delete article/headline embeddings whose source row no longer exists."""
    conn = get_conn()
    try:
        _prune_embeddings(conn, getattr(args, "dry_run", False))
    finally:
        conn.close()


def _compact(conn, dry_run: bool) -> dict:
    """Slim Crossref JSON, compact vec tables and trim maintenance_runs.

    Does not VACUUM; callers do that afterwards so the space is returned.
    """
    from ..db import manage_db

    details: dict = {}
    slim = manage_db.slim_crossref_raw_rows(conn, dry_run=dry_run)
    details["crossref_raw"] = slim
    verb = "would slim" if dry_run else "slimmed"
    print(
        f"compact: {verb} crossref_raw in {slim['rows']} rows "
        f"({slim['bytes_saved'] / 1e6:.1f} MB)"
    )
    try:
        from ednews import embeddings

        vec = embeddings.compact_vec_tables(conn, dry_run=dry_run)
        details["vec"] = vec
        for table, st in vec.items():
            print(
                f"compact: {table} {st['rows']} rows, "
                f"chunks {st['chunks_before']} -> {st['chunks_after']}"
            )
    except ImportError as e:
        print(f"compact: vec tables skipped ({e})")
    pruned = manage_db.prune_maintenance_runs(conn, dry_run=dry_run)
    details["maintenance_runs_pruned"] = pruned
    print(
        f"compact: {'would delete' if dry_run else 'deleted'} "
        f"{pruned} old maintenance_runs rows"
    )
    return details


def cmd_manage_db_compact(args):
    """Reclaim space, then VACUUM (skipped with --dry-run)."""
    from ..db import manage_db

    dry_run = getattr(args, "dry_run", False)
    conn = get_conn()
    started, run_id = start_maintenance_run(conn, "compact", {"dry_run": dry_run})
    status = "failed"
    details: dict = {}
    try:
        details = _compact(conn, dry_run)
        if not dry_run:
            ok = manage_db.vacuum_db(conn)
            print("vacuum: ok" if ok else "vacuum: failed")
        status = "ok"
    except Exception as e:
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(conn, "compact", run_id, started, status, details)
        conn.close()


def cmd_manage_db_vacuum(args):
    from ..db import manage_db

    conn = get_conn()
    started, run_id = start_maintenance_run(conn, "vacuum", {})
    status = "failed"
    details = {}
    try:
        ok = manage_db.vacuum_db(conn)
        print("vacuum: ok" if ok else "vacuum: failed")
        status = "ok" if ok else "failed"
        details = {}
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(conn, "vacuum", run_id, started, status, details)
        conn.close()


def cmd_manage_db_migrate(args):
    from ..db import manage_db

    conn = get_conn()
    started, run_id = start_maintenance_run(conn, "migrate", {})
    status = "failed"
    details = {}
    try:
        ok = manage_db.migrate_db(conn)
        print("migrate: ok" if ok else "migrate: failed")
        status = "ok" if ok else "failed"
        details = {}
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(conn, "migrate", run_id, started, status, details)
        conn.close()


def cmd_manage_db_rematch(args):
    from ..db import manage_db
    from ednews import feeds

    feed_keys = list(args.feed) if getattr(args, "feed", None) else None
    publication_id = getattr(args, "publication_id", None)

    conn = get_conn()
    started, run_id = start_maintenance_run(conn, "rematch-dois", {"args": vars(args)})
    status = "failed"
    details = {}
    try:
        res = manage_db.rematch_publication_dois(
            conn,
            publication_id=publication_id,
            feed_keys=feed_keys,
            dry_run=getattr(args, "dry_run", False),
            remove_orphan_articles=getattr(args, "remove_orphan_articles", False),
            reverify_dois=getattr(args, "reverify_dois", False),
            only_missing=getattr(args, "only_missing", False),
            only_articles=getattr(args, "only_articles", False),
        )

        if getattr(args, "dry_run", False):
            print(
                f"dry-run: would clear DOIs for feeds: {', '.join(res.get('feeds', {}).keys())}"
            )
        else:
            print(
                f"cleared {res.get('total_cleared', 0)} item DOIs; postprocessor updates: {res.get('postprocessor_results', {})}; removed_orphan_articles={res.get('removed_orphan_articles', 0)}; articles_created={res.get('articles_created_total', 0)}; articles_updated={res.get('articles_updated_total', 0)}"
            )
        status = "ok"
        details = res
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(conn, "rematch-dois", run_id, started, status, details)
        conn.close()


def cmd_manage_db_remove_feed_articles(args):
    from ..db import manage_db

    feed_keys = list(args.feed) if getattr(args, "feed", None) else None
    publication_id = getattr(args, "publication_id", None)

    conn = get_conn()
    started, run_id = start_maintenance_run(
        conn, "remove-feed-articles", {"args": vars(args)}
    )
    status = "failed"
    details = {}
    try:
        # If no feed_keys and no publication_id provided, attempt discovery:
        # - feeds present in research.json with no publication_id
        # - feeds whose DOIs do not match the configured publication_id
        if not feed_keys and not publication_id:
            try:
                from ednews import feeds as feeds_mod
            except Exception:
                feeds_mod = None

            discovered = []
            if feeds_mod:
                feeds_list = feeds_mod.load_feeds() or []
                for item in feeds_list:
                    try:
                        fk = item[0]
                        pub = item[3] if len(item) > 3 else None
                        if pub is None:
                            # configured but unmapped -> needs cleanup
                            discovered.append(fk)
                            continue
                        # Otherwise, ask the DB (via manage_db) in dry-run mode
                        c = manage_db.remove_feed_articles(
                            conn, feed_keys=[fk], publication_id=None, dry_run=True
                        )
                        if c and c > 0:
                            discovered.append(fk)
                    except Exception:
                        continue

            if not discovered:
                print("No feeds detected that need cleanup")
                status = "ok"
                details = {"discovered": []}
            else:
                print(
                    f"Discovered {len(discovered)} feeds to clean: {', '.join(discovered)}"
                )
                feed_keys = discovered

        if getattr(args, "dry_run", False):
            count = manage_db.remove_feed_articles(
                conn, feed_keys=feed_keys, publication_id=publication_id, dry_run=True
            )
            print(f"dry-run: would delete {count} article rows")
            status = "dry-run"
            details = {"would_delete": count, "feeds": feed_keys}
        else:
            deleted = manage_db.remove_feed_articles(
                conn, feed_keys=feed_keys, publication_id=publication_id, dry_run=False
            )
            print(f"deleted {deleted} article rows")
            status = "ok"
            details = {"deleted": deleted, "feeds": feed_keys}
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(
            conn, "remove-feed-articles", run_id, started, status, details
        )
        conn.close()


def cmd_manage_db_sync_publications(args):
    from ..db import manage_db
    from ednews import feeds

    feeds_list = feeds.load_feeds()
    if not feeds_list:
        print("No feeds found; nothing to sync")
        return
    conn = get_conn()
    started, run_id = start_maintenance_run(
        conn, "sync-publications", {"feed_count": len(feeds_list)}
    )
    status = "failed"
    details = {}
    try:
        count = manage_db.sync_publications_from_feeds(conn, feeds_list)
        print(f"synced {count} publications")
        status = "ok"
        details = {"synced": count}
    except Exception as e:
        status = "failed"
        details = {"error": str(e)}
        raise
    finally:
        finalize_maintenance_run(
            conn, "sync-publications", run_id, started, status, details
        )
        conn.close()


def cmd_manage_db_run_all(args):
    from ednews.db import manage_db
    from ednews import feeds

    print("Running migrations...")
    conn = get_conn()
    try:
        mig_ok = manage_db.migrate_db(conn)
        print("migrate: ok" if mig_ok else "migrate: failed")
    finally:
        conn.close()

    print("Syncing publications from feeds...")
    try:
        conn = get_conn()
        try:
            feeds_list = feeds.load_feeds()
            if feeds_list:
                synced = manage_db.sync_publications_from_feeds(conn, feeds_list)
                print(f"synced {synced} publications")
            else:
                print("no feeds found; skipping sync-publications")
        finally:
            conn.close()
    except Exception:
        logger.exception("sync-publications failed")

    print("Running cleanup steps...")
    try:
        conn = get_conn()
        try:
            if getattr(args, "dry_run", False):
                cur = conn.cursor()
                params = []
                where_clauses = [
                    "(COALESCE(title, '') = '' AND COALESCE(abstract, '') = '')"
                ]
                if getattr(args, "older_than_days", None) is not None:
                    from datetime import datetime, timezone, timedelta

                    cutoff = (
                        datetime.now(timezone.utc)
                        - timedelta(days=int(args.older_than_days))
                    ).isoformat()
                    where_clauses.append(
                        "(COALESCE(fetched_at, '') != '' AND COALESCE(fetched_at, '') < ? OR COALESCE(published, '') != '' AND COALESCE(published, '') < ?)"
                    )
                    params.extend([cutoff, cutoff])
                where_sql = " AND ".join(where_clauses)
                cur.execute(
                    f"SELECT COUNT(1) FROM articles WHERE {where_sql}", tuple(params)
                )
                row = cur.fetchone()
                count_empty = row[0] if row and row[0] else 0
                count_filtered = manage_db.cleanup_filtered_titles(
                    conn, filters=None, dry_run=True
                )
                print(
                    f"dry-run: would delete {count_empty} empty rows and {count_filtered} filtered-title rows"
                )
            else:
                deleted_empty = manage_db.cleanup_empty_articles(
                    conn, older_than_days=getattr(args, "older_than_days", None)
                )
                deleted_filtered = manage_db.cleanup_filtered_titles(
                    conn, filters=None, dry_run=False
                )
                total_deleted = (deleted_empty or 0) + (deleted_filtered or 0)
                print(
                    f"deleted {total_deleted} rows ({deleted_empty} empty, {deleted_filtered} filtered-title)"
                )
        finally:
            conn.close()
    except Exception:
        logger.exception("cleanup steps failed")

    print("Pruning orphaned embeddings...")
    try:
        conn = get_conn()
        try:
            _prune_embeddings(conn, getattr(args, "dry_run", False))
        finally:
            conn.close()
    except Exception:
        logger.exception("prune-embeddings failed in run-all")

    print("Compacting...")
    try:
        conn = get_conn()
        try:
            _compact(conn, getattr(args, "dry_run", False))
        finally:
            conn.close()
    except Exception:
        logger.exception("compact failed in run-all")

    print("Running VACUUM...")
    try:
        conn = get_conn()
        try:
            ok = manage_db.vacuum_db(conn)
            print("vacuum: ok" if ok else "vacuum: failed")
        finally:
            conn.close()
    except Exception:
        logger.exception("vacuum failed in run-all")
