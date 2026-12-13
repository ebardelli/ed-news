#!/usr/bin/env bash
# Download/upload the working SQLite DB (ednews.db) to the R2 cache.
# Lives at ed-news-db/cache/ednews.db; the bucket isn't bound to the Worker, so it isn't public.
# Usage: scripts/db-cache.sh get|put
# Needs CLOUDFLARE_API_TOKEN (or a `wrangler login` session) and Node >= 22.
set -euo pipefail

WRANGLER="npx --yes wrangler@4.151.1"
OBJECT="ed-news-db/cache/ednews.db"
DB_FILE="ednews.db"

case "${1:-}" in
  get) args=(r2 object get "$OBJECT" --file "$DB_FILE" --remote) ;;
  put) args=(r2 object put "$OBJECT" --file "$DB_FILE" --remote) ;;
  *) echo "usage: $0 get|put" >&2; exit 2 ;;
esac

# Large transfers occasionally fail transiently (seen: a one-off 401); retry.
for attempt in 1 2 3; do
  $WRANGLER "${args[@]}" && exit 0
  echo "attempt $attempt failed; retrying in 10s" >&2
  sleep 10
done
exit 1
