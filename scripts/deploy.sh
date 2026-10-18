#!/usr/bin/env bash
# Deploy build/ to the `ed-news` Cloudflare Worker (see wrangler.jsonc).
# 1. Upload build/db/*.parquet to the ed-news-db R2 bucket (served at /db/*).
# 2. Exclude build/db/ from static assets (over the 25 MiB per-asset limit).
# 3. wrangler deploy.
# Needs CLOUDFLARE_API_TOKEN (or a `wrangler login` session) when run locally.
set -euo pipefail

WRANGLER="npx --yes wrangler@4.151.1"
BUILD_DIR="build"

if [ ! -f "$BUILD_DIR/index.html" ]; then
  echo "error: $BUILD_DIR/index.html not found; run 'uv run ednews build' first" >&2
  exit 1
fi

shopt -s nullglob
for f in "$BUILD_DIR"/db/*.parquet; do
  $WRANGLER r2 object put "ed-news-db/db/$(basename "$f")" \
    --file "$f" \
    --content-type application/vnd.apache.parquet \
    --cache-control "public, max-age=3600" \
    --remote
done

printf 'db/\n.DS_Store\n' > "$BUILD_DIR/.assetsignore"

$WRANGLER deploy
