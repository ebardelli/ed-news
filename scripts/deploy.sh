#!/usr/bin/env bash
# Deploy build/ to the `ed-news` Cloudflare Worker (see wrangler.jsonc).
# 1. Check every asset (notably build/db/*.parquet) is under the 25 MiB limit.
# 2. Write build/_headers (CORS + caching for /db/*) and build/.assetsignore.
# 3. wrangler deploy.
# Needs CLOUDFLARE_API_TOKEN (or a `wrangler login` session) when run locally.
set -euo pipefail

WRANGLER="npx --yes wrangler@4.151.1"
BUILD_DIR="build"
MAX_ASSET_BYTES=$((25 * 1024 * 1024))

if [ ! -f "$BUILD_DIR/index.html" ]; then
  echo "error: $BUILD_DIR/index.html not found; run 'uv run ednews build' first" >&2
  exit 1
fi

too_big=$(find "$BUILD_DIR" -type f -size +"$MAX_ASSET_BYTES"c)
if [ -n "$too_big" ]; then
  echo "error: assets over the 25 MiB Workers static-asset limit:" >&2
  echo "$too_big" >&2
  exit 1
fi

cat > "$BUILD_DIR/_headers" <<'HEADERS'
/db/*
  Access-Control-Allow-Origin: *
  Access-Control-Expose-Headers: Content-Length, Content-Range, ETag
  Cache-Control: public, max-age=3600
  Content-Type: application/vnd.apache.parquet
HEADERS

printf '.DS_Store\n' > "$BUILD_DIR/.assetsignore"

$WRANGLER deploy
