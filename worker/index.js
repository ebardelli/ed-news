// Serves /db/* (parquet exports) from the DB_EXPORTS R2 bucket. Only /db/* reaches
// this Worker (see `run_worker_first` in wrangler.jsonc); all other paths are
// served from static assets. Supports Range and conditional requests so remote
// parquet readers (DuckDB, Arrow) can fetch just the bytes they need.

const CACHE_CONTROL = "public, max-age=3600";

// Parse a single-range "bytes=a-b" / "bytes=a-" / "bytes=-n" header into an R2 range.
// Multi-range or malformed headers return undefined (serve the whole object).
function parseRange(header) {
  const m = /^bytes=(\d*)-(\d*)$/.exec(header?.trim() ?? "");
  if (!m || (m[1] === "" && m[2] === "")) return undefined;
  if (m[1] === "") return { suffix: Number(m[2]) };
  const offset = Number(m[1]);
  return m[2] === "" ? { offset } : { offset, length: Number(m[2]) - offset + 1 };
}

function contentRange(range, size) {
  let offset;
  let length;
  if ("suffix" in range) {
    offset = Math.max(0, size - range.suffix);
    length = size - offset;
  } else {
    offset = range.offset;
    length = Math.min(range.length ?? size - offset, size - offset);
  }
  return `bytes ${offset}-${offset + length - 1}/${size}`;
}

export default {
  async fetch(request, env) {
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method Not Allowed", { status: 405, headers: { Allow: "GET, HEAD" } });
    }

    const key = decodeURIComponent(new URL(request.url).pathname.slice(1)); // "db/articles.parquet"
    if (!key.startsWith("db/")) {
      return new Response("Not Found", { status: 404 });
    }

    const range = parseRange(request.headers.get("range"));
    let object;
    try {
      object =
        request.method === "HEAD"
          ? await env.DB_EXPORTS.head(key)
          : await env.DB_EXPORTS.get(key, { range, onlyIf: request.headers });
    } catch (err) {
      // R2 rejects ranges that start past the end of the object.
      const meta = range && (await env.DB_EXPORTS.head(key));
      if (!meta) throw err;
      return new Response(null, { status: 416, headers: { "content-range": `bytes */${meta.size}` } });
    }

    if (object === null) {
      return new Response("Not Found", { status: 404 });
    }

    const headers = new Headers();
    object.writeHttpMetadata(headers);
    headers.set("etag", object.httpEtag);
    headers.set("accept-ranges", "bytes");
    headers.set("access-control-allow-origin", "*");
    headers.set("access-control-expose-headers", "content-length, content-range, etag");
    if (!headers.has("cache-control")) headers.set("cache-control", CACHE_CONTROL);

    if (request.method === "HEAD") {
      headers.set("content-length", String(object.size));
      return new Response(null, { headers });
    }

    // GET whose preconditions failed: R2 returns metadata without a body.
    if (!("body" in object)) {
      return new Response(null, { status: request.headers.has("if-match") ? 412 : 304, headers });
    }

    if (range) {
      headers.set("content-range", contentRange(range, object.size));
      return new Response(object.body, { status: 206, headers });
    }

    return new Response(object.body, { headers });
  },
};
