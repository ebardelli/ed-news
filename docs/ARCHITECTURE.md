# Architecture

This document describes the high-level architecture and design of ed-news.

## Overview

ed-news is a static site generator and feed builder for curated education news. It aggregates content from multiple sources (RSS feeds, news sites, academic journals) and produces a unified website with RSS feeds.

## System Components

### 1. Data Sources

The system pulls data from two main types of sources:

**Article Feeds** (configured in `research.json`)
- Academic journal RSS/Atom feeds
- Working paper repositories
- Configured with metadata: title, feed URL, publication ID, ISSN, and processor

**News Headlines** (configured in `news.json`)
- News site RSS feeds
- HTML-based news sites (via custom processors)
- Local news sources and aggregators

### 2. Core Modules

```
ednews/
├── cli/                    # CLI subcommands (one module per command)
│   ├── __init__.py         # Argument parser wiring and run() entrypoint
│   ├── fetch.py            # cmd_fetch
│   ├── build.py            # cmd_build
│   ├── embed.py            # cmd_embed
│   ├── db_init.py          # cmd_db_init
│   ├── issn_lookup.py      # cmd_issn_lookup
│   ├── headlines.py        # cmd_headlines
│   ├── manage_db.py        # cmd_manage_db_* handlers
│   ├── postprocess.py      # cmd_postprocess
│   ├── serve.py            # cmd_serve
│   └── common.py           # Shared CLI utilities
├── feeds.py                # Feed parsing and normalization
├── news.py                 # News headline aggregation
├── build/                  # Static site generation and rendering
│   ├── __init__.py         # build() orchestrator, paths, templates/static
│   ├── readers.py          # read_articles, read_news_headlines, firehose
│   ├── similarity.py       # Similar articles/headlines (sqlite-vec)
│   ├── rss.py              # render_rss_feeds and RSS item shaping
│   ├── dates.py            # parse_date, format_short_date
│   └── parquet.py          # export_db_parquet (DuckDB)
├── embeddings.py           # Vector embeddings for similarity
├── crossref.py             # Crossref API integration for metadata
├── config.py               # Configuration constants and paths
├── http.py                 # HTTP utilities with retry logic
├── text.py                 # Text encoding and repair utilities
├── db/                     # Database layer
│   ├── __init__.py         # DB API facade
│   ├── schema.py           # Schema initialization and views
│   ├── articles.py         # Article CRUD
│   ├── headlines.py        # Headline CRUD
│   ├── publications.py     # Publication metadata
│   ├── migrations.py       # Schema migrations
│   ├── conn.py             # Connection management
│   ├── utils.py            # DB utility functions
│   ├── maintenance.py      # Maintenance orchestration
│   ├── manage_db.py        # manage-db command implementations
│   ├── maintenance_cleanup.py
│   ├── maintenance_encoding.py
│   ├── maintenance_journal.py
│   ├── maintenance_log.py
│   ├── maintenance_rematch.py
│   ├── maintenance_remove.py
│   ├── maintenance_sync.py
│   └── maintenance_vacuum.py
└── processors/             # Feed/site-specific processors
    ├── rss.py              # Canonical RSS preprocessor
    ├── crossref.py         # Crossref postprocessor
    ├── sciencedirect.py    # ScienceDirect enrichment
    ├── edworkingpapers.py  # EdWorkingPapers processor
    ├── fcmat.py            # FCMAT site scraper
    └── pressdemocrat.py    # Press Democrat filter
```

### 3. Data Flow

```
┌─────────────────┐
│ Configuration   │
│ (research.json, │
│  news.json)     │
└────────┬────────┘
         │
         ▼
┌─────────────────┐      ┌──────────────┐
│ Feed Fetching   │─────▶│ Preprocessor │
│ (feeds.py,      │      │ (processors) │
│  news.py)       │      └──────┬───────┘
└─────────┬───────┘             │
          │                     │
          ▼                     ▼
    ┌─────────────────────────────┐
    │   SQLite Database           │
    │   (items, articles,         │
    │    headlines, publications) │
    └──────────┬──────────────────┘
               │
               ▼
    ┌──────────────────┐
    │  Postprocessor   │
    │  (Crossref, etc) │
    └──────────┬───────┘
               │
               ▼
    ┌──────────────────┐
    │   Embeddings     │
    │   (optional)     │
    └──────────┬───────┘
               │
               ▼
    ┌──────────────────┐
    │  Build/Render    │
    │  (templates)     │
    └──────────┬───────┘
               │
               ▼
    ┌──────────────────┐
    │  Static Output   │
    │  (index.html,    │
    │   RSS feeds)     │
    └──────────────────┘
```

### 4. Processing Pipeline

The system uses a **preprocessor/postprocessor** architecture:

**Preprocessors**
- Run during feed fetching
- Parse and normalize feed entries
- Examples: RSS parser, HTML scrapers
- Signature: `(session, url, publication_id=None, issn=None) -> list[dict]`

**Postprocessors**
- Run after entries are saved to the database
- Enrich articles with additional metadata (DOIs, abstracts, etc.)
- Examples: Crossref enrichment, ScienceDirect metadata
- Signature (DB-level): `(conn, feed_key, entries, session=None, publication_id=None, issn=None) -> int`
- Signature (in-memory): `(entries, session=None, publication_id=None, issn=None) -> list[dict] | None`

### 5. Database Layer

The database layer (`ednews.db`) provides:
- Schema initialization and migrations
- Article/headline CRUD operations
- Publication metadata management
- Maintenance utilities (vacuum, cleanup, sync)

All database operations use SQLite with optional `sqlite-vec` for embeddings.

## Key Design Decisions

### Feed Configuration Format

Feeds are configured in JSON with a flexible processor field:

```json
{
  "feeds": {
    "feed-key": {
      "title": "Feed Title",
      "feed": "https://example.org/feed.xml",
      "publication_id": "10.1234",
      "issn": "1234-5678",
      "processor": {"pre": "rss", "post": "crossref"}
    }
  }
}
```

The `processor` field supports:
- String: `"rss"` (preprocessor only)
- Dict: `{"pre": "rss", "post": "crossref"}` (both)
- List: `["rss", "crossref"]` (legacy format)

### Deduplication Strategy

Items are deduplicated at multiple levels:

1. **URL hash**: Items table uses `url_hash` (SHA-256 of normalized link)
2. **GUID uniqueness**: Combination of `(guid, link, title, published)`
3. **DOI uniqueness**: Articles table uses DOI as unique key
4. **Headline uniqueness**: Headlines table uses `(link, title)` as unique key

### Embeddings (Optional)

Vector embeddings enable semantic similarity search:
- Uses `nomic-embed-text-v1.5` model via the nomic SDK
- Stored in `sqlite-vec` virtual tables
- Generated on-demand via `embed` CLI command
- Powers "similar headlines" feature in the UI

### Static Site Generation

The build process:
1. Reads articles, headlines and the per-source firehose from SQLite (`read_articles`, `read_news_headlines`, `read_firehose_by_source`)
2. Applies date-based limits with same-date expansion
3. Attaches similar-item suggestions from sqlite-vec embeddings over a single connection (`attach_similar_articles`, `attach_similar_headlines`)
4. Renders Jinja2 templates
5. Generates the RSS feeds (`render_rss_feeds`: combined, research-only, headlines-only), filtering empty/placeholder items
6. Copies static assets (CSS, JS) and exports tables to Parquet (`export_db_parquet`)

Date strings in all their upstream formats are parsed by one helper, `build.parse_date`.

Failure policy: optional pieces (embeddings/sqlite-vec, missing tables in a fresh DB, the Parquet export) log a warning and degrade gracefully. Other errors propagate, so a broken build fails the workflow before deploy instead of publishing a site with empty sections.

## Extension Points

### Adding a New Preprocessor

1. Create a processor function in `ednews/processors/`
2. Export it from `ednews/processors/__init__.py`
3. Use it in feed config: `"processor": {"pre": "your-processor"}`

### Adding a New Postprocessor

1. Create a postprocessor function with appropriate signature
2. Export it from `ednews/processors/__init__.py`
3. Use it in feed config: `"processor": {"post": "your-postprocessor"}`

### Adding a New CLI Command

1. Create `ednews/cli/mycommand.py` with a `cmd_mycommand(args)` function
2. Import and wire it into the `run()` parser in `ednews/cli/__init__.py`
3. Add tests in `tests/test_cli_*.py`

## Performance Considerations

- **Concurrent Fetching**: Feed fetching uses ThreadPoolExecutor (8 workers)
- **Batch Processing**: Embeddings are generated in configurable batches (default: 64)
- **Caching**: Crossref DOI lookups are cached via `@lru_cache`
- **Connection Pooling**: HTTP requests use `requests.Session()` for connection reuse
- **Retry Logic**: All HTTP retries transient failures (connection errors, timeouts, 429/5xx). Feed fetching uses a shared `http.make_session()` session (`HTTP_RETRIES`/`HTTP_BACKOFF`); Crossref uses `http.get_json` with the `CROSSREF_*` settings

## Security

- HTTP requests use configurable timeouts to prevent hangs
- User-Agent header identifies the client
- No secrets should be committed to the repository
- Database is local SQLite (no network exposure by default)

## Testing Strategy

The project uses pytest with:
- Unit tests for individual functions
- Integration tests for Crossref API (opt-in via `RUN_CROSSREF_INTEGRATION=1`)
- Fixtures for test data in `tests/fixtures/`
- Monkeypatching for external dependencies; HTTP is mocked with `responses`
- An autouse fixture in `tests/conftest.py` points `config.DB_PATH` / `build.DB_FILE` at a per-test temp path, so tests never touch the real `ednews.db`

## Deployment

The site is served at `ed-news.ebardelli.com` by the `ed-news` Cloudflare Worker (`wrangler.jsonc`):

- `build/` is uploaded as Workers static assets, except `build/db/` (excluded via a generated `build/.assetsignore`).
- The parquet exports in `build/db/` go to the `ed-news-db` R2 bucket instead, because `articles.parquet` is over the 25 MiB per-asset limit. `assets.run_worker_first: ["/db/*"]` routes those paths to `worker/index.js`, which streams them from R2 (binding `DB_EXPORTS`) with Range, conditional-request and CORS support. URLs are unchanged (`/db/articles.parquet`, ...).
- `scripts/deploy.sh` (`just deploy`) runs the R2 upload and `wrangler deploy`. The `update ed-news website` workflow runs it after each build with the `CLOUDFLARE_TOKEN` secret, a Cloudflare API token with Account › Workers Scripts › Edit, Account › Workers R2 Storage › Edit, and Zone › Workers Routes › Edit on `ebardelli.com`.
- The SQLite working DB (`ednews.db`) is cached between CI runs in the same R2 bucket at `cache/ednews.db` (not public: the Worker only serves `db/*` keys). Both workflows restore and save it with `scripts/db-cache.sh get|put` (`just get-db` / `just put-db`).
- Because both workflows read-modify-write that cached DB, they share the `ednews-db` concurrency group so runs are serialized and can't overwrite each other's changes.
- Pushes to `main` only trigger the update workflow when code, feed config, dependencies or deploy files change (`paths:` filter); the scheduled runs are unaffected.
- CI installs with `uv sync --no-dev`. The optional `CROSSREF_MAILTO` secret is passed to the fetch and maintenance steps so Crossref requests include a contact address (Crossref "polite pool").

`ednews serve` serves a build locally for development.

The Python package can be installed via:
- `uv sync` (development)
- `pip install -e .` (editable install)
- Package distribution via setuptools
