"""Configuration constants and project paths for ed-news.

Defines root paths for feed config files, the default SQLite DB path, user-agent
string for HTTP requests, and the default embedding model name.
"""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESEARCH_JSON = ROOT / "research.json"
# Primary JSON config file for the project
DB_PATH = ROOT / "ednews.db"

# Embedding config
USER_AGENT = "ed-news-fetcher/1.0"
DEFAULT_MODEL = "nomic-embed-text-v1.5"

# "Similar items" suggestions (ednews.build.similarity)
SIMILAR_TOP_N = 5
# Cosine distance above which a neighbour is not shown. On the current corpus
# the closest match sits around 0.19 and the 5th around 0.22-0.25.
SIMILAR_MAX_DISTANCE = 0.25
# Articles without an abstract are embedded from the title alone; titles with
# fewer words than this ("Editorial", "Book review") match each other on noise,
# so they are neither suggested nor given suggestions.
SIMILAR_MIN_TITLE_WORDS = 4

# Crossref "polite pool": requests whose User-Agent includes a mailto get more
# reliable service. Set CROSSREF_MAILTO in the environment (e.g. a GitHub
# Actions secret) rather than committing an address.
CROSSREF_MAILTO = os.environ.get("CROSSREF_MAILTO", "").strip() or None


def crossref_user_agent() -> str:
    """User-Agent for Crossref requests, including a mailto when configured."""
    contact = FEED_SITE_LINK
    if CROSSREF_MAILTO:
        contact = f"{contact}; mailto:{CROSSREF_MAILTO}"
    return f"{USER_AGENT} ({contact})"


# Retries for the shared feed-fetching session (http.make_session): connection
# errors, read errors and 429/5xx responses are retried with exponential backoff.
HTTP_RETRIES = 2
HTTP_BACKOFF = 0.5

# Crossref / HTTP fetch settings
# Read timeout (seconds) for Crossref API responses. Can be overridden by passing
# an explicit `timeout` to the db.fetch_latest_journal_works function or via
# environment variables in runtime deployments.
CROSSREF_TIMEOUT = 30
# Connect timeout (seconds) to avoid long TCP connect hangs
CROSSREF_CONNECT_TIMEOUT = 5
# Number of retries for transient errors (network/5xx/429)
CROSSREF_RETRIES = 3
# Backoff factor used by urllib3.util.retry.Retry (sleep = backoff_factor * (2 ** (retry - 1)))
CROSSREF_BACKOFF = 0.3
# Status codes that should trigger a retry
CROSSREF_STATUS_FORCELIST = [429, 500, 502, 503, 504]
# Keys dropped from the Crossref JSON ``message`` before it is stored in
# ``articles.crossref_raw``. Nothing reads them, and ``reference`` alone
# (each paper's bibliography) was ~80% of the stored bytes.
CROSSREF_DROP_KEYS = (
    "reference",
    "assertion",
    "link",
    "license",
    "funder",
    "indexed",
    "relation",
)

# ``manage-db run-all`` deletes maintenance_runs rows older than this, but
# always keeps the newest MAINTENANCE_RUNS_KEEP_MIN rows.
MAINTENANCE_RUNS_KEEP_DAYS = 90
MAINTENANCE_RUNS_KEEP_MIN = 50

# Default number of articles to include on the site build. When more than this
# number of articles share the same DATE(published) as the Nth article, all
# articles for that date are included.
ARTICLES_DEFAULT_LIMIT = 20

# Include all articles published within the last N days in the build output.
# When set, the build will request recent articles using a days-based
# selection rather than the fallback limit-based mode. Set to None to keep
# legacy limit-based behavior.
ARTICLES_INCLUDE_LAST_DAYS = 30

# Default number of headlines to include on the site build. When more than this
# number of headlines share the same DATE(published) as the Nth headline, all
# headlines for that date are included.
HEADLINES_DEFAULT_LIMIT = 20

# Maximum number of extra articles to include when expanding the selection to
# include all articles that share the Nth article's DATE(published). This
# prevents pathological cases where a single date contains hundreds or
# thousands of articles and the build would attempt to include them all.
# The effective maximum returned articles will be: limit + ARTICLES_MAX_SAME_DATE_EXTRA
ARTICLES_MAX_SAME_DATE_EXTRA = 20

# Default date to use when an item has no published/first_seen value.
# Stored as an ISO date string (YYYY-MM-DD).
DEFAULT_MISSING_DATE = "2020-01-01"

# RSS feed metadata defaults
FEED_SITE_LINK = "https://ed-news.ebardelli.com/"
FEED_TITLE_COMBINED = "Latest Education News"
FEED_TITLE_ARTICLES = "Latest Education Articles"
FEED_TITLE_HEADLINES = "Latest Education Headlines"
# Label for the research feed link on the site menu
FEED_TITLE_RESEARCH = "Ed Research"

# Titles to exclude from processing/saving. Comparison is done on the
# trimmed, lowercased title string. Add additional blacklist titles here.
TITLE_FILTERS = [
    "editorial board",
    "editorial announcement",
    "reviewer acknowledgements",
    "reviewer acknowledgments",
    "acknowledgement",
    "acknowledgment",
    "correction",
    "announcements",
]
