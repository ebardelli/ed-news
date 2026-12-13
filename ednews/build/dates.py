"""Date parsing and formatting for the site build."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

from .. import config

# Sort key / date key for rows with missing or unparseable dates.
MISSING_DATE_KEY = config.DEFAULT_MISSING_DATE
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

_DATE_FORMATS = (
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
)
_YMD_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def parse_date(value: Any) -> datetime | None:
    """Parse the assorted date formats found in feeds and Crossref data.

    Tries RFC 2822 (RSS), ISO 8601, a few common layouts, and finally any
    embedded ``YYYY-MM-DD``. Naive results are assumed to be UTC. Returns
    None when nothing matches.
    """
    if not value:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        s = str(value).strip()
        dt = None
        try:
            dt = parsedate_to_datetime(s)
        except (TypeError, ValueError, IndexError):
            pass
        if dt is None:
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            except ValueError:
                pass
        if dt is None:
            for fmt in _DATE_FORMATS:
                try:
                    dt = datetime.strptime(s, fmt)
                    break
                except ValueError:
                    continue
        if dt is None:
            m = _YMD_RE.search(s)
            if m:
                try:
                    dt = datetime.strptime(m.group(1), "%Y-%m-%d")
                except ValueError:
                    pass
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _date_key(value: Any) -> str:
    """Return ``YYYY-MM-DD`` for ``value``, or MISSING_DATE_KEY if unparseable."""
    dt = parse_date(value)
    return dt.date().isoformat() if dt else MISSING_DATE_KEY


def format_short_date(value: Any) -> str | None:
    """Format as e.g. ``Mon, 03 Nov 2025``; unparseable strings pass through."""
    if not value:
        return None
    dt = parse_date(value)
    return dt.strftime("%a, %d %b %Y") if dt else str(value)


def _format_age(dt: datetime, now: datetime) -> str:
    seconds = max(0, (now - dt).total_seconds())
    hours = int(seconds / 3600)
    days = int(seconds / 86400)
    weeks = int(days / 7)
    if hours < 1:
        return f"{int(seconds / 60)}m"
    if hours < 24:
        return f"{hours}h"
    if days < 7:
        return f"{days}d"
    if weeks < 52:
        return f"{weeks}w"
    return f"{int(weeks / 52)}y"
