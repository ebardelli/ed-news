"""HTTP helpers with retry/backoff/jitter and simple metrics for ed-news.

Two ways to get retries, never both on the same request:

- ``make_session()`` returns a ``requests.Session`` whose adapter retries
  transient failures (urllib3 ``Retry``). Feed fetching and processors use
  this session via ``session.get``.
- ``request_with_retries`` / ``get_json`` / ``get_text`` retry in Python with
  exponential backoff and jitter. Pass ``session=`` a plain
  ``requests.Session`` (not one from ``make_session``) to reuse connections.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Iterable
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger("ednews.http")

DEFAULT_STATUS_FORCELIST = (429, 500, 502, 503, 504)

# Simple in-process metrics counters (module-level).
metrics = {
    "requests_total": 0,
    "requests_failed": 0,
    "requests_retried": 0,
}


class RetryableStatusError(requests.HTTPError):
    """Raised for responses whose status code is in the retry forcelist."""


def make_session(
    retries: int = 2,
    backoff: float = 0.5,
    status_forcelist: Iterable[int] | None = None,
) -> requests.Session:
    """Return a ``requests.Session`` that retries transient GET/HEAD failures.

    Connection errors, read errors and statuses in ``status_forcelist``
    (429/5xx by default) are retried up to ``retries`` times with exponential
    backoff. After the last attempt the final response is returned as-is, so
    callers still use ``raise_for_status()``.
    """
    retry = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=backoff,
        status_forcelist=tuple(
            DEFAULT_STATUS_FORCELIST if status_forcelist is None else status_forcelist
        ),
        allowed_methods=frozenset({"GET", "HEAD"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def request_with_retries(
    method: str,
    url: str,
    params=None,
    headers=None,
    timeout=(5, 30),
    retries: int = 3,
    backoff: float = 0.3,
    status_forcelist: Iterable[int] | None = None,
    session: requests.Session | None = None,
) -> requests.Response:
    """Perform an HTTP request with retry/backoff/jitter.

    Only transient failures are retried: connection errors, read timeouts and
    responses whose status is in ``status_forcelist`` (429/5xx by default).
    Other HTTP errors (e.g. 404, 403) are raised immediately since retrying
    them cannot succeed.

    Args:
        method: HTTP method.
        url: URL to request.
        params: optional query params.
        headers: optional headers.
        timeout: tuple (connect, read) or single float read timeout.
        retries: number of retry attempts (total attempts = retries + 1).
        backoff: base factor for exponential backoff.
        status_forcelist: status codes considered retryable.
        session: optional plain ``requests.Session`` for connection reuse.

    Returns:
        requests.Response on success.

    Raises:
        requests.RequestException from the last failed attempt.
    """
    retry_statuses = set(
        DEFAULT_STATUS_FORCELIST if status_forcelist is None else status_forcelist
    )
    attempts = max(1, int(retries) + 1)

    for attempt in range(1, attempts + 1):
        metrics["requests_total"] += 1
        try:
            client = session if session is not None else requests
            if method.upper() == "GET":
                resp = client.get(url, params=params, headers=headers, timeout=timeout)
            else:
                resp = client.request(
                    method, url, params=params, headers=headers, timeout=timeout
                )
            if resp.status_code in retry_statuses:
                raise RetryableStatusError(f"status={resp.status_code}", response=resp)
            # Non-retryable 4xx/5xx propagate immediately (not caught below).
            resp.raise_for_status()
            return resp
        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            RetryableStatusError,
        ) as e:
            if attempt >= attempts:
                metrics["requests_failed"] += 1
                logger.warning(
                    "HTTP request failed after %d attempts for %s: %s", attempts, url, e
                )
                raise
            metrics["requests_retried"] += 1
            logger.debug(
                "HTTP request attempt %d/%d failed for %s: %s", attempt, attempts, url, e
            )
            # exponential backoff with +/-20% jitter
            sleep_for = backoff * (2 ** (attempt - 1)) * (0.8 + random.random() * 0.4)
            time.sleep(sleep_for)
        except requests.HTTPError:
            metrics["requests_failed"] += 1
            raise

    raise AssertionError("unreachable")  # pragma: no cover


def get_json(
    url: str,
    params=None,
    headers=None,
    timeout=(5, 30),
    retries: int = 3,
    backoff: float = 0.3,
    status_forcelist: Iterable[int] | None = None,
    session: requests.Session | None = None,
) -> Any:
    """GET ``url`` and decode the JSON body.

    Returns None when the body is not valid JSON. Network/HTTP errors propagate.
    """
    resp = request_with_retries(
        "GET",
        url,
        params=params,
        headers=headers,
        timeout=timeout,
        retries=retries,
        backoff=backoff,
        status_forcelist=status_forcelist,
        session=session,
    )
    try:
        return resp.json()
    except ValueError:
        logger.debug("Response from %s is not valid JSON", url)
        return None


def get_text(
    url: str,
    params=None,
    headers=None,
    timeout=(5, 30),
    retries: int = 3,
    backoff: float = 0.3,
    status_forcelist: Iterable[int] | None = None,
    session: requests.Session | None = None,
) -> str:
    """GET ``url`` and return the decoded text body. Errors propagate."""
    resp = request_with_retries(
        "GET",
        url,
        params=params,
        headers=headers,
        timeout=timeout,
        retries=retries,
        backoff=backoff,
        status_forcelist=status_forcelist,
        session=session,
    )
    return resp.text
