"""Synchronous facade over the harvest article ladder for backfill workers.

Backfill runs its extraction phase in a ThreadPoolExecutor. Each worker thread
gets one event loop and one curl_cffi session so the same seven-rung ladder the
harvester uses (WordPress REST, direct impersonation, proxy retry, saved
session, headless, Jina Reader, channel extractor) runs per URL without
rebuilding connections.
"""

from __future__ import annotations

import asyncio
import atexit
from html import escape
import threading
from typing import Any, List, Optional, Tuple

import requests

from backends.curl_impersonate import CurlImpersonateBackend
from channels.portal_news import PortalNewsChannel
from processors.content_policy import MIN_BODY_CHARS
from processors.domain_policy import DomainCircuitBreaker
from processors.fetch_pipeline import EscalationBudget, fetch_article
from processors.portal_catalog import wp_api_base_for
from processors.url_filters import strip_single_page_params

_local = threading.local()
_runtimes: List["_Runtime"] = []
_runtimes_lock = threading.Lock()


class LadderResponse:
    """The response attributes topic_backfill.extract_article reads."""

    def __init__(self, url: str, html: str, backend: str, precleaned: str):
        self.url = url
        self.status_code = 200
        self.text = html
        self.content = html.encode("utf-8")
        self.backend = backend
        self.precleaned_content = precleaned


class _Capture:
    """Records HTML responses written by ladder rungs (read side stays empty)."""

    def __init__(self) -> None:
        self.writes: List[Tuple[str, int, str, str]] = []

    def read(self, url: str) -> None:
        return None

    def write(self, url: str, status: int, html: Optional[str], backend: str) -> None:
        if status == 200 and html:
            self.writes.append((url, status, html, backend))

    def pick(self, backend: str) -> Optional[Tuple[str, int, str, str]]:
        if not self.writes:
            return None
        if backend == "direct_http":
            # direct_http may consolidate paginated pages; the first page is
            # the article page that carries the publication metadata.
            return next((item for item in self.writes if item[3] == "direct_http"), None)
        return self.writes[-1]


def _synthetic_html(content: str, title: str, published_date: str) -> str:
    """Builds the minimal HTML page needed when a rung returns text only."""
    paragraphs = "".join(
        f"<p>{escape(part)}</p>" for part in (content or "").splitlines() if part.strip()
    )
    meta = (
        f'<meta property="article:published_time" content="{escape(published_date)}">'
        if published_date else ""
    )
    return (
        f"<!doctype html><html><head><title>{escape(title or '')}</title>{meta}</head>"
        f"<body><article>{paragraphs}</article></body></html>"
    )


class _Runtime:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.curl = CurlImpersonateBackend()
        self.session = self.curl.create_async_session()
        self.channel = PortalNewsChannel()
        self.budget = EscalationBudget()
        self.breaker = DomainCircuitBreaker()

    def fetch(self, url: str, domain: str) -> Tuple[Any, _Capture]:
        capture = _Capture()
        result = self.loop.run_until_complete(
            fetch_article(
                self.session,
                self.curl,
                self.channel,
                url,
                min_content_length=MIN_BODY_CHARS,
                fallback_min_content_length=MIN_BODY_CHARS,
                wp_api_base=wp_api_base_for(domain),
                html_source=capture,
                budget=self.budget,
                breaker=self.breaker,
            )
        )
        return result, capture

    def close(self) -> None:
        try:
            if self.session is not None and hasattr(self.session, "close"):
                self.loop.run_until_complete(self.session.close())
        except Exception:
            pass
        finally:
            self.loop.close()


def _runtime() -> _Runtime:
    runtime = getattr(_local, "runtime", None)
    if runtime is None:
        runtime = _Runtime()
        _local.runtime = runtime
        with _runtimes_lock:
            _runtimes.append(runtime)
    return runtime


def close_runtimes() -> None:
    with _runtimes_lock:
        runtimes = list(_runtimes)
        _runtimes.clear()
    for runtime in runtimes:
        runtime.close()


atexit.register(close_runtimes)


def fetch_article_response(url: str, domain: str) -> LadderResponse:
    """Fetches one article through the harvest ladder.

    Returns a response-like object carrying the successful HTML when a rung
    produced one, otherwise a minimal HTML document built from the extracted
    body, title and publication date. Raises requests.RequestException when
    every rung fails so callers record fetch_failed and can try Wayback.
    """
    result, capture = _runtime().fetch(url, domain)
    if result.content is None:
        bare_url = strip_single_page_params(url)
        if bare_url != url:
            retry, retry_capture = _runtime().fetch(bare_url, domain)
            if retry.content is not None:
                url, result, capture = bare_url, retry, retry_capture
    if result.content is None:
        raise requests.HTTPError(result.reason or "All fetch rungs failed")
    backend = result.backend or ""
    picked = capture.pick(backend)
    if picked is not None:
        return LadderResponse(picked[0] or url, picked[2], backend, result.content)
    html = _synthetic_html(result.content, result.title or "", result.published_date or "")
    return LadderResponse(url, html, backend, result.content)
