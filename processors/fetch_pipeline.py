"""Shared extraction ladder: direct fetch, proxy retry, channel fallback."""

import asyncio
import time
from typing import Dict, NamedTuple, Optional, Tuple

from backends.wordpress_rest import fetch_post_body
from channels.portal_news import (
    _domain_of,
    extract_clean_article_text,
    extract_title,
    is_cloudflare_challenge,
    paragraph_text_ratio,
)
from processors import session_store
from processors.cleaner import clean_news_text, normalize_article
from processors.content_policy import MIN_BODY_CHARS, REJECT, shape_decision
from processors.date_meta import published_date_from_html
from processors.domain_policy import DomainCircuitBreaker, default_circuit_breaker
from processors.http_client import default_http_client
from processors.record_writer import MIN_QUALITY_CHARS
from processors.url_filters import REASON_LISTING_PAGE, is_listing_url

RETRY_STATUSES = (0, 202, 403, 429, 503)
SESSION_REFRESH_SECONDS = 60.0
DEFAULT_HEADLESS_ESCALATIONS = 50
DEFAULT_JINA_ESCALATIONS = 200


class EscalationBudget:
    """Caps expensive anti-bot escalations for one worker run.

    Headless Chromium costs seconds per page and Jina Reader adds a network
    hop, so both rungs are metered and a blocked portal cannot consume the
    whole run's time budget. The ladder stays off when no budget is supplied.
    """

    def __init__(
        self,
        max_headless: int = DEFAULT_HEADLESS_ESCALATIONS,
        max_jina: int = DEFAULT_JINA_ESCALATIONS,
    ):
        self._remaining = {"headless": max(0, int(max_headless)), "jina": max(0, int(max_jina))}

    def take(self, rung: str) -> bool:
        remaining = self._remaining.get(rung, 0)
        if remaining <= 0:
            return False
        self._remaining[rung] = remaining - 1
        return True

    def remaining(self, rung: str) -> int:
        return self._remaining.get(rung, 0)


# domain -> (session file mtime_ns, checked_at, (cookies, user_agent) or None)
_domain_sessions: Dict[str, Tuple[Optional[int], float, Optional[Tuple[Dict[str, str], Optional[str]]]]] = {}


def _session_mtime(domain: str) -> Optional[int]:
    try:
        return session_store.session_path(domain).stat().st_mtime_ns
    except OSError:
        return None


def domain_session(domain: str) -> Optional[Tuple[Dict[str, str], Optional[str]]]:
    """Returns the stored browser session for a domain, reloading when the file changes.

    The file mtime catches a session written by sync-firefox-session while the
    worker runs; the TTL reloads at least once a minute so a rewrite with an
    unchanged timestamp still lands.
    """
    if not domain:
        return None
    now = time.monotonic()
    mtime = _session_mtime(domain)
    cached = _domain_sessions.get(domain)
    if cached is not None:
        cached_mtime, checked_at, value = cached
        if cached_mtime == mtime and now - checked_at < SESSION_REFRESH_SECONDS:
            return value
    cookies = session_store.load(domain)
    value = (cookies, session_store.load_user_agent(domain)) if cookies else None
    _domain_sessions[domain] = (mtime, now, value)
    return value


def reset_domain_sessions() -> None:
    """Forgets cached sessions so the next lookup re-reads disk."""
    _domain_sessions.clear()


def _is_blocked(status: int, html: Optional[str]) -> bool:
    """True when the response is not a page the extractor should bother reading."""
    return status in RETRY_STATUSES or not html or is_cloudflare_challenge(status, html)


def _blocked_reason(status: int, html: Optional[str]) -> str:
    if status == 0:
        return "HTTP 0 Timeout or network error"
    if status == 200 and not html:
        return "Empty response body"
    if html and is_cloudflare_challenge(status, html):
        return f"Anti-bot challenge (HTTP {status})"
    return f"HTTP {status} Blocked"


_headless_backend = None
_jina_backend = None


def _get_headless_backend():
    global _headless_backend
    if _headless_backend is None:
        from backends.headless_browser import HeadlessBrowserBackend
        _headless_backend = HeadlessBrowserBackend()
    return _headless_backend


def _get_jina_backend():
    global _jina_backend
    if _jina_backend is None:
        from backends.jina_reader import JinaReaderBackend
        _jina_backend = JinaReaderBackend()
    return _jina_backend
REASON_NOT_FOUND = "HTTP 404 Not Found"
REASON_TOO_SHORT = "Content length below minimum threshold"
REASON_REJECTED = "Content shape rejected"


class FetchResult(NamedTuple):
    """Outcome of one article extraction attempt.

    quality/content_chars/label are carried on the success path so the caller
    can tag the record without measuring the body a second time.
    """

    content: Optional[str]
    backend: Optional[str]
    reason: Optional[str]
    title: str = ""
    published_date: str = ""
    content_chars: int = 0
    quality: str = "ok"
    label: str = ""


def _success(
    content: str,
    backend: str,
    title: str = "",
    published_date: str = "",
    url: str = "",
    paragraph_ratio: Optional[float] = None,
) -> FetchResult:
    """Builds a result carrying the body's shape label and quality.

    A rejected shape returns no content. An error page or a reader envelope is
    not an article, and writing one into a record is what put 7.344 envelope
    bodies into the corpus; the caller keeps the reason so the frontier row
    says why the URL produced nothing.
    """
    label, quality, _ = shape_decision(content, url, paragraph_ratio=paragraph_ratio)
    if quality == REJECT:
        return FetchResult(None, backend, REASON_REJECTED, quality=REJECT, label=label)
    if len(content) < MIN_BODY_CHARS:
        return FetchResult(None, backend, REASON_TOO_SHORT, quality=REJECT, label=label)
    return FetchResult(content, backend, None, title, published_date, len(content), quality, label)


def _result_paragraph_ratio(res: dict) -> Optional[float]:
    ratio = res.get("paragraph_ratio")
    if ratio is not None:
        return ratio
    html = res.get("html")
    if html:
        return paragraph_text_ratio(html)
    return None


async def _escalate(
    url: str,
    min_content_length: int,
    budget: Optional[EscalationBudget],
    headless_backend,
    jina_backend,
) -> Optional[FetchResult]:
    """Runs the headless then Jina rungs for a blocked or challenged response."""
    if budget is None:
        return None
    rejected: Optional[FetchResult] = None
    if headless_backend is not None:
        headless_ready = True
    else:
        headless_backend = _get_headless_backend()
        headless_ready = bool(getattr(headless_backend, "browser_path", None))
    if headless_ready and budget.take("headless"):
        res = await asyncio.to_thread(headless_backend.extract, url)
        if res.get("status") == "success":
            content = normalize_article(res.get("content") or "")
            if len(content) >= min_content_length:
                result = _success(
                    content,
                    res.get("backend", "headless_browser"),
                    res.get("title") or "",
                    res.get("published_date") or "",
                    url,
                    paragraph_ratio=_result_paragraph_ratio(res),
                )
                if result.content is not None:
                    return result
                rejected = result
    if budget.take("jina"):
        backend = jina_backend or _get_jina_backend()
        res = await asyncio.to_thread(backend.read_markdown, url)
        if res.get("status") == "success":
            content = normalize_article(clean_news_text(res.get("content") or ""))
            if len(content) >= min_content_length:
                result = _success(
                    content,
                    res.get("backend", "jina_reader"),
                    res.get("title") or "",
                    res.get("published_date") or "",
                    url,
                    paragraph_ratio=_result_paragraph_ratio(res),
                )
                if result.content is not None:
                    return result
                rejected = result
    return rejected


async def fetch_article(
    session,
    curl_backend,
    channel,
    url: str,
    min_content_length: int,
    fallback_min_content_length: Optional[int] = None,
    wp_api_base: Optional[str] = None,
    min_quality_chars: int = MIN_QUALITY_CHARS,
    html_source=None,
    budget: Optional[EscalationBudget] = None,
    headless_backend=None,
    jina_backend=None,
    breaker: Optional[DomainCircuitBreaker] = None,
) -> FetchResult:
    """Fetches and cleans one article, falling back to the channel extractor.

    When the portal exposes WordPress REST, the article body is read from JSON
    first: the response is tens of kilobytes instead of hundreds, and it is the
    publisher's own markup rather than a theme scrape.

    A 404 short-circuits without proxy retry because the page is gone. Any other
    blocked or challenged response is retried through the rotating proxy, then
    the stored browser session, then the headless and Jina rungs when a budget
    is supplied, before the channel extractor is consulted.

    `min_quality_chars` is still accepted for callers that pass it and no longer
    has any effect: quality comes from the body's shape, not its length.

    `html_source` is a capture store (duck-typed: read(url) -> (status, html) or
    None, write(url, status, html, backend)). Production calls leave it unset,
    so a harvest can never read a cache by accident; the probe script passes one
    to record or replay responses.
    """
    if is_listing_url(url):
        return FetchResult(None, None, REASON_LISTING_PAGE)

    if fallback_min_content_length is None:
        fallback_min_content_length = min_content_length

    # The last body the shape rules rejected. Kept so a URL that only ever
    # produced an error page reports that instead of "too short".
    rejected: Optional[FetchResult] = None
    domain = _domain_of(url)
    breaker = breaker or default_circuit_breaker

    def _keep(result: FetchResult) -> FetchResult:
        breaker.record_success(domain)
        return result

    if wp_api_base:
        post = await fetch_post_body(session, curl_backend, wp_api_base, url)
        if post:
            content = normalize_article(post.get("content") or "")
            if len(content) >= min_content_length:
                result = _success(
                    content, "wordpress_rest", post.get("title") or "", post.get("date") or "", url=url,
                )
                if result.content is not None:
                    return _keep(result)
                rejected = result

    def _accept(status: int, html: Optional[str], backend: str) -> Optional[FetchResult]:
        """Returns a result when this response is good enough to keep."""
        nonlocal rejected
        if status != 200 or not html or is_cloudflare_challenge(status, html):
            return None
        # Normalize before the gate: a body that is only a dateline and a
        # cross-link line should not pass just because those lines are long.
        content = normalize_article(extract_clean_article_text(html, domain))
        if len(content) < min_content_length:
            return None
        result = _success(
            content,
            backend,
            extract_title(html, url),
            published_date_from_html(html),
            url=url,
            paragraph_ratio=paragraph_text_ratio(html),
        )
        if result.content is None:
            # A rejected shape means this rung produced no article, so the next
            # rung still gets a turn: an envelope comes from the fetch, not the URL.
            rejected = result
            return None
        return result

    status, html = 0, None
    blocked_response = False
    if session is not None:

        async def _fetch(target_url: str, **kwargs):
            """Reads one response through the store when replaying, else the network."""
            if html_source is not None:
                cached = html_source.read(target_url)
                if cached is not None:
                    return cached
            status, body = await curl_backend.fetch_async(session, target_url, **kwargs)
            html = body.decode("utf-8", "replace") if isinstance(body, (bytes, bytearray)) else body
            if html_source is not None:
                html_source.write(target_url, status, html, "curl_impersonate")
            return status, html

        status, html = await _fetch(url)
        if status == 404:
            breaker.record_success(domain)
            return FetchResult(None, None, REASON_NOT_FOUND)

        accepted = _accept(status, html, "curl_impersonate")
        if accepted is not None:
            return _keep(accepted)

        if _is_blocked(status, html):
            proxy = default_http_client.get_active_proxy()
            if proxy:
                status, html = await _fetch(url, proxy=proxy)
                accepted = _accept(status, html, "curl_impersonate")
                if accepted is not None:
                    return _keep(accepted)

            # A 202 or a challenge page is the WAF asking who you are, not what
            # you want. Replay the browser session captured for this domain: the
            # cookie carries the clearance the challenge is looking for, and a
            # rotating proxy carries nothing.
            stored = domain_session(domain)
            if stored:
                cookies, user_agent = stored
                status, html = await _fetch(url, cookies=cookies, user_agent=user_agent)
                accepted = _accept(status, html, "curl_session")
                if accepted is not None:
                    return _keep(accepted)

            if _is_blocked(status, html):
                escalated = await _escalate(
                    url, min_content_length, budget, headless_backend, jina_backend
                )
                if escalated is not None:
                    if escalated.content is not None:
                        return _keep(escalated)
                    rejected = escalated
            blocked_response = _is_blocked(status, html)

    channel_config = {"disable_headless": True}
    if blocked_response:
        # The explicit ladder already ran headless and Jina under budget.
        channel_config["order"] = ["direct_http"]
    if html_source is not None:
        channel_config["html_sink"] = html_source
    res = await asyncio.to_thread(channel.extract, url, channel_config)
    if res.get("status") == "success":
        content = normalize_article(res.get("content") or "")
        if len(content) >= fallback_min_content_length:
            result = _success(
                content,
                res.get("backend", "direct_http"),
                res.get("title") or "",
                res.get("published_date") or "",
                url,
                paragraph_ratio=_result_paragraph_ratio(res),
            )
            if result.content is not None:
                return _keep(result)
            rejected = result
    if blocked_response:
        breaker.record_blocked(domain)
        return rejected or FetchResult(None, None, _blocked_reason(status, html))
    if session is not None:
        breaker.record_success(domain)
    return rejected or FetchResult(None, None, REASON_TOO_SHORT)
