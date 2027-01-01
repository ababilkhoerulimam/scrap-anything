"""Additional archive discovery sources: WordPress REST and sitemap archives.

Both return candidate rows compatible with ``topic backfill --search-results``:
``{"url": ..., "queries": [...], "date_hint": "YYYY-MM-DD"}``. The date hint is
only a discovery aid; ``archive verify`` still confirms the real publication
date from the article page.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections import Counter, deque
from datetime import date, timedelta
from gzip import GzipFile
from io import BytesIO
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlencode, urlsplit
from xml.etree import ElementTree as ET
from zlib import error as ZlibError

from processors.archive_registry import ArchiveSpec
from processors.date_meta import parse_published_date
from processors.dedup import url_key
from processors.http_client import default_http_client
from processors.url_filters import is_listing_url

logger = logging.getLogger("discovery_sources")

BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "id-ID,id;q=0.9,en;q=0.8",
}
MAX_BODY = 8 * 1024 * 1024
SITEMAP_PATHS = ("/sitemap.xml", "/sitemap_index.xml", "/wp-sitemap.xml", "/news-sitemap.xml")
NON_ARTICLE = re.compile(r"\.(?:pdf|xml|gz|jpg|jpeg|png|webp|mp[34]|zip)$", re.I)
_DATE_IN_URL = re.compile(r"/((?:19|20)\d{2})[/-](\d{2})[/-](\d{2})(?:/|$)")

Fetcher = Callable[[str], Tuple[int, bytes, Any]]


def _allowed(url: str, domain: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return host == domain or host.endswith("." + domain)


def _url_date(url: str) -> Optional[date]:
    match = _DATE_IN_URL.search(urlsplit(url).path)
    if not match:
        return None
    try:
        return date(*map(int, match.groups()))
    except ValueError:
        return None


def month_windows(start: date, end: date):
    """Yields (first_day, last_day) per calendar month inside [start, end]."""
    cur = start
    while cur <= end:
        if cur.month == 12:
            last = date(cur.year, 12, 31)
        else:
            last = date(cur.year, cur.month + 1, 1) - timedelta(days=1)
        yield cur, min(end, last)
        cur = last + timedelta(days=1)


def _default_fetcher(timeout: float) -> Fetcher:
    return lambda url: default_http_client.fetch(
        url, headers=BROWSER_HEADERS, timeout=timeout, use_jitter=False,
    )


def _fetch(fetch: Fetcher, url: str, metrics: Counter) -> Optional[Tuple[int, bytes]]:
    metrics["requests"] += 1
    try:
        status, body, _ = fetch(url)
    except Exception as exc:
        metrics["request_failed"] += 1
        logger.debug("discovery fetch failed url=%s err=%s", url, exc)
        return None
    metrics[f"http_{status}"] += 1
    return int(status), body or b""


def _regex_ok(regex: Optional[re.Pattern], path: str) -> bool:
    return regex is None or not regex.pattern or bool(regex.search(path))


def discover_wordpress(
    domain: str,
    start: date,
    end: date,
    *,
    wp_api_base: str = "",
    article_regex: Optional[re.Pattern] = None,
    per_page: int = 100,
    max_pages: Optional[int] = None,
    max_candidates: Optional[int] = None,
    delay: float = 0.0,
    timeout: float = 15.0,
    fetcher: Optional[Fetcher] = None,
    metrics: Optional[Counter] = None,
) -> List[Dict[str, Any]]:
    """Enumerates every public post in [start, end] through WP REST pagination."""
    domain = domain.strip().lower().removeprefix("www.")
    metrics = metrics if metrics is not None else Counter()
    fetch = fetcher or _default_fetcher(timeout)
    base = (wp_api_base or f"https://{domain}/wp-json/").rstrip("/") + "/"
    res = _fetch(fetch, base, metrics)
    if res is None or res[0] != 200:
        return []
    try:
        routes = json.loads(res[1].decode("utf-8", "replace")).get("routes", {})
    except (ValueError, AttributeError):
        metrics["invalid_responses"] += 1
        return []
    if not isinstance(routes, dict) or "/wp/v2/posts" not in routes:
        metrics["posts_route_missing"] += 1
        return []
    items: List[Dict[str, Any]] = []
    seen = set()
    requests = 0
    for win_start, win_end in month_windows(start, end):
        page = 1
        seen_pages = set()
        while max_pages is None or page <= max_pages:
            params = {
                "after": f"{win_start.isoformat()}T00:00:00",
                "before": f"{win_end.isoformat()}T23:59:59",
                "orderby": "date",
                "order": "asc",
                "per_page": str(per_page),
                "page": str(page),
                "_fields": "link,date",
            }
            url = base + "wp/v2/posts?" + urlencode(params)
            if requests and delay > 0:
                time.sleep(delay)
            requests += 1
            res = _fetch(fetch, url, metrics)
            if res is None or res[0] != 200:
                break
            try:
                posts = json.loads(res[1].decode("utf-8", "replace"))
            except ValueError:
                metrics["invalid_responses"] += 1
                break
            if not isinstance(posts, list):
                metrics["invalid_responses"] += 1
                break
            metrics["valid_pages"] += 1
            if not posts:
                break
            page_links = frozenset(str(post.get("link") or "") for post in posts if isinstance(post, dict))
            if page_links in seen_pages:
                break
            seen_pages.add(page_links)
            for post in posts:
                if not isinstance(post, dict):
                    continue
                link = str(post.get("link") or "").strip()
                if not link or not _allowed(link, domain) or is_listing_url(link):
                    continue
                if not _regex_ok(article_regex, urlsplit(link).path):
                    continue
                key = url_key(link)
                if key in seen:
                    continue
                seen.add(key)
                row: Dict[str, Any] = {"url": link, "queries": [f"wordpress:{base}"]}
                stamp = parse_published_date(post.get("date"))
                if stamp is not None:
                    row["date_hint"] = stamp.date().isoformat()
                items.append(row)
                if max_candidates is not None and len(items) >= max_candidates:
                    return items
            if len(posts) < per_page:
                break
            page += 1
    return items


def _parse_sitemap(body: bytes) -> Optional[ET.Element]:
    if body.startswith(b"\x1f\x8b"):
        try:
            with GzipFile(fileobj=BytesIO(body)) as compressed:
                body = compressed.read(MAX_BODY + 1)
        except (OSError, EOFError, ZlibError):
            return None
    if len(body) > MAX_BODY:
        return None
    try:
        return ET.fromstring(body)
    except ET.ParseError:
        return None


def discover_sitemap(
    domain: str,
    start: date,
    end: date,
    *,
    sitemap_url: str = "",
    article_regex: Optional[re.Pattern] = None,
    max_sitemaps: int = 200,
    max_depth: int = 2,
    max_candidates: Optional[int] = None,
    delay: float = 0.0,
    timeout: float = 15.0,
    fetcher: Optional[Fetcher] = None,
    metrics: Optional[Counter] = None,
) -> List[Dict[str, Any]]:
    """Crawls a portal's sitemap index and returns article candidates in range."""
    domain = domain.strip().lower().removeprefix("www.")
    metrics = metrics if metrics is not None else Counter()
    fetch = fetcher or _default_fetcher(timeout)
    seeds: List[str] = []
    if sitemap_url:
        seeds.append(sitemap_url)
    res = _fetch(fetch, f"https://{domain}/robots.txt", metrics)
    if res is not None and res[0] == 200:
        for match in re.finditer(r"(?im)^\s*sitemap:\s*(\S+)", res[1].decode("utf-8", "replace")):
            seeds.append(match.group(1).strip())
    seeds.extend(f"https://{domain}{path}" for path in SITEMAP_PATHS)
    queue = deque((url, 0) for url in dict.fromkeys(seeds) if _allowed(url, domain))
    seen_sitemaps = set()
    seen_urls = set()
    items: List[Dict[str, Any]] = []
    years = {str(year) for year in range(start.year, end.year + 1)}
    requested = 0
    while queue and requested < max_sitemaps:
        url, depth = queue.popleft()
        if url in seen_sitemaps:
            continue
        seen_sitemaps.add(url)
        if requested and delay > 0:
            time.sleep(delay)
        requested += 1
        res = _fetch(fetch, url, metrics)
        if res is None or res[0] != 200 or not res[1]:
            continue
        root = _parse_sitemap(res[1])
        if root is None:
            metrics["invalid_responses"] += 1
            continue
        kind = root.tag.rsplit("}", 1)[-1].lower()
        if kind in {"sitemapindex", "urlset"}:
            metrics["valid_pages"] += 1
        if kind == "sitemapindex":
            if depth >= max_depth:
                continue
            children: List[Tuple[int, str]] = []
            for node in root:
                loc = (node.findtext("{*}loc") or "").strip()
                if not loc or not _allowed(loc, domain) or loc in seen_sitemaps:
                    continue
                score = 0
                if any(year in loc for year in years):
                    score += 2
                stamp = parse_published_date(node.findtext("{*}lastmod"))
                if stamp is not None and start <= stamp.date() <= end:
                    score += 1
                children.append((score, loc))
            children.sort(key=lambda pair: -pair[0])
            for _score, loc in children:
                queue.append((loc, depth + 1))
            continue
        if kind != "urlset":
            continue
        for node in root:
            loc = (node.findtext("{*}loc") or "").strip()
            if not loc or not _allowed(loc, domain) or is_listing_url(loc):
                continue
            path = urlsplit(loc).path
            if NON_ARTICLE.search(path) or not _regex_ok(article_regex, path):
                continue
            pub = parse_published_date(node.findtext(".//{*}publication_date"))
            hint = pub.date() if pub is not None else _url_date(loc)
            if hint is not None and not (start <= hint <= end):
                continue
            key = url_key(loc)
            if key in seen_urls:
                continue
            seen_urls.add(key)
            row: Dict[str, Any] = {"url": loc, "queries": [f"sitemap:{url}"]}
            if hint is not None:
                row["date_hint"] = hint.isoformat()
            items.append(row)
            if max_candidates is not None and len(items) >= max_candidates:
                return items
    return items


def discover_for_spec(
    spec: ArchiveSpec,
    start: date,
    end: date,
    *,
    fetcher: Optional[Fetcher] = None,
    delay: Optional[float] = None,
    timeout: float = 15.0,
    max_candidates: Optional[int] = None,
    max_sitemaps: Optional[int] = None,
    metrics: Optional[Counter] = None,
) -> List[Dict[str, Any]]:
    """Dispatches a registry entry to its configured non-index discovery source."""
    if not spec.allows_discovery:
        return []
    pace = delay if delay is not None else (1.0 / spec.rate_limit_rps if spec.rate_limit_rps > 0 else 0.0)
    if spec.discovery_mode == "wordpress":
        return discover_wordpress(
            spec.domain, start, end,
            wp_api_base=spec.wp_api_base,
            article_regex=spec.article_regex,
            max_pages=spec.max_pages, max_candidates=max_candidates,
            delay=pace, timeout=timeout, fetcher=fetcher, metrics=metrics,
        )
    if spec.discovery_mode == "sitemap":
        return discover_sitemap(
            spec.domain, start, end,
            sitemap_url=spec.sitemap_url,
            article_regex=spec.article_regex,
            max_sitemaps=min(spec.max_pages, max_sitemaps) if max_sitemaps is not None else spec.max_pages,
            max_candidates=max_candidates,
            delay=pace, timeout=timeout, fetcher=fetcher, metrics=metrics,
        )
    return []
