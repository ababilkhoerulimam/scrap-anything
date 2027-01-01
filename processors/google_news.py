"""Google News RSS search: free, key-less query source for dated backfills.

Each RSS query returns up to 100 items whose links point at news.google.com
redirect pages. The publisher URL is resolved through Google's batchexecute
endpoint: fetch the redirect page for its signature and timestamp, then POST
the article id back. Resolution failures skip the item instead of aborting.
"""

from __future__ import annotations

from calendar import monthrange
import hashlib
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Dict, List, Optional, Sequence
from urllib.parse import quote, urlsplit
import xml.etree.ElementTree as ET

from processors.cleaner import normalize_timestamp
from processors.http_client import default_http_client
from processors.url_filters import is_listing_url

logger = logging.getLogger("google_news")

RSS_SEARCH_URL = "https://news.google.com/rss/search"
BATCHEXECUTE_URL = "https://news.google.com/_/DotsSplashUi/data/batchexecute"
_SIG_RE = re.compile(r'data-n-a-sg="([^"]+)"')
_TS_RE = re.compile(r'data-n-a-ts="([^"]+)"')


def build_rss_query(term: str, domain: str, start_date: str, end_date: str) -> str:
    """Google News query string; before: is exclusive so the end date gets +1 day."""
    end_plus = (date.fromisoformat(end_date[:10]) + timedelta(days=1)).isoformat()
    parts = [f"site:{domain}"] if domain else []
    parts.append(str(term).strip())
    parts.append(f"after:{start_date[:10]}")
    parts.append(f"before:{end_plus}")
    return " ".join(part for part in parts if part)


def _add_months(day: date, months: int) -> date:
    year = day.year + (day.month - 1 + months) // 12
    month = (day.month - 1 + months) % 12 + 1
    return date(year, month, min(day.day, monthrange(year, month)[1]))


def search_windows(start_date, end_date, period: str = "quarter"):
    """Yields inclusive (start, end) ISO date windows; Google News caps ~100 hits/query."""
    start = date.fromisoformat(str(start_date)[:10])
    end = date.fromisoformat(str(end_date)[:10])
    step = {"month": 1, "quarter": 3, "year": 12}.get((period or "all").lower())
    if not step:
        yield start.isoformat(), end.isoformat()
        return
    cur = start
    while cur <= end:
        nxt = _add_months(cur, step)
        yield cur.isoformat(), min(end, nxt - timedelta(days=1)).isoformat()
        cur = nxt


def rss_url(query: str) -> str:
    return f"{RSS_SEARCH_URL}?q={quote(query)}&hl=id&gl=ID&ceid=ID:id"


def parse_rss(body: bytes) -> List[Dict[str, str]]:
    """Extracts {title, link, source_url, published_date} from a Google News feed."""
    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        return []
    items: List[Dict[str, str]] = []
    for item in root.iter("item"):
        link = (item.findtext("link") or "").strip()
        if not link:
            continue
        title = (item.findtext("title") or "").strip()
        source = item.find("source")
        source_name = (source.text or "").strip() if source is not None else ""
        source_url = (source.get("url") or "").strip() if source is not None else ""
        if source_name and title.endswith(f" - {source_name}"):
            title = title[: -(len(source_name) + 3)].strip()
        published = ""
        raw_pub = (item.findtext("pubDate") or "").strip()
        if raw_pub:
            try:
                published = normalize_timestamp(parsedate_to_datetime(raw_pub).isoformat())
            except (TypeError, ValueError):
                published = ""
        items.append({
            "title": title,
            "link": link,
            "source_url": source_url,
            "published_date": published,
        })
    return items


def _extract_resolved_url(text: str) -> Optional[str]:
    stripped = text.strip()
    if stripped.startswith(")]}'"):
        stripped = stripped[4:].lstrip()
    try:
        payload = json.loads(stripped)
    except ValueError:
        return None
    stack = [payload]
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            if len(node) >= 2 and node[0] == "garturlres" and isinstance(node[1], str):
                return node[1]
            stack.extend(node)
        elif isinstance(node, str) and node.startswith("["):
            try:
                stack.append(json.loads(node))
            except ValueError:
                continue
    return None


def resolve_link(link: str, timeout: float = 12.0) -> Optional[str]:
    """Turns a news.google.com/rss/articles link into the publisher article URL."""
    if "/articles/" not in link:
        return None
    try:
        status, body, _ = default_http_client.fetch(link, timeout=timeout, use_jitter=False)
    except Exception as exc:
        logger.debug("google news article fetch failed: %s", exc)
        return None
    if status != 200 or not body:
        return None
    page = body.decode("utf-8", "replace")
    sig = _SIG_RE.search(page)
    ts = _TS_RE.search(page)
    if not sig or not ts:
        return None
    article_id = link.split("/articles/", 1)[1].split("?", 1)[0]
    request = [
        "garturlreq",
        [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None, None, None, 0, 1],
         "X", "X", 1, [1, 1, 1], 1, 1, None, 0, 0, None, 0],
        article_id,
        ts.group(1),
        sig.group(1),
    ]
    payload = "f.req=" + quote(json.dumps([[["Fbv4je", json.dumps(request)]]]))
    try:
        status, body, _ = default_http_client.fetch(
            BATCHEXECUTE_URL,
            data=payload.encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
            timeout=timeout,
            use_jitter=False,
        )
    except Exception as exc:
        logger.debug("google news resolve failed: %s", exc)
        return None
    if status != 200 or not body:
        return None
    return _extract_resolved_url(body.decode("utf-8", "replace"))


def _host_allowed(url: str, domains: Sequence[str]) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return bool(host) and any(host == dom or host.endswith("." + dom) for dom in domains)


def _read_cached_rss(cache_dir: Optional[Path], url: str) -> Optional[bytes]:
    if cache_dir is None:
        return None
    path = Path(cache_dir) / (hashlib.sha256(url.encode()).hexdigest() + ".xml")
    try:
        return path.read_bytes() if path.exists() else None
    except OSError:
        return None


def _write_cached_rss(cache_dir: Optional[Path], url: str, body: bytes) -> None:
    if cache_dir is None or not body:
        return
    path = Path(cache_dir) / (hashlib.sha256(url.encode()).hexdigest() + ".xml")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    except OSError as exc:
        logger.debug("google news cache write failed url=%s: %s", url, exc)


def search_google_news(
    domains: Sequence[str],
    queries: Sequence[str],
    start_date: str,
    end_date: str,
    max_results_per_query: int = 100,
    timeout: float = 12.0,
    resolve_workers: int = 6,
    cache_dir: Optional[Path] = None,
) -> List[Dict[str, str]]:
    """Searches Google News RSS per domain and term, returning resolved candidates."""
    allowed = tuple(d.lower().strip().removeprefix("www.") for d in domains if d and d.strip())
    if not allowed:
        return []
    pending: List[Dict[str, str]] = []
    seen_links = set()
    for domain in allowed:
        for term in queries:
            cleaned = str(term).strip()
            if not cleaned:
                continue
            query = build_rss_query(cleaned, domain, start_date, end_date)
            url = rss_url(query)
            body = _read_cached_rss(cache_dir, url)
            status = 200 if body else None
            if not body:
                try:
                    status, body, _ = default_http_client.fetch(url, timeout=timeout, use_jitter=False)
                except Exception as exc:
                    logger.debug("google news rss failed query=%s: %s", query, exc)
                    continue
                if status == 200 and body:
                    _write_cached_rss(cache_dir, url, body)
            if status != 200 or not body:
                continue
            for item in parse_rss(body)[:max_results_per_query]:
                link = item["link"]
                if link in seen_links:
                    continue
                if item["source_url"] and not _host_allowed(item["source_url"], allowed):
                    continue
                seen_links.add(link)
                item["provenance"] = query
                pending.append(item)
    if not pending:
        return []
    with ThreadPoolExecutor(max_workers=max(1, resolve_workers)) as pool:
        resolved = list(pool.map(lambda item: resolve_link(item["link"], timeout=timeout), pending))
    results: List[Dict[str, str]] = []
    for item, url in zip(pending, resolved):
        if not url or is_listing_url(url) or not _host_allowed(url, allowed):
            continue
        results.append({
            "url": url,
            "title": item["title"],
            "published_date": item["published_date"],
            "provenance": item["provenance"],
        })
    return results
