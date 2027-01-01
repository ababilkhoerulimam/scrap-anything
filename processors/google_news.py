"""Google News RSS search: free, key-less query source for dated backfills.

Each RSS query returns up to 100 items whose links point at news.google.com
redirect pages. The publisher URL is resolved through Google's batchexecute
endpoint: fetch the redirect page for its signature and timestamp, then POST
the article id back. Resolution failures skip the item instead of aborting.
"""

from __future__ import annotations

from calendar import monthrange
from collections import Counter, defaultdict
from contextlib import closing
import hashlib
import json
import logging
from math import ceil
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from time import time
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
DEFAULT_RSS_CACHE = Path("data/state/google_news")
DEFAULT_RETRY_DELAY = 60
RECENT_FEED_MAX_AGE = 15 * 60


def _retry_deadline(headers, now):
    raw = next((str(value).strip() for key, value in headers.items() if key.lower() == "retry-after"), "")
    if raw.isascii() and raw.isdigit() and len(raw) <= 10:
        return now + max(1, int(raw))
    if raw:
        try:
            stamp = parsedate_to_datetime(raw)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            return max(now + 1, stamp.timestamp())
        except (TypeError, ValueError, OverflowError, OSError):
            pass
    return now + DEFAULT_RETRY_DELAY


class NewsSearchState:
    """Shares per-run counts and persists successful resolutions and Google cooldowns."""

    def __init__(self, cache_dir=None):
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.database = self.cache_dir / "resolutions.sqlite3" if self.cache_dir is not None else None
        self._lock = Lock()
        self._stats = defaultdict(Counter)
        self._resolved = {}
        self._deferred = {}
        self._retry_at = 0.0
        if self.database is not None:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.database)) as db, db:
                db.execute("CREATE TABLE IF NOT EXISTS links (source TEXT PRIMARY KEY, publisher TEXT NOT NULL)")
                db.execute("CREATE TABLE IF NOT EXISTS rate_limit (id INTEGER PRIMARY KEY, retry_at REAL NOT NULL)")
                db.execute("CREATE TABLE IF NOT EXISTS deferred (source TEXT PRIMARY KEY, domain TEXT NOT NULL, payload TEXT NOT NULL)")

    def count(self, domain, metric, amount=1):
        with self._lock:
            self._stats[domain][metric] += amount

    def retry_after(self):
        with self._lock:
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db:
                    row = db.execute("SELECT retry_at FROM rate_limit WHERE id = 1").fetchone()
                if row:
                    self._retry_at = max(self._retry_at, row[0])
            return max(0, ceil(self._retry_at - time()))

    def defer(self, headers):
        with self._lock:
            self._retry_at = max(self._retry_at, _retry_deadline(headers, time()))
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db, db:
                    db.execute("INSERT INTO rate_limit VALUES (1, ?) ON CONFLICT(id) "
                               "DO UPDATE SET retry_at = max(rate_limit.retry_at, excluded.retry_at)",
                               (self._retry_at,))

    def cached_url(self, link):
        with self._lock:
            if link in self._resolved:
                return self._resolved[link]
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db:
                    row = db.execute("SELECT publisher FROM links WHERE source = ?", (link,)).fetchone()
                if row:
                    self._resolved[link] = row[0]
                    return row[0]
        return None

    def save_url(self, link, url):
        with self._lock:
            self._resolved[link] = url
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db, db:
                    db.execute("INSERT OR REPLACE INTO links VALUES (?, ?)", (link, url))

    def defer_links(self, items):
        with self._lock:
            for item in items:
                self._deferred[item["link"]] = item
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db, db:
                    db.executemany(
                        "INSERT OR REPLACE INTO deferred VALUES (?, ?, ?)",
                        [(item["link"], item["query_domain"], json.dumps(item, ensure_ascii=False)) for item in items],
                    )

    def deferred_links(self):
        with self._lock:
            items = dict(self._deferred)
            if self.database is not None:
                with closing(sqlite3.connect(self.database)) as db:
                    for source, payload in db.execute("SELECT source, payload FROM deferred ORDER BY rowid"):
                        items.setdefault(source, json.loads(payload))
            return list(items.values())

    def clear_deferred(self, links):
        with self._lock:
            for link in links:
                self._deferred.pop(link, None)
            if self.database is not None and links:
                with closing(sqlite3.connect(self.database)) as db, db:
                    db.executemany("DELETE FROM deferred WHERE source = ?", [(link,) for link in links])

    def report(self):
        retry_after = self.retry_after()
        with self._lock:
            domains = {domain: dict(stats) for domain, stats in sorted(self._stats.items())}
        for stats in domains.values():
            for key in ("feeds_requested", "rss_items", "unique_links", "resolve_attempted", "resolved_urls",
                        "resolution_cache_hits", "resolve_rate_limited", "resolve_deferred", "candidates",
                        "items_filtered", "deferred_retried", "deferred_pending"):
                stats.setdefault(key, 0)
            if any(stats.get(key) for key in ("feed_rate_limited", "feeds_deferred", "resolve_rate_limited", "resolve_deferred")):
                stats.update(status="rate_limited", retry_after_seconds=retry_after)
            elif stats.get("feed_failed") or stats.get("resolve_failed"):
                stats["status"] = "partial" if stats.get("candidates") else "failed"
            else:
                stats["status"] = "complete" if stats.get("candidates") else "no_results"
        return domains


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
    return _parse_feed(body) or []


def _parse_feed(body: bytes) -> Optional[List[Dict[str, str]]]:
    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        return None
    channel = root.find("channel") if root.tag == "rss" else None
    if channel is None:
        return None
    items: List[Dict[str, str]] = []
    for item in channel.findall("item"):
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


_WORD_RE = re.compile(r"[a-z0-9]+")


def _title_relevant(title: str, queries: Sequence[str]) -> bool:
    """True when the RSS title shares a query term or at least two words of a multi-word term."""
    text = (title or "").lower()
    if not text:
        return False
    for query in queries:
        term = str(query).strip().lower()
        if not term:
            continue
        if re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", text):
            return True
        tokens = [token for token in _WORD_RE.findall(term) if len(token) >= 4]
        if len(tokens) >= 2 and sum(1 for token in tokens if token in text) >= 2:
            return True
    return False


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


def resolve_link(link: str, timeout: float = 12.0, *, on_rate_limit=None, can_request=None) -> Optional[str]:
    """Turns a news.google.com/rss/articles link into the publisher article URL."""
    try:
        parts = urlsplit(link)
    except ValueError:
        return None
    if parts.scheme != "https" or parts.netloc.lower() != "news.google.com" or "/articles/" not in parts.path:
        return None
    retry_options = {"max_retries": 0} if on_rate_limit else {}
    try:
        status, body, headers = default_http_client.fetch(link, timeout=timeout, use_jitter=False, **retry_options)
    except Exception as exc:
        logger.debug("google news article fetch failed: %s", exc)
        return None
    if status == 429 and on_rate_limit:
        on_rate_limit(headers)
    if status != 200 or not body:
        return None
    page = body.decode("utf-8", "replace")
    sig = _SIG_RE.search(page)
    ts = _TS_RE.search(page)
    if not sig or not ts:
        return None
    article_id = parts.path.split("/articles/", 1)[1]
    request = [
        "garturlreq",
        [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None, None, None, 0, 1],
         "X", "X", 1, [1, 1, 1], 1, 1, None, 0, 0, None, 0],
        article_id,
        ts.group(1),
        sig.group(1),
    ]
    payload = "f.req=" + quote(json.dumps([[["Fbv4je", json.dumps(request)]]]))
    if can_request and not can_request():
        return None
    try:
        status, body, headers = default_http_client.fetch(
            BATCHEXECUTE_URL,
            data=payload.encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
            timeout=timeout,
            use_jitter=False,
            **retry_options,
        )
    except Exception as exc:
        logger.debug("google news resolve failed: %s", exc)
        return None
    if status == 429 and on_rate_limit:
        on_rate_limit(headers)
    if status != 200 or not body:
        return None
    return _extract_resolved_url(body.decode("utf-8", "replace"))


def _host_allowed(url: str, domains: Sequence[str]) -> bool:
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    host = parts.hostname or ""
    return parts.scheme in {"http", "https"} and bool(host) and any(
        host == dom or host.endswith("." + dom) for dom in domains
    )


def _read_cached_rss(cache_dir: Optional[Path], url: str, max_age=None) -> Optional[bytes]:
    if cache_dir is None:
        return None
    path = Path(cache_dir) / (hashlib.sha256(url.encode()).hexdigest() + ".xml")
    try:
        if max_age is not None and time() - path.stat().st_mtime >= max_age:
            return None
        return path.read_bytes()
    except OSError:
        return None


def _write_cached_rss(cache_dir: Optional[Path], url: str, body: bytes) -> None:
    if cache_dir is None or not body:
        return
    path = Path(cache_dir) / (hashlib.sha256(url.encode()).hexdigest() + ".xml")
    temporary = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(body)
        temporary.replace(path)
    except OSError as exc:
        logger.debug("google news cache write failed url=%s: %s", url, exc)
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError as exc:
                logger.debug("google news cache cleanup failed path=%s: %s", temporary, exc)


def search_google_news(
    domains: Sequence[str],
    queries: Sequence[str],
    start_date: str,
    end_date: str,
    max_results_per_query: int = 100,
    timeout: float = 12.0,
    resolve_workers: int = 6,
    cache_dir: Optional[Path] = None,
    state: Optional[NewsSearchState] = None,
) -> List[Dict[str, str]]:
    """Searches Google News RSS per domain and term, returning resolved candidates."""
    allowed = tuple(d.lower().strip().removeprefix("www.") for d in domains if d and d.strip())
    if not allowed:
        return []
    state = state if state is not None else NewsSearchState(cache_dir)
    cache_dir = state.cache_dir
    recent = date.fromisoformat(end_date[:10]) >= date.today() - timedelta(days=2)
    pending: List[Dict[str, str]] = []
    seen_links = set()
    for domain in allowed:
        for term in queries:
            cleaned = str(term).strip()
            if not cleaned:
                continue
            query = build_rss_query(cleaned, domain, start_date, end_date)
            state.count(domain, "feeds_planned")
            url = rss_url(query)
            body = _read_cached_rss(cache_dir, url, RECENT_FEED_MAX_AGE if recent else None)
            items = _parse_feed(body) if body else None
            if items is not None:
                state.count(domain, "feed_cache_hits")
            else:
                if state.retry_after():
                    state.count(domain, "feeds_deferred")
                    continue
                state.count(domain, "feeds_requested")
                try:
                    status, body, headers = default_http_client.fetch(
                        url, timeout=timeout, use_jitter=False, max_retries=0,
                    )
                except Exception as exc:
                    logger.debug("google news rss failed query=%s: %s", query, exc)
                    state.count(domain, "feed_failed")
                    continue
                if status == 429:
                    state.count(domain, "feed_rate_limited")
                    state.defer(headers or {})
                    continue
                if status == 200 and body:
                    items = _parse_feed(body)
                    if items is not None:
                        _write_cached_rss(cache_dir, url, body)
                if items is None:
                    state.count(domain, "feed_failed")
                    continue
            state.count(domain, "feeds_valid")
            state.count(domain, "rss_items", len(items))
            for item in items[:max_results_per_query]:
                link = item["link"]
                if not _title_relevant(item["title"], queries):
                    state.count(domain, "items_filtered")
                    continue
                if link in seen_links:
                    continue
                if item["source_url"] and not _host_allowed(item["source_url"], allowed):
                    continue
                seen_links.add(link)
                item["provenance"] = query
                item["query_domain"] = domain
                pending.append(item)
                state.count(domain, "unique_links")
    for item in state.deferred_links():
        if item.get("query_domain") not in allowed or item["link"] in seen_links:
            continue
        seen_links.add(item["link"])
        pending.append(item)
        state.count(item["query_domain"], "deferred_retried")
    if not pending:
        return []
    def resolve(item):
        link, domain = item["link"], item["query_domain"]
        url = state.cached_url(link)
        if url:
            state.count(domain, "resolution_cache_hits")
            return url, False
        if state.retry_after():
            state.count(domain, "resolve_deferred")
            return None, True
        state.count(domain, "resolve_attempted")
        deferred = False

        def pause(headers):
            nonlocal deferred
            deferred = True
            state.count(domain, "resolve_rate_limited")
            state.defer(headers or {})

        def can_request():
            nonlocal deferred
            if state.retry_after():
                deferred = True
                state.count(domain, "resolve_deferred")
                return False
            return True

        url = resolve_link(link, timeout=timeout, on_rate_limit=pause, can_request=can_request)
        if url:
            state.count(domain, "resolved_urls")
            if _host_allowed(url, allowed) and not is_listing_url(url):
                state.save_url(link, url)
            return url, False
        if deferred:
            return None, True
        state.count(domain, "resolve_failed")
        return None, False

    with ThreadPoolExecutor(max_workers=max(1, resolve_workers)) as pool:
        resolved = list(pool.map(resolve, pending))
    results: List[Dict[str, str]] = []
    still_deferred: List[Dict[str, str]] = []
    settled_links: List[str] = []
    for item, (url, was_deferred) in zip(pending, resolved):
        if not url:
            if was_deferred:
                still_deferred.append(item)
            else:
                settled_links.append(item["link"])
            continue
        domain = item["query_domain"]
        if not _host_allowed(url, allowed) or is_listing_url(url):
            state.count(domain, "resolved_url_rejected")
            settled_links.append(item["link"])
            continue
        state.count(domain, "candidates")
        settled_links.append(item["link"])
        results.append({
            "url": url,
            "title": item["title"],
            "published_date": item["published_date"],
            "provenance": item["provenance"],
        })
    if settled_links:
        state.clear_deferred(settled_links)
    if still_deferred:
        state.defer_links(still_deferred)
        for item in still_deferred:
            state.count(item["query_domain"], "deferred_pending")
    return results
