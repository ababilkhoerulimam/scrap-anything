"""Wayback Machine CDX discovery for portals whose native index stops early.

Queries the CDX API for archived HTML URLs under a portal domain inside the
date range, keeps only URLs matching the portal's article_regex, and writes
candidate JSONL that ``topic backfill --search-results`` accepts. One request
per portal; callers space portals with ``delay`` seconds.
"""

from __future__ import annotations

from collections import Counter
import json
import logging
import re
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlencode, urlsplit, urlunsplit

from processors.archive_registry import load_archive_registry
from processors.dedup import url_key
from processors.http_client import default_http_client

logger = logging.getLogger("wayback")

CDX_ENDPOINT = "https://web.archive.org/cdx/search/cdx"
REPLAY_HOST = "web.archive.org"
DEFAULT_DELAY = 1.0


def parse_capture_timestamp(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{14}", value):
        return None
    try:
        return datetime.strptime(value, "%Y%m%d%H%M%S")
    except ValueError:
        return None


def replay_url(url, timestamp):
    return f"https://{REPLAY_HOST}/web/{timestamp}id_/{url}"


def replay_capture(url):
    """Return the original URL and timestamp encoded in a replay URL."""
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc != REPLAY_HOST:
        return None
    match = re.fullmatch(r"/web/([0-9]{14})(?:id_)?/(https?://.+)", parts.path)
    if not match or parse_capture_timestamp(match[1]) is None:
        return None
    original = match[2] + (f"?{parts.query}" if parts.query else "")
    return original, match[1]


def _yyyymmdd(value) -> str:
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    return str(value).replace("-", "")[:8]


def cdx_url(domain: str, start_date, end_date, limit: int, *, match_type: str = "domain") -> str:
    return _cdx_query_url(domain, start_date, end_date, limit, match_params=(("matchType", match_type),))


def cdx_url_exact(url: str, start_date, end_date, limit: int) -> str:
    """Exact-URL CDX query; cheaper than wildcard and survives CDX slowdowns."""
    return _cdx_query_url(url, start_date, end_date, limit)


def _cdx_query_url(url, start_date, end_date, limit, *, match_params=()):
    params = [
        ("url", url),
        *match_params,
        ("from", _yyyymmdd(start_date)),
        ("to", _yyyymmdd(end_date)),
        ("output", "json"),
        ("filter", "statuscode:200"),
        ("filter", "mimetype:text/html"),
    ]
    if match_params:
        params.append(("collapse", "urlkey"))
    params.extend((("limit", str(limit)), ("fl", "timestamp,original")))
    return f"{CDX_ENDPOINT}?{urlencode(params)}"


def parse_cdx(body: bytes) -> List[Dict[str, str]]:
    """Parses CDX JSON rows, skipping the optional header and short rows."""
    try:
        rows = json.loads(body.decode("utf-8", "replace"))
    except ValueError:
        return []
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, str]] = []
    for row in rows:
        if not isinstance(row, list) or len(row) < 2:
            continue
        timestamp, original = str(row[0]), str(row[1])
        if parse_capture_timestamp(timestamp) is None or not original:
            continue
        out.append({"timestamp": timestamp, "original": original})
    return out


def _host_allowed(url: str, domain: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return host == domain or host.endswith("." + domain)


def discover_wayback(
    domains: Sequence[str],
    start_date,
    end_date,
    patterns: Dict[str, re.Pattern],
    limit: int = 2000,
    delay: float = DEFAULT_DELAY,
    timeout: float = 30.0,
    fetcher: Optional[Callable[[str], Tuple[int, bytes, Any]]] = None,
) -> Tuple[List[Dict[str, Any]], Counter]:
    """Returns (candidate rows, per-portal counts) from Wayback CDX results."""
    fetch = fetcher or (lambda url: default_http_client.fetch(url, timeout=timeout, use_jitter=False))
    items: List[Dict[str, Any]] = []
    seen = set()
    by_portal: Counter = Counter()
    for index, domain in enumerate(domains):
        pattern = patterns.get(domain)
        if pattern is None:
            raise ValueError(
                f"No article regex for {domain}; add it to config/portal_archives.json or pass --regex"
            )
        if index and delay > 0:
            time.sleep(delay)
        try:
            status, body, _ = fetch(cdx_url(domain, start_date, end_date, limit))
        except Exception as exc:
            logger.warning("cdx fetch failed domain=%s err=%s", domain, exc)
            continue
        if status != 200 or not body:
            logger.warning("cdx rejected domain=%s status=%s", domain, status)
            continue
        for row in parse_cdx(body):
            url = urlunsplit(urlsplit(row["original"])._replace(fragment=""))
            if not _host_allowed(url, domain) or not pattern.search(urlsplit(url).path):
                continue
            key = url_key(url)
            if key in seen:
                continue
            seen.add(key)
            timestamp = row["timestamp"]
            items.append({"url": url, "queries": [f"wayback:{timestamp[:8]}"],
                          "wayback_timestamp": timestamp})
            by_portal[domain] += 1
    return items, by_portal


def discover_wayback_exact(
    urls: Sequence[str],
    start_date,
    end_date,
    limit: int = 10,
    delay: float = DEFAULT_DELAY,
    timeout: float = 30.0,
    fetcher: Optional[Callable[[str], Tuple[int, bytes, Any]]] = None,
) -> Tuple[List[Dict[str, Any]], int]:
    """Looks up captures per exact URL.

    Temporary fallback while wildcard CDX queries (matchType=domain/prefix) are
    timing out with 503: exact-URL queries stay cheap and return the earliest
    capture timestamp in the range. Returns (candidate rows, URLs with no capture).
    """
    fetch = fetcher or (lambda url: default_http_client.fetch(url, timeout=timeout, use_jitter=False))
    items: List[Dict[str, Any]] = []
    seen = set()
    misses = 0
    requests = 0
    for raw in urls:
        url = raw.strip()
        if not url or url.startswith("#"):
            continue
        key = url_key(url)
        if key in seen:
            continue
        seen.add(key)
        if requests and delay > 0:
            time.sleep(delay)
        requests += 1
        try:
            status, body, _ = fetch(cdx_url_exact(url, start_date, end_date, limit))
        except Exception as exc:
            logger.warning("cdx fetch failed url=%s err=%s", url, exc)
            continue
        if status != 200 or not body:
            logger.warning("cdx rejected url=%s status=%s", url, status)
            continue
        rows = parse_cdx(body)
        if not rows:
            misses += 1
            continue
        ts = min(row["timestamp"] for row in rows)
        items.append({"url": url, "queries": [f"wayback:{ts[:8]}"], "wayback_timestamp": ts})
    return items, misses


def write_candidates(path, items: Sequence[Dict[str, Any]]) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as handle:
        for item in items:
            handle.write(json.dumps(item, ensure_ascii=False) + "\n")
    return target


def run_wayback_discovery(args) -> Dict[str, Any]:
    start, end = args.start_date, args.end_date
    if start > end or args.limit < 1 or args.delay < 0:
        raise ValueError("Invalid date range, limit or delay")
    urls_file = getattr(args, "urls_file", None)
    if urls_file:
        lines = Path(urls_file).read_text(encoding="utf-8").splitlines()
        urls = [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]
        if not urls:
            raise ValueError("urls file is empty")
        items, misses = discover_wayback_exact(
            urls, start, end, limit=args.limit, delay=args.delay,
        )
        out = write_candidates(args.out, items)
        return {"out": str(out), "candidates": len(items), "mode": "exact", "misses": misses}
    if not getattr(args, "portal", None):
        raise ValueError("Provide --portal domains or --urls-file")
    domains = tuple(sorted({d.lower().strip().removeprefix("www.") for d in args.portal}))
    if not domains or any(not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", d) for d in domains):
        raise ValueError("Provide valid portal domains")
    registry = load_archive_registry()
    disabled = [domain for domain in domains if domain in registry and not registry[domain].allows_discovery]
    if disabled:
        raise ValueError(f"Portal discovery is disabled for {', '.join(disabled)}")
    if args.regex:
        pattern = re.compile(args.regex, re.I)
        patterns = {domain: pattern for domain in domains}
    else:
        patterns = {domain: registry[domain].article_regex for domain in domains
                    if domain in registry and registry[domain].article_regex.pattern}
        missing = [domain for domain in domains if domain not in patterns]
        if missing:
            raise ValueError(f"No article regex for {', '.join(missing)}; pass --regex or use --urls-file")
    items, by_portal = discover_wayback(
        domains, start, end, patterns, limit=args.limit, delay=args.delay,
    )
    out = write_candidates(args.out, items)
    return {"out": str(out), "candidates": len(items), "by_portal": dict(by_portal), "mode": "domain"}
