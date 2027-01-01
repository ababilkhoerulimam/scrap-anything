"""Discover reusable historical news URLs and verify a sample of their dates."""

from calendar import monthrange
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from gzip import GzipFile
from hashlib import sha256
from io import BytesIO
from itertools import islice
import json
import logging
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic, sleep
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.robotparser import RobotFileParser
from xml.etree import ElementTree as ET

from bs4 import BeautifulSoup
import requests

from processors.archive_registry import load_archive_registry
from processors.date_meta import parse_published_date
from processors.dedup import url_key
from processors.discovery_sources import discover_for_spec, discover_wordpress
from processors.google_news import NewsSearchState, search_google_news
from processors.url_filters import is_listing_url
from processors.wayback import discover_wayback_exact, parse_capture_timestamp, replay_capture, replay_url
from scripts.topic_backfill import BROWSER_HEADERS, allowed_url, archive_links, extract_article

logger = logging.getLogger("historical_discovery")


CATALOG = Path(__file__).resolve().parent.parent / "config" / "portals_catalog.json"
CHECKPOINT_VERSION = 3
SITEMAP_PATHS = ("/sitemap.xml", "/sitemap_index.xml", "/wp-sitemap.xml", "/news-sitemap.xml")
MAX_BYTES = 8 * 1024 * 1024
ARTICLE_DATE = re.compile(r"/((?:19|20)\d{2})[/-](\d{2})[/-](\d{2})(?:/|$)")
LEGACY_KOMPAS = re.compile(r"^/kompas-cetak/(\d{2})(\d{2})/(\d{2})/[^/]+/[^/]+\.html?$", re.I)
NON_ARTICLE = re.compile(r"\.(?:pdf|xml|gz|jpg|jpeg|png|webp|mp[34]|zip)$", re.I)


class PublicPages:
    """Bounded requests to one publisher, checking rules at each redirect."""

    def __init__(self, domain, session):
        self.domain = domain
        self.session = session
        self.rules = {}
        self.last_request = {}
        self.failures = Counter()

    def robots(self, url):
        parts = urlsplit(url)
        base = f"{parts.scheme}://{parts.netloc}"
        if base not in self.rules:
            parser = RobotFileParser()
            parser.set_url(base + "/robots.txt")
            response = self.get(parser.url, check_robots=False)
            if response is None:
                parser.disallow_all = True
                parser.modified()
            elif response.status_code in (404, 410):
                parser.allow_all = True
                parser.modified()
            elif response.status_code == 200:
                parser.parse(response.text.splitlines())
            else:
                parser.disallow_all = True
                parser.modified()
            self.rules[base] = parser
        return base, self.rules[base]

    def get(self, url, data=None, *, check_robots=True, replay=False, count_http=True, stop_after_head=None):
        for _ in range(5):
            capture = replay_capture(url) if replay else None
            if (replay and not capture) or not allowed_url(capture[0] if capture else url, (self.domain,)):
                self.failures["outside_portal"] += 1
                return None
            base = urlsplit(url).netloc
            if check_robots and not replay:
                base, parser = self.robots(url)
                if not parser.can_fetch(BROWSER_HEADERS["User-Agent"], url):
                    self.failures["robots_unavailable_or_restricted"] += 1
                    return None
                delay = parser.crawl_delay(BROWSER_HEADERS["User-Agent"]) or 0.15
                sleep(max(0, self.last_request.get(base, 0) + delay - monotonic()))
            try:
                with self.session.request("POST" if data is not None else "GET", url, data=data,
                                          timeout=(3, 6), allow_redirects=False, stream=True) as response:
                    self.last_request[base] = monotonic()
                    if response.is_redirect:
                        url = urljoin(url, response.headers["Location"])
                        if response.status_code in (301, 302, 303):
                            data = None
                        continue
                    if response.status_code != 200:
                        if count_http:
                            self.failures[f"http_{response.status_code}"] += 1
                        return response
                    content = bytearray()
                    inspect_head = stop_after_head is not None
                    for chunk in response.iter_content(65536):
                        content.extend(chunk)
                        if inspect_head:
                            end = content.lower().find(b"</head>")
                            if end != -1:
                                inspect_head = False
                                if stop_after_head(bytes(content[:end + len(b"</head>")])):
                                    response.archive_head_only = True
                                    break
                            elif len(content) >= 192 * 1024:
                                inspect_head = False
                        if len(content) > MAX_BYTES:
                            self.failures["response_too_large"] += 1
                            return None
                    response._content = bytes(content)
                    return response
            except requests.RequestException as exc:
                self.failures[type(exc).__name__] += 1
                return None
        self.failures["redirect_limit"] += 1
        return None

    def index_page(self, url, _domains, data):
        response = self.get(url, data)
        if response is None or not response.ok:
            raise requests.HTTPError("Index page unavailable")
        return response

    def source_fetch(self, url):
        response = self.get(url)
        if response is None:
            return 0, b"", {}
        return response.status_code, response.content, response.headers


def date_hint(url, domain):
    """Date embedded in a URL, used for discovery and sampling only."""
    path = urlsplit(url).path
    match = ARTICLE_DATE.search(path)
    if match:
        parts = tuple(map(int, match.groups()))
    elif domain == "kompas.com" and (match := LEGACY_KOMPAS.fullmatch(path)):
        year, month, day = map(int, match.groups())
        parts = (1900 + year if year >= 90 else 2000 + year, month, day)
    else:
        return None
    try:
        return date(*parts)
    except ValueError:
        return None


def article_candidate(url, domain):
    return (allowed_url(url, (domain,)) and not is_listing_url(url)
            and not NON_ARTICLE.search(urlsplit(url).path))


def sitemap_root(body):
    try:
        if body.startswith(b"\x1f\x8b"):
            with GzipFile(fileobj=BytesIO(body)) as compressed:
                body = compressed.read(MAX_BYTES + 1)
        if len(body) <= MAX_BYTES:
            return ET.fromstring(body)
    except (ET.ParseError, OSError, EOFError):
        pass
    return None


def sitemap_candidates(client, args, counts):
    homepage = f"https://{client.domain}"
    _, robots = client.robots(homepage)
    queue = deque(dict.fromkeys([*(robots.site_maps() or []), *(homepage + path for path in SITEMAP_PATHS)]))
    seen = set()
    seen_articles = set()
    while queue and len(seen) < args.max_sitemaps:
        url = queue.popleft()
        if url in seen or not allowed_url(url, (client.domain,)):
            continue
        seen.add(url)
        counts["sitemaps_requested"] += 1
        response = client.get(url)
        root = sitemap_root(response.content) if response is not None and response.ok else None
        if root is None:
            continue
        kind = root.tag.rsplit("}", 1)[-1]
        if kind not in {"sitemapindex", "urlset"}:
            continue
        counts["sitemaps_parsed"] += 1
        children = []
        for node in root:
            loc = (node.findtext("{*}loc") or "").strip()
            if kind == "sitemapindex":
                if loc and loc not in seen and allowed_url(loc, (client.domain,)):
                    children.append(loc)
                continue
            if not loc or not article_candidate(loc, client.domain):
                continue
            stamp = parse_published_date(node.findtext(".//{*}publication_date"))
            hint = stamp.date() if stamp else date_hint(loc, client.domain)
            if hint is None or args.start_date <= hint <= args.end_date:
                key = url_key(loc)
                if key not in seen_articles:
                    seen_articles.add(key)
                    yield loc, f"sitemap:{response.url}", hint
        # Reserve remaining requests for children likely to cover the target years.
        children.sort(key=lambda child: not any(
            str(year) in urlsplit(child).path for year in range(args.start_date.year, args.end_date.year + 1)
        ))
        queue.extendleft(reversed(children))


def windows(start, end, period):
    while start <= end:
        if period == "year":
            last = date(start.year, 12, 31)
        elif period == "quarter":
            month = ((start.month - 1) // 3 + 1) * 3
            last = date(start.year, month, monthrange(start.year, month)[1])
        elif start.month == 12:
            last = date(start.year, 12, 31)
        else:
            last = date(start.year, start.month + 1, 1) - timedelta(days=1)
        yield start, min(end, last)
        if last >= end:
            break
        start = last + timedelta(days=1)


def wordpress_candidates(client, args, counts):
    base = f"https://{client.domain}/wp-json/"
    response = client.get(base, count_http=False)
    if response is None or not response.ok:
        return
    try:
        routes = response.json().get("routes", {})
    except (ValueError, AttributeError):
        return
    if "/wp/v2/posts" not in routes:
        return
    counts["wordpress_available"] += 1
    for start, end in windows(args.start_date, args.end_date, "year"):
        params = {"after": f"{start}T00:00:00", "before": f"{end}T23:59:59", "orderby": "date", "order": "asc",
                  "per_page": 30, "_fields": "link,date"}
        counts["wordpress_windows_requested"] += 1
        response = client.get(base + "wp/v2/posts?" + urlencode(params))
        if response is None or not response.ok:
            continue
        try:
            posts = response.json()
        except ValueError:
            continue
        if not isinstance(posts, list):
            continue
        for post in posts:
            if not isinstance(post, dict):
                continue
            link = post.get("link", "")
            stamp = parse_published_date(post.get("date"))
            if stamp and article_candidate(link, client.domain):
                yield link, f"wordpress:{response.url}", stamp.date()


def related_links(response, domain, spec):
    soup = BeautifulSoup(response.content, "html.parser")
    for anchor in soup.select("main a[href], article a[href], h2 a[href], h3 a[href]"):
        url = urljoin(response.url, anchor["href"])
        path = urlsplit(url).path
        if article_candidate(url, domain) and (date_hint(url, domain) or (spec and spec.article_regex.search(path))):
            yield url


def sample_candidates(candidates, limit):
    groups = {}
    for item in candidates:
        hint = item.get("date_hint", "")
        period = publication_period(int(hint[:4])) if hint else "unknown"
        groups.setdefault(period, deque()).append(item)
    while limit and any(groups.values()):
        for group in groups.values():
            if group and limit:
                yield group.popleft()
                limit -= 1


def publication_period(year):
    if year < 2000:
        return "before_2000"
    if year < 2010:
        return "2000_2009"
    if year < 2015:
        return "2010_2014"
    if year < 2020:
        return "2015_2019"
    return "2020_or_later"


def discover_portal(domain, spec, seeds, args, cdx_lock, news_state=None):
    candidates = {}
    editions = {}
    counts = Counter()
    statuses = Counter()
    verified = []

    def add(url, origins, hint=None, capture=None):
        if not article_candidate(url, domain):
            return
        row = candidates.setdefault(url_key(url), {"url": url, "queries": []})
        row["queries"] = sorted(set(row["queries"]).union(origins))
        if hint and "date_hint" not in row:
            row["date_hint"] = hint.isoformat()
        if parse_capture_timestamp(capture):
            row["wayback_timestamp"] = min(capture, row.get("wayback_timestamp", capture))

    for item in seeds:
        hint = parse_published_date(item.get("date_hint"))
        add(item["url"], item["queries"], hint.date() if hint else date_hint(item["url"], domain),
            capture=item.get("wayback_timestamp"))
    if spec and not spec.allows_discovery:
        return {"domain": domain, "candidates": list(candidates.values()), "requests": {},
                "fetch_failures": {}, "verification": {}, "verified": [], "editions": []}

    full = getattr(args, "full", False)
    limit = None if full else args.candidate_limit
    mode = spec.discovery_mode if spec else None
    with requests.Session() as session:
        session.headers.update(BROWSER_HEADERS)
        client = PublicPages(domain, session)

        def search_news():
            nonlocal news_state
            news_state = news_state if news_state is not None else NewsSearchState(getattr(args, "rss_cache_dir", None))
            for start, end in windows(args.start_date, args.end_date, args.search_period):
                counts["search_windows_requested"] += 1
                for item in search_google_news(
                    (domain,), args.query, str(start), str(end),
                    state=news_state,
                ):
                    add(item["url"], (item["provenance"],), date_hint(item["url"], domain))

        if mode in {"wordpress", "sitemap"}:
            discovered = discover_for_spec(spec, args.start_date, args.end_date, fetcher=client.source_fetch,
                                           max_candidates=limit, max_sitemaps=args.max_sitemaps)
            counts[f"{mode}_requested"] += 1
            counts[f"{mode}_candidates"] += len(discovered)
            for item in discovered:
                hint = parse_published_date(item.get("date_hint"))
                add(item["url"], tuple(item["queries"]), hint.date() if hint else None)
        if mode == "google_news" and args.query:
            search_news()
        elif mode == "google_news":
            logger.warning("discovery google_news_missing_query domain=%s", domain)
        # Registry-declared modes own their discovery; the generic sitemap walk is
        # only a fallback for index or unregistered portals.
        if mode not in {"sitemap", "google_news", "wayback"}:
            for url, origin, hint in islice(sitemap_candidates(client, args, counts), limit):
                add(url, (origin,), hint)
        if args.wordpress and mode != "wordpress":
            if full:
                items = discover_wordpress(domain, args.start_date, args.end_date, fetcher=client.source_fetch)
                counts["wordpress_requested"] += 1
                counts["wordpress_candidates"] += len(items)
                for item in items:
                    hint = parse_published_date(item.get("date_hint"))
                    add(item["url"], item["queries"], hint.date() if hint else None)
            else:
                for url, origin, hint in islice(wordpress_candidates(client, args, counts), limit):
                    add(url, (origin,), hint)
        if spec and spec.template_url and args.index_step:
            day = max(args.start_date, date(spec.earliest_year or args.start_date.year, 1, 1))
            while day <= args.end_date:
                links, pages = archive_links(
                    (domain, day, spec, min(args.index_pages, spec.max_pages)), None, fetcher=client.index_page,
                )
                counts["index_days_requested"] += 1
                counts["index_pages_fetched"] += pages
                for url, source in (links or {}).items():
                    add(url, (f"index:{source}",), day)
                if (args.end_date - day).days < args.index_step:
                    break
                day += timedelta(days=args.index_step)
        for url in args.edition_page:
            if not allowed_url(url, (domain,)):
                continue
            counts["edition_pages_requested"] += 1
            response = client.get(url)
            if response is None or not response.ok:
                continue
            soup = BeautifulSoup(response.content, "html.parser")
            for anchor in soup.select("a[href]"):
                link = urljoin(response.url, anchor["href"])
                if allowed_url(link, (domain,)) and urlsplit(link).path.lower().endswith(".pdf"):
                    editions.setdefault(url_key(link), {
                        "url": link, "title": anchor.get_text(" ", strip=True), "catalog_url": response.url,
                    })
        if args.query and mode != "google_news":
            search_news()
        if args.wayback_limit:
            need_capture = (row for row in candidates.values() if "wayback_timestamp" not in row)
            urls = [row["url"] for row in sample_candidates(need_capture, args.wayback_limit)]
            if urls:
                with cdx_lock:
                    hits, misses = discover_wayback_exact(
                        urls, args.capture_start or args.start_date, args.capture_end or date.today(), timeout=10,
                    )
                    sleep(1)
                counts.update({"wayback_requested": len(urls), "wayback_found": len(hits), "wayback_no_capture": misses})
                for item in hits:
                    add(item["url"], item["queries"], capture=item["wayback_timestamp"])

        for item in list(sample_candidates(candidates.values(), args.verify)):
            url = item["url"]
            response = client.get(url)
            status, article = "fetch_failed", None
            if response is not None and response.ok:
                status, article = extract_article(
                    response, response.url, item["queries"], (domain,), None, args.start_date, args.end_date, "archive",
                    split_date_status=True,
                )
                if args.related and article:
                    for link in islice(dict.fromkeys(related_links(response, domain, spec)), args.related):
                        hint = date_hint(link, domain)
                        if hint is None or args.start_date <= hint <= args.end_date:
                            add(link, (f"related:{response.url}",), hint)
            if not article and item.get("wayback_timestamp"):
                snapshot = client.get(replay_url(url, item["wayback_timestamp"]), replay=True)
                if snapshot is not None and snapshot.ok:
                    original, timestamp = replay_capture(snapshot.url)
                    status, article = extract_article(
                        snapshot, original, item["queries"], (domain,), None, args.start_date, args.end_date,
                        "archive", capture=timestamp, split_date_status=True,
                    )
            statuses[status] += 1
            if article:
                item["verified_publication_date"] = article["publish_date"]
                verified.append({
                    key: article[key] for key in ("url", "publish_date", "content_chars", "archive_snapshot_url")
                    if key in article
                })

    return {"domain": domain, "candidates": list(candidates.values()), "requests": dict(counts),
            "fetch_failures": dict(client.failures), "verification": dict(statuses), "verified": verified,
            "editions": list(editions.values()), "google_news": news_state.report().get(domain, {}) if news_state else {}}


def atomic_lines(path, lines):
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            for line in lines:
                handle.write(line + "\n")
        except BaseException:
            handle.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def run_discovery(args):
    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))["portals"]
    domains = sorted({row["domain"] for row in catalog} if args.all_portals else {
        domain.lower().strip().removeprefix("www.") for domain in args.portal
    })
    if not domains or any(not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", d) for d in domains):
        raise ValueError("Provide valid portal domains or --all")
    if args.start_date > args.end_date or (args.capture_start or args.start_date) > (args.capture_end or date.today()):
        raise ValueError("Invalid publication or capture date range")
    if min(args.max_sitemaps, args.candidate_limit, args.index_pages, args.workers) < 1 or min(
        args.index_step, args.verify, args.related, args.wayback_limit
    ) < 0:
        raise ValueError("Invalid request, worker or sample limit")
    if args.related and not args.verify:
        raise ValueError("--related requires --verify")
    if any(not allowed_url(url, domains) for url in args.edition_page):
        raise ValueError("Edition catalog URLs must belong to the selected portals")
    registry = load_archive_registry()
    seed_text = [path.read_text(encoding="utf-8-sig") for path in args.seeds]
    settings = vars(args).copy()
    for key in ("out", "resume", "workers", "seeds", "portal", "all_portals"):
        settings.pop(key)
    archive_specs = [repr(registry.get(domain)) for domain in domains]
    fingerprint_inputs = [CHECKPOINT_VERSION, domains, settings, seed_text, archive_specs]
    fingerprint = sha256(json.dumps(fingerprint_inputs, sort_keys=True, default=str).encode()).hexdigest()
    directory = args.out.with_suffix(".state") / fingerprint[:20]
    directory.mkdir(parents=True, exist_ok=True)
    seed_items = [json.loads(line) for text in seed_text for line in text.splitlines() if line.strip()]
    for row in seed_items:
        if not isinstance(row.get("url"), str) or not isinstance(row.get("queries"), list) or any(
            not isinstance(query, str) for query in row["queries"]
        ):
            raise ValueError("Seeds must have a URL and a list of query strings")
    cdx_lock = Lock()
    news_state = NewsSearchState(getattr(args, "rss_cache_dir", None)) if getattr(args, "query", None) else None

    def run_portal(domain):
        shard = directory / f"{domain}.json"
        if args.resume and shard.exists():
            saved = json.loads(shard.read_text(encoding="utf-8"))
            if saved.get("google_news", {}).get("status") not in {"partial", "failed", "rate_limited"}:
                return saved
        seeds = (row for row in seed_items if allowed_url(row["url"], (domain,)))
        result = discover_portal(domain, registry.get(domain), seeds, args, cdx_lock, news_state)
        atomic_lines(shard, (json.dumps(result, ensure_ascii=False),))
        return result

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        results = list(pool.map(run_portal, domains))
    rows = {}
    editions = {}
    by_portal = {}
    for result in results:
        candidates = result.pop("candidates")
        for item in result.pop("editions", []):
            editions.setdefault(url_key(item["url"]), item)
        result["candidate_count"] = len(candidates)
        result["sources"] = dict(Counter(
            source for item in candidates for source in {
                origin.partition(":")[0] if origin.partition(":")[0] in {"sitemap", "index", "wordpress", "related", "wayback"}
                else "search_or_import" for origin in item["queries"]
            }
        ))
        by_portal[result.pop("domain")] = result
        for row in candidates:
            current = rows.setdefault(url_key(row["url"]), row)
            current["queries"] = sorted(set(current["queries"]).union(row["queries"]))
            for key in ("date_hint", "wayback_timestamp", "verified_publication_date"):
                if key in row:
                    current.setdefault(key, row[key])
    atomic_lines(args.out, (json.dumps(row, ensure_ascii=False) for row in rows.values()))
    report = {
        "manifest": str(args.out), "domains": len(domains), "candidates": len(rows),
        "portals_with_candidates": sum(bool(r["candidate_count"]) for r in by_portal.values()),
        "start_date": str(args.start_date), "end_date": str(args.end_date), "by_portal": by_portal,
    }
    verified_dates = {
        url_key(item["url"]): item["publish_date"]
        for portal in by_portal.values() for item in portal["verified"]
    }
    report["verified_articles"] = len(verified_dates)
    report["verified_by_publication_period"] = dict(Counter(
        publication_period(int(value[:4])) for value in verified_dates.values()
    ))
    report_path = args.out.with_suffix(".report.json")
    if args.edition_page:
        edition_path = args.out.with_suffix(".editions.jsonl")
        atomic_lines(edition_path, (json.dumps(row, ensure_ascii=False) for row in editions.values()))
        report.update({"edition_candidates": len(editions), "edition_manifest": str(edition_path)})
    atomic_lines(report_path, (json.dumps(report, ensure_ascii=False, indent=2),))
    return {key: value for key, value in report.items() if key != "by_portal"} | {"report": str(report_path)}
