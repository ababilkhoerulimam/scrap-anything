"""Historical news discovery for any configured topic."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup
from dateutil.parser import isoparse
import requests

from channels.portal_news import extract_clean_article_text, extract_title
from processors.archive_registry import load_archive_registry
from processors.content_policy import MIN_BODY_CHARS
from processors.date_meta import WIB, article_metadata
from processors.dedup import content_key, url_key
from processors.discovery_sources import discover_for_spec
from processors.google_news import NewsSearchState, search_google_news, search_windows
from processors.portal_catalog import resolve_topic_portals
from processors.record_writer import build_topic_record
from processors.report import write_report
from processors.topic_config import load_topic_config
from processors.wayback import parse_capture_timestamp, replay_capture, replay_url


BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "id-ID,id;q=0.9,en;q=0.8",
}
KOMPAS_EDITION_PATH = re.compile(r"^/kompas-cetak/(\d{2})(\d{2})/(\d{2})/[^/]+/[^/]+\.html?$", re.I)
INDONESIAN_MONTHS = (
    "januari", "februari", "maret", "april", "mei", "juni",
    "juli", "agustus", "september", "oktober", "november", "desember",
)
KOMPAS_EDITION_LINE = re.compile(
    r"(?:senin|selasa|rabu|kamis|jumat|jum'at|sabtu|minggu),?\s+"
    r"(\d{1,2})\s+(" + "|".join(INDONESIAN_MONTHS) + r")\s+(\d{4})",
    re.I,
)


def allowed_url(url, domains):
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    default_port = {"http": 80, "https": 443}.get(parsed.scheme)
    return (
        default_port is not None
        and parsed.netloc.lower() in {host, f"{host}:{default_port}"}
        and any(host == domain or host.endswith("." + domain) for domain in domains)
    )


def fetch_page(url, domains, data=None, *, replay=False):
    """Check redirect targets before sending requests to them."""
    for _ in range(5):
        capture = replay_capture(url) if replay else None
        original_url = capture[0] if capture else url
        if (replay and capture is None) or not allowed_url(original_url, domains):
            raise ValueError("URL outside selected portals")
        if data is None:
            response = requests.get(url, timeout=(5, 12), allow_redirects=False, headers=BROWSER_HEADERS)
        else:
            response = requests.post(url, data=data, timeout=(5, 12), allow_redirects=False, headers=BROWSER_HEADERS)
        if not response.is_redirect:
            response.raise_for_status()
            return response
        url = urljoin(url, response.headers["Location"])
    raise ValueError("Too many redirects")


def archive_jobs(domains, start, end, registry, pages=None):
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        for domain in domains:
            spec = registry.get(domain)
            if spec is None or not spec.template_url or not spec.allows_discovery:
                continue
            if spec.earliest_year and day.year < spec.earliest_year:
                continue
            cap = spec.max_pages if not pages else min(pages, spec.max_pages)
            yield domain, day, spec, cap


def archive_links(job, keywords, fetcher=None):
    """Collect article links until the index stops yielding new article URLs."""
    domain, day, spec, cap = job
    fetch = fetcher or fetch_page
    collected = {}
    seen = set()
    pages_fetched = 0
    for page in range(1, cap + 1):
        index_url = spec.page_url(day, page)
        try:
            response = fetch(index_url, (domain,), spec.form_data(day, page))
        except (requests.RequestException, ValueError):
            if page == 1:
                return None, pages_fetched
            break
        pages_fetched += 1
        soup = BeautifulSoup(response.content, "html.parser")
        new_links = set()
        for link in soup.select("h2 a[href], h3 a[href], h4 a[href], a:has(h2), a:has(h3), a.desc-text[href]"):
            url = urljoin(response.url, link.get("href", ""))
            title = link.get_text(" ", strip=True)
            if not allowed_url(url, (domain,)) or not spec.article_regex.search(urlsplit(url).path):
                continue
            key = url_key(url)
            if key in seen:
                continue
            new_links.add(key)
            if keywords is None or keywords.search(title):
                collected.setdefault(url, index_url)
        if not new_links:
            break
        seen.update(new_links)
    return collected, pages_fetched


def search_links(domains, queries, start, end, period="quarter", state=None):
    """Yields (url, provenance) from Google News RSS, sharded to avoid the 100-hit cap."""
    for window_start, window_end in search_windows(start, end, period):
        results = search_google_news(domains, queries, window_start, window_end, state=state)
        for item in results:
            yield item["url"], item["provenance"]


def kompas_edition_date(soup, url):
    """Require the printed dateline to agree with the archived edition URL."""
    parts = urlsplit(url)
    if parts.hostname not in {"www.kompas.com", "kompas.com"}:
        return None
    edition = KOMPAS_EDITION_PATH.fullmatch(parts.path)
    if not edition or soup.select_one('script[type="application/ld+json"]'):
        return None
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    _, separator, title_dateline = title.rpartition(" -- ")
    datelines = [title_dateline] if separator else []
    datelines.extend(soup.stripped_strings)
    for line in datelines:
        match = KOMPAS_EDITION_LINE.fullmatch(line)
        if not match:
            continue
        day, month, year = int(match[1]), INDONESIAN_MONTHS.index(match[2].lower()) + 1, int(match[3])
        if (year % 100, month, day) != tuple(map(int, edition.groups())):
            continue
        try:
            return datetime(year, month, day, tzinfo=WIB)
        except ValueError:
            return None
    return None


def extract_article(response, url, discoveries, domains, keywords, start, end, topic, capture=None, *, split_date_status=False):
    soup = BeautifulSoup(response.content, "html.parser")
    stamp = article_metadata(soup)
    from_edition = False
    if stamp is None and capture:
        stamp = kompas_edition_date(soup, url)
        from_edition = stamp is not None
    if split_date_status:
        if stamp is None:
            return "publication_date_missing", None
        if not start <= stamp.date() <= end:
            return "publication_outside_window", None
    elif stamp is None or not start <= stamp.date() <= end:
        return "date_missing_or_outside_range", None
    if capture:
        captured_at = parse_capture_timestamp(capture).replace(tzinfo=timezone.utc)
        if stamp.date() > captured_at.astimezone(WIB).date():
            return "date_after_capture", None
    canonical = soup.select_one('link[rel="canonical"][href]')
    canonical_url = urljoin(url, canonical["href"]) if canonical else url
    if allowed_url(canonical_url, domains):
        url = canonical_url
    url = urlunsplit(urlsplit(url)._replace(fragment=""))
    host = urlsplit(url).hostname.removeprefix("www.")
    title = extract_title(response.text, url)
    content = extract_clean_article_text(response.text, host)
    if not title or not content or len(content) < MIN_BODY_CHARS or (
        keywords is not None and not keywords.search(f"{title}\n{content}")
    ):
        return "unrelated_or_no_body", None
    row = build_topic_record(url, title, content, topic, host, stamp.isoformat())
    row["discovery_queries"] = sorted(discoveries)
    if capture:
        row["archive_snapshot_url"] = response.url
        row["archive_captured_at"] = captured_at.isoformat()
    if from_edition:
        row["publication_date_source"] = "kompas_edition_dateline"
    return "accepted", row


def extract_candidate(item, domains, keywords, start, end, topic, wayback_only=False):
    url, discoveries, captures = item
    status = "fetch_failed"
    if not wayback_only:
        try:
            response = fetch_page(url, domains)
        except (requests.RequestException, ValueError):
            pass
        else:
            status, row = extract_article(response, response.url, discoveries, domains, keywords, start, end, topic)
            if row:
                return status, row
    for timestamp, original in sorted(captures):
        try:
            response = fetch_page(replay_url(original, timestamp), domains, replay=True)
        except (requests.RequestException, ValueError):
            continue
        replayed_url, actual_timestamp = replay_capture(response.url)
        status, row = extract_article(
            response, replayed_url, discoveries, domains, keywords, start, end, topic, capture=actual_timestamp,
        )
        if row:
            return status, row
    if wayback_only and not captures:
        return "snapshot_missing", None
    return status, None


def run_backfill(args):
    start, end = args.start_date, args.end_date
    if start > end or args.workers < 1 or (args.archive_pages is not None and args.archive_pages < 1):
        raise ValueError("Invalid date range, page count or worker count")
    config = load_topic_config(args.topic)
    domains = sorted(set(args.portal or (p.domain for p in resolve_topic_portals(config))))
    domains = tuple(domain.lower().strip().removeprefix("www.") for domain in domains)
    if not domains or any(not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", domain) for domain in domains):
        raise ValueError("Provide valid portal domains or configure topic portals")
    terms = config.get_keywords()
    if not terms:
        raise ValueError("The topic needs at least one keyword")
    keywords = re.compile(r"(?<!\w)(?:" + "|".join(map(re.escape, terms)) + r")(?!\w)", re.I)
    archive_terms = terms + [term.strip() for term in args.archive_query if term.strip()]
    headline_match = re.compile(r"(?<!\w)(?:" + "|".join(map(re.escape, archive_terms)) + r")(?!\w)", re.I)
    registry = load_archive_registry()
    enabled_domains = tuple(domain for domain in domains if domain not in registry or registry[domain].allows_discovery)
    wayback_only = getattr(args, "wayback_only", False)
    archive_enabled = not args.no_archive and not wayback_only
    archive_coverage = {}
    skipped_days = 0
    for domain in domains:
        spec = registry.get(domain)
        if spec is None or not spec.allows_discovery or not spec.earliest_year:
            continue
        archive_coverage[domain] = spec.earliest_year
        if start.year < spec.earliest_year:
            cutoff = date(spec.earliest_year, 1, 1)
            last = min(end, cutoff - timedelta(days=1))
            if last >= start:
                skipped_days += (last - start).days + 1
    if wayback_only and not args.search_results:
        raise ValueError("--wayback-only requires --search-results from archive wayback")
    archive = [] if not archive_enabled else list(
        archive_jobs(domains, start, end, registry, pages=args.archive_pages)
    )
    source_specs = [registry[domain] for domain in enabled_domains if archive_enabled and domain in registry
                    and registry[domain].discovery_mode in {"wordpress", "sitemap"}]
    if args.query and not wayback_only:
        rss_domains = enabled_domains
    else:
        rss_domains = tuple(domain for domain in enabled_domains if archive_enabled and domain in registry
                            and registry[domain].discovery_mode == "google_news")
    if not (archive or source_specs or rss_domains or args.query or args.search_results):
        raise ValueError("Select a supported archive portal, --query, or --search-results")
    topic = config.topic.id
    default = config.get_output_path()
    output = Path(args.output) if args.output else default.with_name(f"{default.stem}-{start}_to_{end}.jsonl")
    candidates = {}
    candidate_sources = defaultdict(set)
    source_reports = {}

    def add(url, discoveries, source, timestamp=None):
        if allowed_url(url, domains):
            key = url_key(url)
            candidate_sources[key].add(source)
            item = candidates.setdefault(key, (url, set(), set()))
            item[1].update(discoveries)
            if parse_capture_timestamp(timestamp) is not None:
                item[2].add((timestamp, urlunsplit(urlsplit(url)._replace(fragment=""))))

    if args.search_results:
        source_reports["import"] = {}
        with args.search_results.open(encoding="utf-8-sig") as source:
            for line in source:
                if line.strip():
                    hit = json.loads(line)
                    add(hit["url"], hit["queries"], "import", hit.get("wayback_timestamp"))
    for spec in source_specs:
        metrics = Counter()
        items = discover_for_spec(spec, start, end, metrics=metrics)
        source_reports.setdefault(spec.discovery_mode, {"by_portal": {}})["by_portal"][spec.domain] = {
            "status": "complete" if items else "no_results" if metrics["valid_pages"] else "unavailable",
            "candidates": len(items), **metrics,
        }
        for item in items:
            add(item["url"], item["queries"], spec.discovery_mode)
    if rss_domains:
        state = NewsSearchState(getattr(args, "rss_cache_dir", None))
        for url, origin in search_links(
            rss_domains, args.query or terms, start, end, getattr(args, "query_period", "quarter"),
            state=state,
        ):
            add(url, (origin,), "google_news")
        source_reports["google_news"] = {"by_portal": state.report()}
    failures = 0
    pages_fetched = 0
    counts = Counter()
    source_statuses = defaultdict(Counter)
    records = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        index_by_portal = defaultdict(Counter)
        for (domain, _, _, _), (links, pages) in zip(archive, pool.map(lambda job: archive_links(job, headline_match), archive)):
            stats = index_by_portal[domain]
            stats["jobs"] += 1
            stats["pages_fetched"] += pages
            pages_fetched += pages
            if links is None:
                stats["failed_jobs"] += 1
                failures += 1
                continue
            stats["candidate_links"] += len(links)
            for url, origin in links.items():
                add(url, (origin,), "index")
        if archive:
            source_reports["index"] = {"by_portal": dict(index_by_portal)}
        results = pool.map(
            lambda item: extract_candidate(item, domains, keywords, start, end, topic, wayback_only),
            candidates.values(),
        )
        if output.exists():
            with output.open(encoding="utf-8") as previous:
                for line in previous:
                    row = json.loads(line)
                    if row.get("topic") != topic or not start <= isoparse(row["publish_date"]).date() <= end:
                        raise ValueError(f"Existing output belongs to another topic or date range: {output}")
                    records[url_key(row["url"])] = row
        for candidate_key, (status, row) in zip(candidates, results):
            counts[status] += 1
            for source in candidate_sources[candidate_key]:
                source_statuses[source][status] += 1
            if row:
                key = url_key(row["url"])
                old = records.get(key, {})
                row["discovery_queries"] = sorted(set(old.get("discovery_queries", [])) | set(row["discovery_queries"]))
                records[key] = row

    output.parent.mkdir(parents=True, exist_ok=True)
    content_index = {}
    for row in sorted(records.values(), key=lambda row: (row["publish_date"], row["url"])):
        digest = content_key(row["content"])
        first = content_index.setdefault(digest, row)
        first["discovery_queries"] = sorted(
            set(first.get("discovery_queries", [])) | set(row.get("discovery_queries", []))
        )
    with TemporaryDirectory(dir=output.parent) as directory:
        staged = Path(directory) / output.name
        with staged.open("w", encoding="utf-8") as target:
            for row in content_index.values():
                print(json.dumps(row, ensure_ascii=False), file=target)
        staged.replace(output)
    by_source = Counter(source for sources in candidate_sources.values() for source in sources)
    for source, report in source_reports.items():
        report["unique_candidates"] = by_source[source]
        report["article_status"] = dict(source_statuses[source])
    write_report(
        output, start.isoformat(), end.isoformat(),
        extra={
            "archive_coverage": archive_coverage,
            "archive_days_skipped": skipped_days,
            "article_status": dict(counts),
            "discovery_sources": source_reports,
        },
    )
    print(f"backfill articles={len(content_index)} | candidates={len(candidates)} | archive_jobs={len(archive)} | skipped_days={skipped_days}")
    return {"output": str(output), "articles": len(content_index), "candidates": len(candidates),
            "archive_jobs": len(archive), "archive_pages": pages_fetched,
            "archive_failures": failures, "article_status": dict(counts),
            "archive_coverage": archive_coverage, "archive_days_skipped": skipped_days,
            "discovery_sources": source_reports,
            "report": str(output.with_suffix(".report.json"))}
