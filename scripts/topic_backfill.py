"""Historical news discovery for any configured topic."""

from collections import Counter, defaultdict, deque
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import threading
from time import monotonic
from typing import Any, Dict, Optional
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup
from dateutil.parser import isoparse
import requests

from channels.portal_news import extract_clean_article_text, extract_title, paragraph_text_ratio
from processors.archive_registry import load_archive_registry
from processors.article_ladder import close_runtimes, fetch_article_response
from processors.backfill_checkpoint import BackfillCheckpoint
from processors.cleaner import normalize_article
from processors.content_policy import MIN_BODY_CHARS, REJECT, shape_decision
from processors.date_meta import WIB, article_metadata
from processors.dedup import content_key, url_key
from processors.discovery_sources import RobotsPolicy, discover_for_spec
from processors.google_news import NewsSearchState, search_google_news, search_windows
from processors.portal_catalog import resolve_topic_portals
from processors.record_writer import build_topic_record
from processors.report import write_report
from processors.topic_config import load_topic_config
from processors.wayback import discover_wayback, parse_capture_timestamp, replay_capture, replay_url


BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept-Language": "id-ID,id;q=0.9,en;q=0.8",
}
WAYBACK_CDX_LIMIT = 2000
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
ANTARA_DATELINE = re.compile(
    r"(?:senin|selasa|rabu|kamis|jumat|jum'at|sabtu|minggu),\s+"
    r"(\d{1,2})\s+(" + "|".join(INDONESIAN_MONTHS) + r")\s+(\d{4})\s+(\d{2}):(\d{2})\s+WIB",
    re.I,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("topic_backfill")

HEARTBEAT_INTERVAL = 10.0
PROGRESS_EVERY_JOBS = 25
PROGRESS_EVERY_EXTRACTS = 50


class Progress:
    """Logs stage changes and writes a heartbeat JSON while a backfill runs."""

    def __init__(self, path: Path, interval: float = HEARTBEAT_INTERVAL):
        self.path = Path(path)
        self.interval = interval
        self._lock = threading.Lock()
        self._counters: Dict[str, int] = {}
        self._stage = "starting"
        self._started = monotonic()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def __enter__(self) -> "Progress":
        self._write()
        self._thread = threading.Thread(target=self._run, name="backfill-heartbeat", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is not None:
            self._stage = f"failed:{exc_type.__name__}"
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._write()

    def set_stage(self, stage: str) -> None:
        with self._lock:
            self._stage = stage
        logger.info("backfill stage=%s", stage)
        self._write()

    def add(self, key: str, amount: int = 1) -> int:
        with self._lock:
            value = self._counters.get(key, 0) + amount
            self._counters[key] = value
            return value

    def set(self, key: str, value: int) -> None:
        with self._lock:
            self._counters[key] = value

    def get(self, key: str) -> int:
        with self._lock:
            return self._counters.get(key, 0)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "pid": os.getpid(),
                "stage": self._stage,
                "elapsed_seconds": round(monotonic() - self._started, 1),
                "counters": dict(self._counters),
            }

    def _write(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps(self.snapshot()), encoding="utf-8")
            tmp.replace(self.path)
        except OSError:
            logger.debug("heartbeat_write_failed path=%s", self.path)

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval):
            self._write()


def allowed_url(url, domains):
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    default_port = {"http": 80, "https": 443}.get(parsed.scheme)
    return (
        default_port is not None
        and parsed.netloc.lower() in {host, f"{host}:{default_port}"}
        and any(host == domain or host.endswith("." + domain) for domain in domains)
    )


_SPEC_FILTER_SOURCES = {"wordpress", "sitemap"}


def _candidate_matches(url, title, matcher):
    """True when a spec candidate's title or URL slug matches the topic terms."""
    if title and matcher.search(title):
        return True
    slug = re.sub(r"[-_/]+", " ", unquote(urlsplit(url).path))
    return bool(matcher.search(slug))


def _fetch_robots(url):
    try:
        response = requests.get(url, timeout=(5, 12), headers=BROWSER_HEADERS, allow_redirects=True)
    except requests.RequestException:
        return None
    return response.status_code, response.text


ROBOTS = RobotsPolicy(_fetch_robots, default_delay=0.15)
_RATE_LIMITS = {}


def _rate_limit_rps(domains):
    if not _RATE_LIMITS:
        _RATE_LIMITS.update({domain: spec.rate_limit_rps for domain, spec in load_archive_registry().items()})
    return max((_RATE_LIMITS.get(domain, 0.0) for domain in domains), default=0.0)


def interleave_candidates_by_host(candidates):
    """Orders candidate keys round-robin across hosts to spread per-origin pacing."""
    buckets = defaultdict(deque)
    for key, item in candidates.items():
        buckets[urlsplit(item[0]).hostname or ""].append(key)
    queues = deque(buckets.values())
    order = []
    while queues:
        queue = queues.popleft()
        order.append(queue.popleft())
        if queue:
            queues.append(queue)
    return order


def fetch_page(url, domains, data=None, *, replay=False, ignore_robots=False, ladder=False):
    """Check redirect targets before sending requests to them."""
    for _ in range(5):
        capture = replay_capture(url) if replay else None
        original_url = capture[0] if capture else url
        if (replay and capture is None) or not allowed_url(original_url, domains):
            raise ValueError("URL outside selected portals")
        if not replay and not ROBOTS.wait(
            original_url, _rate_limit_rps(domains), check_robots=not ignore_robots
        ):
            raise ValueError("Blocked by robots.txt")
        if ladder and not replay and data is None:
            return fetch_article_response(url, urlsplit(url).hostname or "")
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


def archive_links(job, keywords, fetcher=None, *, ignore_robots=False):
    """Collect article links until the index stops yielding new article URLs."""
    domain, day, spec, cap = job
    if fetcher is not None:
        fetch = fetcher
    else:
        def fetch(url, domains, data=None):
            return fetch_page(url, domains, data, ignore_robots=ignore_robots)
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


def search_links(domains, queries, start, end, period="quarter", state=None, progress=None):
    """Yields (url, provenance) from Google News RSS, sharded to avoid the 100-hit cap."""
    for window_start, window_end in search_windows(start, end, period):
        if progress is not None:
            progress.add("rss_windows")
            progress.set_stage(f"discovery:google_news window={window_start}..{window_end}")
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


def antara_regional_date(soup, url):
    parts = urlsplit(url)
    host = parts.hostname or ""
    if host == "www.antaranews.com" or not host.endswith(".antaranews.com") or not parts.path.startswith("/berita/"):
        return None
    dates = set()
    for icon in soup.select(".wrap__article-detail-info .fa-clock-o"):
        match = ANTARA_DATELINE.fullmatch(str(icon.next_sibling or "").strip())
        if match:
            day, month, year, hour, minute = match.groups()
            try:
                dates.add(datetime(int(year), INDONESIAN_MONTHS.index(month.lower()) + 1,
                                   int(day), int(hour), int(minute), tzinfo=WIB))
            except ValueError:
                continue
    return next(iter(dates)) if len(dates) == 1 else None


def extract_article(response, url, discoveries, domains, keywords, start, end, topic, capture=None, *,
                    split_date_status=False, evidence=None):
    soup = BeautifulSoup(response.content, "html.parser")
    stamp = article_metadata(soup)
    publication_source = None
    if stamp is not None:
        regional_date = antara_regional_date(soup, url)
        if regional_date is not None and regional_date.date() != stamp.date():
            stamp = regional_date
            publication_source = "antara_regional_dateline"
    if stamp is None and capture:
        stamp = kompas_edition_date(soup, url)
        if stamp is not None:
            publication_source = "kompas_edition_dateline"
    if evidence is not None:
        evidence["fetched"] = True
        evidence["publish_date"] = stamp.isoformat() if stamp else None
        evidence["publication_date_source"] = publication_source
        if capture:
            evidence["archive_snapshot_url"] = response.url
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
    precleaned = getattr(response, "precleaned_content", None)
    if precleaned is not None:
        content = normalize_article(precleaned)
        ratio = None
    else:
        content = normalize_article(extract_clean_article_text(response.text, host))
        ratio = paragraph_text_ratio(response.text)
    label, quality, _ = shape_decision(content, url, paragraph_ratio=ratio)
    has_body = bool(title and len(content or "") >= MIN_BODY_CHARS and quality != REJECT)
    relevant = has_body and (keywords is None or bool(keywords.search(f"{title}\n{content}")))
    if evidence is not None:
        evidence.update({"canonical_url": url, "extracted": has_body, "title": title,
                         "content_chars": len(content or ""), "body_sha256": content_key(content) if has_body else None})
        if not relevant:
            return ("topic_mismatch" if has_body else "no_body"), None
    elif not relevant:
        return "unrelated_or_no_body", None
    row = build_topic_record(
        url, title, content, topic, host, stamp.isoformat(),
        quality=quality, content_chars=len(content), backend=getattr(response, "backend", ""),
    )
    row["discovery_queries"] = sorted(discoveries)
    if capture:
        row["archive_snapshot_url"] = response.url
        row["archive_captured_at"] = captured_at.isoformat()
    if publication_source:
        row["publication_date_source"] = publication_source
    return "accepted", row


def extract_candidate(item, domains, keywords, start, end, topic, wayback_only=False, *, evidence=None,
                      ignore_robots=False):
    url, discoveries, captures = item
    status = "fetch_failed"
    def extract(stage, response, article_url, capture=None):
        if evidence is None:
            return extract_article(response, article_url, discoveries, domains, keywords, start, end, topic, capture)
        details = {"stage": stage, "url": response.url, "extracted": False}
        result = extract_article(response, article_url, discoveries, domains, keywords, start, end, topic, capture,
                                 split_date_status=True, evidence=details)
        for field in ("canonical_url", "archive_snapshot_url", "title", "content_chars", "body_sha256"):
            evidence.pop(field, None)
        evidence.update({key: value for key, value in details.items() if key not in {"stage", "url"}})
        evidence.setdefault("attempts", []).append({**details, "status": result[0]})
        return result

    if not wayback_only:
        try:
            response = fetch_page(url, domains, ignore_robots=ignore_robots, ladder=True)
        except (requests.RequestException, ValueError) as exc:
            if evidence is not None:
                evidence.setdefault("attempts", []).append(fetch_error(exc, "live", url))
        else:
            status, row = extract("live", response, response.url)
            if row:
                return status, row
    for timestamp, original in sorted(captures):
        snapshot = replay_url(original, timestamp)
        try:
            response = fetch_page(snapshot, domains, replay=True)
        except (requests.RequestException, ValueError) as exc:
            if evidence is not None:
                evidence.setdefault("attempts", []).append(fetch_error(exc, "wayback", snapshot))
            continue
        replayed_url, actual_timestamp = replay_capture(response.url)
        status, row = extract("wayback", response, replayed_url, actual_timestamp)
        if row:
            return status, row
    if wayback_only and not captures:
        return "snapshot_missing", None
    return status, None


def fetch_error(exc, stage, url):
    response = getattr(exc, "response", None)
    return {"stage": stage, "url": url, "status": "fetch_failed", "error": type(exc).__name__,
            "http_status": getattr(response, "status_code", None)}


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
    if getattr(args, "archive_include_unmatched", False):
        headline_match = None
    prefilter_candidates = getattr(args, "prefilter_candidates", False)
    candidate_matcher = headline_match if headline_match is not None else keywords
    registry = load_archive_registry()
    enabled_domains = tuple(domain for domain in domains if domain not in registry or registry[domain].allows_discovery)
    wayback_only = getattr(args, "wayback_only", False)
    ignore_robots = getattr(args, "ignore_robots", False)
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
    wayback_specs = [registry[domain] for domain in enabled_domains if archive_enabled and domain in registry
                     and registry[domain].discovery_mode == "wayback"]
    if args.query and not wayback_only:
        rss_domains = enabled_domains
    else:
        rss_domains = tuple(domain for domain in enabled_domains if archive_enabled and domain in registry
                            and registry[domain].discovery_mode == "google_news")
    if not (archive or source_specs or wayback_specs or rss_domains or args.query or args.search_results):
        raise ValueError("Select a supported archive portal, --query, or --search-results")
    topic = config.topic.id
    default = config.get_output_path()
    output = Path(args.output) if args.output else default.with_name(f"{default.stem}-{start}_to_{end}.jsonl")
    audit_out = getattr(args, "audit_out", None)
    resume = getattr(args, "resume", False)
    checkpoint_path = output.with_suffix(".state") / "backfill.sqlite3"
    protected_paths = {output.resolve(), output.with_suffix(".report.json").resolve(), checkpoint_path.resolve()}
    if args.search_results:
        protected_paths.add(args.search_results.resolve())
    if audit_out and audit_out.resolve() in protected_paths:
        raise ValueError("Audit output must differ from the dataset, report, checkpoint and input manifest")
    with Progress(output.with_suffix(".heartbeat.json")) as progress:
        progress.set("archive_jobs_total", len(archive))
        progress.set("source_specs", len(source_specs))
        progress.set("wayback_specs", len(wayback_specs))
        progress.set("rss_domains", len(rss_domains))
        progress.set_stage("discovery:start")
        candidates = {}
        candidate_sources = defaultdict(set)
        candidate_titles = {}
        candidates_filtered = 0
        dirty_candidates = set()
        source_reports = {}
        with ExitStack() as stack:
            stack.callback(close_runtimes)
            checkpoint = None
            saved_results = {}
            if resume:
                settings = [1, topic, str(start), str(end), domains, terms, wayback_only,
                            getattr(args, "archive_include_unmatched", False)]
                checkpoint = stack.enter_context(BackfillCheckpoint(checkpoint_path, settings))
                saved_results = checkpoint.completed()

            def add(url, discoveries, source, timestamp=None, capture_url=None, title=""):
                if allowed_url(url, domains):
                    key = url_key(url)
                    candidate_sources[key].add(source)
                    item = candidates.setdefault(key, (url, set(), set()))
                    item[1].update(discoveries)
                    if title and not candidate_titles.get(key):
                        candidate_titles[key] = title
                    if parse_capture_timestamp(timestamp) is not None:
                        item[2].add((timestamp, urlunsplit(urlsplit(capture_url or url)._replace(fragment=""))))
                    dirty_candidates.add(key)

            def flush_candidates():
                if checkpoint is None or not dirty_candidates:
                    return
                items = []
                for key, (url, discoveries, captures) in candidates.items():
                    if key in dirty_candidates:
                        payload = {"url": url, "queries": sorted(discoveries), "captures": sorted(captures),
                                   "sources": sorted(candidate_sources[key])}
                        if candidate_titles.get(key):
                            payload["title"] = candidate_titles[key]
                        items.append(payload)
                checkpoint.save_discovered(items)
                dirty_candidates.clear()

            completed_units = {}
            if checkpoint:
                for item in checkpoint.saved_candidates() + checkpoint.saved_discovered():
                    sources = item["sources"]
                    if (prefilter_candidates and sources and set(sources) <= _SPEC_FILTER_SOURCES
                            and not _candidate_matches(item["url"], item.get("title", ""), candidate_matcher)):
                        candidates_filtered += 1
                        continue
                    for source in sources:
                        add(item["url"], item["queries"], source, title=item.get("title", ""))
                        for timestamp, original in item["captures"]:
                            add(item["url"], (), source, timestamp, original)
                completed_units = checkpoint.discovery_units()
                if prefilter_candidates:
                    logger.info(
                        "backfill prefilter loaded candidates=%s filtered=%s",
                        len(candidates), candidates_filtered,
                    )
                    progress.set("candidates_filtered", candidates_filtered)
            flush_candidates()

            if "import" in completed_units:
                source_reports["import"] = {}
            elif args.search_results:
                progress.set_stage("discovery:import")
                source_reports["import"] = {}
                with args.search_results.open(encoding="utf-8-sig") as source:
                    for line in source:
                        if line.strip():
                            hit = json.loads(line)
                            add(hit["url"], hit["queries"], "import", hit.get("wayback_timestamp"))
                            progress.add("import_candidates")
                flush_candidates()
                if checkpoint:
                    checkpoint.save_discovery_unit("import", {})
                    completed_units["import"] = {}
            for spec in source_specs:
                unit_key = f"spec:{spec.domain}"
                saved_unit = completed_units.get(unit_key)
                if saved_unit is not None:
                    source_reports.setdefault(saved_unit["mode"], {"by_portal": {}})["by_portal"][spec.domain] = (
                        saved_unit["report"]
                    )
                    continue
                progress.set_stage(f"discovery:{spec.discovery_mode} portal={spec.domain}")
                metrics = Counter()
                items = discover_for_spec(spec, start, end, metrics=metrics, respect_robots=not ignore_robots)
                report = {
                    "status": "complete" if items else "no_results" if metrics["valid_pages"] else "unavailable",
                    "candidates": len(items), **metrics,
                }
                source_reports.setdefault(spec.discovery_mode, {"by_portal": {}})["by_portal"][spec.domain] = report
                logger.info(
                    "backfill discovery portal=%s mode=%s candidates=%s requests=%s",
                    spec.domain, spec.discovery_mode, len(items), metrics["requests"],
                )
                progress.add("discovery_portals_done")
                progress.add("candidates_discovered", len(items))
                kept = 0
                for item in items:
                    if prefilter_candidates and not _candidate_matches(
                        item["url"], item.get("title", ""), candidate_matcher
                    ):
                        candidates_filtered += 1
                        continue
                    add(item["url"], item["queries"], spec.discovery_mode, title=item.get("title", ""))
                    kept += 1
                if kept < len(items):
                    progress.set("candidates_filtered", candidates_filtered)
                    logger.info(
                        "backfill discovery filtered portal=%s dropped=%s kept=%s",
                        spec.domain, len(items) - kept, kept,
                    )
                flush_candidates()
                if checkpoint:
                    payload = {"mode": spec.discovery_mode, "report": report}
                    checkpoint.save_discovery_unit(unit_key, payload)
                    completed_units[unit_key] = payload
            if "wayback" in completed_units:
                source_reports["wayback"] = {"by_portal": dict(completed_units["wayback"]["by_portal"])}
            elif wayback_specs:
                progress.set_stage(f"discovery:wayback portals={len(wayback_specs)}")
                items, by_portal = discover_wayback(
                    tuple(spec.domain for spec in wayback_specs), start, end,
                    {spec.domain: spec.article_regex for spec in wayback_specs},
                    limit=WAYBACK_CDX_LIMIT,
                )
                report = source_reports.setdefault("wayback", {"by_portal": {}})["by_portal"]
                for spec in wayback_specs:
                    count = by_portal.get(spec.domain, 0)
                    report[spec.domain] = {"status": "complete" if count else "no_results", "candidates": count}
                    logger.info("backfill wayback portal=%s candidates=%s", spec.domain, count)
                progress.add("candidates_discovered", len(items))
                for item in items:
                    add(item["url"], item["queries"], "wayback", item.get("wayback_timestamp"))
                flush_candidates()
                if checkpoint:
                    payload = {"by_portal": dict(report)}
                    checkpoint.save_discovery_unit("wayback", payload)
                    completed_units["wayback"] = payload
            if "google_news" in completed_units:
                source_reports["google_news"] = {"by_portal": dict(completed_units["google_news"]["by_portal"])}
            elif rss_domains:
                state = NewsSearchState(getattr(args, "rss_cache_dir", None))
                progress.set_stage(f"discovery:google_news domains={len(rss_domains)}")
                for url, origin in search_links(
                    rss_domains, args.query or terms, start, end, getattr(args, "query_period", "quarter"),
                    state=state, progress=progress,
                ):
                    add(url, (origin,), "google_news")
                    progress.add("rss_candidates")
                rss_report = state.report()
                source_reports["google_news"] = {"by_portal": rss_report}
                logger.info("backfill discovery source=google_news candidates=%s", progress.get("rss_candidates"))
                flush_candidates()
                complete = not any(stats.get("status") == "rate_limited" for stats in rss_report.values())
                if checkpoint and complete:
                    payload = {"by_portal": rss_report}
                    checkpoint.save_discovery_unit("google_news", payload)
                    completed_units["google_news"] = payload
            failures = 0
            pages_fetched = 0
            counts = Counter()
            source_statuses = defaultdict(Counter)
            records = {}
            audit_rows = []
            index_by_portal = defaultdict(Counter)
            pending_archive = []
            restored = Counter()
            for job in archive:
                domain, day, _, _ = job
                unit = completed_units.get(f"archive:{domain}:{day.isoformat()}")
                if unit is None:
                    pending_archive.append(job)
                    continue
                stats = index_by_portal[domain]
                stats["jobs"] += 1
                stats["pages_fetched"] += unit["pages"]
                pages_fetched += unit["pages"]
                restored["archive_jobs_done"] += 1
                restored["archive_pages"] += unit["pages"]
                if unit["links"] is None:
                    stats["failed_jobs"] += 1
                    failures += 1
                    restored["archive_failed_jobs"] += 1
                    continue
                stats["candidate_links"] += len(unit["links"])
                restored["index_candidate_links"] += len(unit["links"])
                for url, origin in unit["links"].items():
                    add(url, (origin,), "index")
            for key, value in restored.items():
                progress.set(key, value)
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=args.workers))

            def run_job(job):
                links, pages = archive_links(job, headline_match, ignore_robots=ignore_robots)
                done = progress.add("archive_jobs_done")
                progress.add("archive_pages", pages)
                if links is None:
                    progress.add("archive_failed_jobs")
                else:
                    progress.add("index_candidate_links", len(links))
                if done % PROGRESS_EVERY_JOBS == 0 or done == len(archive):
                    logger.info(
                        "backfill index progress jobs=%s/%s pages=%s candidates=%s failures=%s",
                        done, len(archive), progress.get("archive_pages"),
                        progress.get("index_candidate_links"), progress.get("archive_failed_jobs"),
                    )
                return links, pages

            if pending_archive:
                progress.set_stage(f"discovery:index jobs={len(pending_archive)}")
                for job, (links, pages) in zip(pending_archive, pool.map(run_job, pending_archive)):
                    domain, day, _, _ = job
                    unit_key = f"archive:{domain}:{day.isoformat()}"
                    payload = {"pages": pages, "links": links}
                    if checkpoint:
                        checkpoint.save_discovery_unit(unit_key, payload)
                        completed_units[unit_key] = payload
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
                    flush_candidates()
            if archive:
                source_reports["index"] = {"by_portal": dict(index_by_portal)}
            flush_candidates()
            progress.set("candidates_total", len(candidates))
            progress.set_stage(f"extract candidates={len(candidates)}")

            def process(item):
                signature = checkpoint.signature(item) if checkpoint else None
                if signature in saved_results:
                    status, row, evidence = saved_results[signature]
                    return signature, status, row, evidence, True
                evidence = {"fetched": False, "extracted": False}
                options = {"evidence": evidence} if audit_out or checkpoint else {}
                status, row = extract_candidate(
                    item, domains, keywords, start, end, topic, wayback_only,
                    ignore_robots=ignore_robots, **options,
                )
                return signature, status, row, evidence, False

            def process_and_count(item):
                result = process(item)
                done = progress.add("extract_done")
                progress.add(f"extract_{result[1]}")
                if result[4]:
                    progress.add("extract_reused")
                if done % PROGRESS_EVERY_EXTRACTS == 0 or done == len(candidates):
                    logger.info(
                        "backfill extract progress done=%s/%s accepted=%s reused=%s",
                        done, len(candidates), progress.get("extract_accepted"), progress.get("extract_reused"),
                    )
                return result

            ordered_keys = interleave_candidates_by_host(candidates)
            results = pool.map(process_and_count, (candidates[key] for key in ordered_keys))
            if output.exists():
                with output.open(encoding="utf-8") as previous:
                    for line in previous:
                        row = json.loads(line)
                        if row.get("topic") != topic or not start <= isoparse(row["publish_date"]).date() <= end:
                            raise ValueError(f"Existing output belongs to another topic or date range: {output}")
                        records[url_key(row["url"])] = row
            for candidate_key, (signature, status, row, evidence, reused) in zip(ordered_keys, results):
                if checkpoint and not reused:
                    checkpoint.save_result(signature, status, row, evidence)
                counts[status] += 1
                for source in candidate_sources[candidate_key]:
                    source_statuses[source][status] += 1
                if row:
                    row["discovery_queries"] = sorted(set(row.get("discovery_queries", [])) | candidates[candidate_key][1])
                    key = url_key(row["url"])
                    old = records.get(key, {})
                    row["discovery_queries"] = sorted(set(old.get("discovery_queries", [])) | set(row["discovery_queries"]))
                    records[key] = row
                if audit_out:
                    audit_rows.append({"url": candidates[candidate_key][0], "status": status, "reused": reused,
                                       "sources": sorted(candidate_sources[candidate_key]), **evidence})

        progress.set_stage("write")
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
        if audit_out:
            in_corpus = {url_key(row["url"]) for row in content_index.values()}
            audit_out.parent.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=audit_out.parent) as directory:
                staged = Path(directory) / audit_out.name
                with staged.open("w", encoding="utf-8") as target:
                    for row in audit_rows:
                        row["in_corpus"] = row["status"] == "accepted" and url_key(
                            row.get("canonical_url", row["url"])
                        ) in in_corpus
                        if row["status"] == "accepted":
                            row["corpus_status"] = "retained" if row["in_corpus"] else "duplicate_body"
                        print(json.dumps(row, ensure_ascii=False), file=target)
                staged.replace(audit_out)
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
                "candidates_filtered": candidates_filtered,
            },
        )
        progress.set("articles", len(content_index))
        progress.set("candidates", len(candidates))
        progress.set("candidates_filtered", candidates_filtered)
        progress.set_stage("done")
        print(f"backfill articles={len(content_index)} | candidates={len(candidates)} | filtered={candidates_filtered} | archive_jobs={len(archive)} | skipped_days={skipped_days}")
        return {"output": str(output), "articles": len(content_index), "candidates": len(candidates),
                "candidates_filtered": candidates_filtered,
                "archive_jobs": len(archive), "archive_pages": pages_fetched,
                "archive_failures": failures, "article_status": dict(counts),
                "archive_coverage": archive_coverage, "archive_days_skipped": skipped_days,
                "discovery_sources": source_reports,
                "report": str(output.with_suffix(".report.json"))}
