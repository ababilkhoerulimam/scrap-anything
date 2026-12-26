"""Historical news discovery for any configured topic."""

from calendar import monthrange
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup
from dateutil.parser import isoparse
import requests

from channels.portal_news import extract_clean_article_text, extract_title
from processors.content_policy import MIN_BODY_CHARS
from processors.portal_catalog import resolve_topic_portals
from processors.record_writer import build_topic_record
from processors.topic_config import load_topic_config


WIB = timezone(timedelta(hours=7))
BRAVE_SEARCH = "https://api.search.brave.com/res/v1/web/search"
ARCHIVES = {
    "detik.com": (
        "https://news.detik.com/indeks?date={day:%m/%d/%Y}&page={page}",
        re.compile(r"/d-\d+/"),
    ),
    "liputan6.com": (
        "https://www.liputan6.com/indeks/{day:%Y/%m/%d}?page={page}",
        re.compile(r"/read/\d+/"),
    ),
}
PUBLISHED_META = {
    "article:published_time", "datepublished", "dtk:publishdate",
    "pubdate", "publishdate", "publication_date", "parsely-pub-date",
}


def allowed_url(url, domains):
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    return (
        parsed.scheme in {"http", "https"}
        and parsed.netloc.lower() == host
        and any(host == domain or host.endswith("." + domain) for domain in domains)
    )


def fetch_page(url, domains):
    """Check redirect targets before sending requests to them."""
    for _ in range(5):
        if not allowed_url(url, domains):
            raise ValueError("URL outside selected portals")
        response = requests.get(url, timeout=(5, 12), allow_redirects=False)
        if not response.is_redirect:
            response.raise_for_status()
            return response
        url = urljoin(url, response.headers["Location"])
    raise ValueError("Too many redirects")


def archive_jobs(domains, start, end, pages):
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        for domain in domains:
            if domain in ARCHIVES:
                template, article_path = ARCHIVES[domain]
                for page in range(1, pages + 1):
                    yield domain, template.format(day=day, page=page), article_path


def archive_links(job, keywords):
    domain, index_url, article_path = job
    try:
        response = fetch_page(index_url, (domain,))
    except (requests.RequestException, ValueError):
        return None
    soup = BeautifulSoup(response.content, "html.parser")
    matches = {}
    for link in soup.select("h2 a[href], h3 a[href], h4 a[href], a:has(h2), a:has(h3)"):
        url = urljoin(response.url, link.get("href", ""))
        title = link.get_text(" ", strip=True)
        if allowed_url(url, (domain,)) and article_path.search(urlsplit(url).path) and keywords.search(title):
            matches[url] = index_url
    return matches


def monthly_windows(start, end):
    while start <= end:
        last = min(end, start.replace(day=monthrange(start.year, start.month)[1]))
        yield start, last
        start = last + timedelta(days=1)


def search_links(domains, queries, start, end, pages, token):
    for first, last in monthly_windows(start, end):
        for domain in domains:
            for term in queries:
                query = f"site:{domain} {term}"
                for offset in range(pages):
                    response = requests.get(
                        BRAVE_SEARCH,
                        headers={"X-Subscription-Token": token},
                        params={"q": query, "freshness": f"{first}to{last}",
                                "count": 20, "offset": offset, "result_filter": "web"},
                        timeout=20,
                    )
                    response.raise_for_status()
                    payload = response.json()
                    provenance = f"{query} [{first} to {last}]"
                    for result in payload.get("web", {}).get("results", []):
                        url = result.get("url", "")
                        if allowed_url(url, (domain,)):
                            yield url, provenance
                    if not payload.get("query", {}).get("more_results_available"):
                        break


def article_metadata(soup):
    dates = []
    for meta in soup.find_all("meta", content=True):
        key = meta.get("property") or meta.get("name") or meta.get("itemprop") or ""
        if key.lower() in PUBLISHED_META:
            dates.append(meta["content"])
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            nodes = [json.loads(script.string or "")]
        except ValueError:
            continue
        while nodes:
            node = nodes.pop()
            if isinstance(node, list):
                nodes.extend(reversed(node))
            elif isinstance(node, dict):
                nodes.extend(node.get(key) for key in ("@graph", "mainEntity"))
                if node.get("datePublished"):
                    if str(node.get("isAccessibleForFree", "")).lower() == "false":
                        return None
                    dates.append(node["datePublished"])
    for value in dates:
        if not isinstance(value, str) or not re.match(r"^\d{4}[-/]\d{2}[-/]\d{2}", value):
            continue
        try:
            stamp = isoparse(value[:10].replace("/", "-") + value[10:])
        except (ValueError, OverflowError):
            continue
        return stamp.astimezone(WIB) if stamp.utcoffset() is not None else stamp.replace(tzinfo=WIB)
    return None


def url_key(url):
    """Ignore tracking and amp suffixes while retaining query-based article IDs."""
    parsed = urlsplit(url)
    path = parsed.path.rstrip("/").removesuffix("/amp") or "/"
    query = sorted(
        (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in {"fbclid", "gclid"}
    )
    return (parsed.hostname or "").removeprefix("www."), path, urlencode(query)


def extract_candidate(item, domains, keywords, start, end, topic):
    url, discoveries = item
    try:
        response = fetch_page(url, domains)
    except (requests.RequestException, ValueError):
        return "fetch_failed", None
    soup = BeautifulSoup(response.content, "html.parser")
    stamp = article_metadata(soup)
    if stamp is None or not start <= stamp.date() <= end:
        return "date_missing_or_outside_range", None
    canonical = soup.select_one('link[rel="canonical"][href]')
    canonical_url = urljoin(response.url, canonical["href"]) if canonical else response.url
    if allowed_url(canonical_url, domains):
        url = canonical_url
    else:
        url = response.url
    url = urlunsplit(urlsplit(url)._replace(fragment=""))
    host = urlsplit(url).hostname.removeprefix("www.")
    title = extract_title(response.text, url)
    content = extract_clean_article_text(response.text, host)
    if not title or not content or len(content) < MIN_BODY_CHARS or not keywords.search(f"{title}\n{content}"):
        return "unrelated_or_no_body", None
    row = build_topic_record(url, title, content, topic, host, stamp.isoformat())
    row["discovery_queries"] = sorted(discoveries)
    return "accepted", row


def run_backfill(args):
    start, end = args.start_date, args.end_date
    if start > end or min(args.archive_pages, args.workers) < 1 or not 1 <= args.search_pages <= 10:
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
    archive = [] if args.no_archive else list(archive_jobs(domains, start, end, args.archive_pages))
    if not (archive or args.query or args.search_results):
        raise ValueError("Select a supported archive portal, --query, or --search-results")
    token = os.environ.get("BRAVE_SEARCH_API_KEY")
    if args.query and not token:
        raise ValueError("--query requires BRAVE_SEARCH_API_KEY. Use --search-results to import a JSONL instead.")
    topic = config.topic.id
    default = config.get_output_path()
    output = Path(args.output) if args.output else default.with_name(f"{default.stem}-{start}_to_{end}.jsonl")
    candidates = {}

    def add(url, discovery):
        if allowed_url(url, domains):
            item = candidates.setdefault(url_key(url), (url, set()))
            item[1].add(discovery)

    if args.search_results:
        with args.search_results.open(encoding="utf-8-sig") as source:
            for line in source:
                if line.strip():
                    hit = json.loads(line)
                    for origin in hit["queries"]:
                        add(hit["url"], origin)
    if args.query:
        for url, origin in search_links(domains, args.query, start, end, args.search_pages, token):
            add(url, origin)
    failures = 0
    counts = Counter()
    records = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for links in pool.map(lambda job: archive_links(job, headline_match), archive):
            if links is None:
                failures += 1
                continue
            for url, origin in links.items():
                add(url, origin)
        results = pool.map(
            lambda item: extract_candidate(item, domains, keywords, start, end, topic),
            candidates.values(),
        )
        if output.exists():
            with output.open(encoding="utf-8") as previous:
                for line in previous:
                    row = json.loads(line)
                    if row.get("topic") != topic or not start <= isoparse(row["publish_date"]).date() <= end:
                        raise ValueError(f"Existing output belongs to another topic or date range: {output}")
                    records[url_key(row["url"])] = row
        for status, row in results:
            counts[status] += 1
            if row:
                key = url_key(row["url"])
                old = records.get(key, {})
                row["discovery_queries"] = sorted(set(old.get("discovery_queries", [])) | set(row["discovery_queries"]))
                records[key] = row

    output.parent.mkdir(parents=True, exist_ok=True)
    content_index = {}
    for row in sorted(records.values(), key=lambda row: (row["publish_date"], row["url"])):
        normalized = " ".join(row["content"].split()).casefold()
        digest = sha256(normalized.encode("utf-8")).digest()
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
    return {"output": str(output), "articles": len(content_index), "candidates": len(candidates),
            "archive_pages": len(archive), "archive_failures": failures, "article_status": dict(counts)}
