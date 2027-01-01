"""Topic discovery sources beyond sitemap: WordPress REST search and tag pages.

Both sources honour the topic's explicit date window: WP-REST asks the server
for posts between after/before, tag pages drop cards dated outside the window
and stop paginating once a page's dates are older than the window start.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta
from typing import Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote, urlencode, urljoin, urlsplit

from bs4 import BeautifulSoup

from channels.portal_news import normalize_portal_url
from processors.archive_registry import ArchiveSpec, article_date
from processors.cleaner import normalize_timestamp
from processors.http_client import default_http_client
from processors.url_filters import is_listing_url

logger = logging.getLogger("discovery")

TAG_PAGE_LIMIT = 60

_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "mei": 5, "may": 5, "jun": 6, "jul": 7,
    "agu": 8, "agt": 8, "aug": 8, "sep": 9, "okt": 10, "oct": 10, "nov": 11,
    "des": 12, "dec": 12,
}
_DATE_TEXT_RE = re.compile(
    r"(\d{1,2})\s+(Jan|Feb|Mar|Apr|Mei|May|Jun|Jul|Agu|Agt|Aug|Sep|Okt|Oct|Nov|Des|Dec)[a-z]*\s+(\d{4})",
    re.I,
)
_DATE_URL_RE = re.compile(r"/(20\d\d)[/-](\d{2})[/-](\d{2})(?:/|$)")
_SKIP_PATH = re.compile(
    r"/(?:tags?|topik|search|indeks|author|penulis|kategori|category|foto|video|galeri)(?:/|$)", re.I
)
_ARTICLE_HINT = re.compile(
    r"/(?:read|d-\d+|berita|news|artikel|detail|posts?)/|/(?:20\d\d)[/-]\d{2}[/-]\d{2}/|\.html?$",
    re.I,
)


def keyword_pattern(keywords: Sequence[str]) -> Optional[re.Pattern]:
    """Whole-term keyword matcher shared by tag card filtering."""
    terms = sorted(
        {str(k).strip().lower() for k in keywords if str(k).strip()},
        key=len,
        reverse=True,
    )
    if not terms:
        return None
    return re.compile(r"(?<!\w)(?:" + "|".join(re.escape(t) for t in terms) + r")(?!\w)", re.I)


def slugify_keyword(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")


def derive_tag_slugs(
    keywords: Sequence[str],
    configured: Sequence[str] = (),
    topic_name: str = "",
) -> List[str]:
    """Explicit slugs win; otherwise slugify topic name and keywords, deduplicated."""
    if configured:
        result: List[str] = []
        for slug in configured:
            clean = slugify_keyword(slug)
            if clean and clean not in result:
                result.append(clean)
        return result
    derived: List[str] = []
    for source in [topic_name, *keywords]:
        slug = slugify_keyword(source)
        if slug and slug not in derived:
            derived.append(slug)
    return derived


def _allowed_host(url: str, domain: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    dom = (domain or "").lower().strip().removeprefix("www.")
    return bool(host) and bool(dom) and (host == dom or host.endswith("." + dom))


def _wp_posts_endpoint(base_api_url: str) -> str:
    base = (base_api_url or "").rstrip("/")
    if not base:
        return ""
    if not base.endswith("/posts"):
        base = f"{base}/posts"
    return base


def fetch_wordpress_rest_search(
    portal: str,
    base_api_url: str,
    start_date: str,
    end_date: str,
    search_terms: Sequence[str],
    max_articles: int = 1000,
    max_pages_per_term: int = 50,
    timeout: float = 12.0,
    domain: str = "",
) -> List[Dict[str, str]]:
    """Queries WP-REST posts with search=<term> inside the explicit date window."""
    endpoint = _wp_posts_endpoint(base_api_url)
    terms: List[str] = []
    seen_terms = set()
    for term in search_terms or []:
        cleaned = str(term).strip()
        if cleaned and cleaned.lower() not in seen_terms:
            seen_terms.add(cleaned.lower())
            terms.append(cleaned)
    if not endpoint or not terms:
        return []

    allowed_domain = (domain or portal or "").strip().lower()
    if "." not in allowed_domain:
        allowed_domain = allowed_domain.replace("_", ".")

    collected: List[Dict[str, str]] = []
    seen = set()
    for term in terms:
        if max_articles > 0 and len(collected) >= max_articles:
            break
        for page in range(1, max_pages_per_term + 1):
            if max_articles > 0 and len(collected) >= max_articles:
                break
            query = (
                f"search={quote(term)}&after={start_date}T00:00:00&before={end_date}T23:59:59"
                f"&per_page=100&page={page}&_fields=link,title,date"
            )
            url = f"{endpoint}?{query}"
            try:
                status, body, _ = default_http_client.fetch(url, timeout=timeout, use_jitter=False)
            except Exception as exc:
                logger.debug("wp-rest search failed portal=%s term=%s: %s", portal, term, exc)
                break
            if status != 200 or not body:
                break
            try:
                posts = json.loads(body.decode("utf-8", "replace"))
            except ValueError:
                break
            if not isinstance(posts, list) or not posts:
                break
            for post in posts:
                if not isinstance(post, dict):
                    continue
                link = str(post.get("link") or "").strip()
                if not link or link in seen or is_listing_url(link) or not _allowed_host(link, allowed_domain):
                    continue
                seen.add(link)
                title_block = post.get("title")
                raw_title = title_block.get("rendered", "") if isinstance(title_block, dict) else ""
                title = BeautifulSoup(raw_title, "html.parser").get_text(" ", strip=True)
                pub_date = str(post.get("date") or "")
                collected.append({
                    "url": normalize_portal_url(link),
                    "title": title,
                    "published_date": normalize_timestamp(pub_date),
                    "archive_date": pub_date[:10] if len(pub_date) >= 10 else "",
                })
                if max_articles > 0 and len(collected) >= max_articles:
                    break
            if len(posts) < 100:
                break
    return collected


def _fetch_html(url: str, timeout: float = 10.0) -> Optional[str]:
    try:
        status, body, _ = default_http_client.fetch(url, timeout=timeout, use_jitter=False)
    except Exception:
        return None
    if status != 200 or not body:
        return None
    return body.decode("utf-8", "replace")


def parse_card_date(text: str) -> Optional[date]:
    if not text:
        return None
    match = _DATE_TEXT_RE.search(text)
    if match:
        try:
            return date(int(match.group(3)), _MONTHS[match.group(2).lower()[:3]], int(match.group(1)))
        except (ValueError, KeyError):
            pass
    match = _DATE_URL_RE.search(text)
    if match:
        try:
            return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            pass
    return None


def _card_date(anchor) -> Optional[date]:
    node = anchor
    for _ in range(4):
        node = node.parent
        if node is None:
            break
        found = parse_card_date(node.get_text(" ", strip=True)[:400])
        if found:
            return found
    return parse_card_date(anchor.get("href", ""))


def _tag_page_url(domain: str, slug: str, page: int) -> str:
    if domain == "detik.com":
        return f"https://www.detik.com/tag/{slug}/?sortby=time&page={page}"
    return f"https://{domain}/tag/{slug}?page={page}"


def candidate_links(
    html: str,
    base_url: str,
    domain: str,
    keyword_re: Optional[re.Pattern] = None,
) -> List[Tuple[str, str, Optional[date]]]:
    soup = BeautifulSoup(html, "html.parser")
    found: List[Tuple[str, str, Optional[date]]] = []
    for anchor in soup.find_all("a", href=True):
        href = anchor["href"].strip()
        title = anchor.get_text(" ", strip=True)
        if len(title) < 18 or not href or href.startswith(("javascript:", "#", "mailto:")):
            continue
        url = urljoin(base_url, href)
        if not _allowed_host(url, domain):
            continue
        path = urlsplit(url).path
        if _SKIP_PATH.search(path) or not _ARTICLE_HINT.search(path):
            continue
        if keyword_re and not keyword_re.search(f"{title} {path}"):
            continue
        found.append((url.split("#")[0], title, _card_date(anchor)))
    return found


def discover_tag_pages(
    domain: str,
    slugs: Sequence[str],
    start_date: str,
    end_date: str,
    keywords: Sequence[str] = (),
    max_pages: int = TAG_PAGE_LIMIT,
    max_urls: int = 5000,
) -> List[Dict[str, str]]:
    """Walks paginated tag pages and returns in-window candidate links.

    Stops a slug when a page yields no new links after the first, or when at
    least three cards on a page are dated before the window start (tag pages
    are ordered newest first). Cards with a known date outside the window are
    dropped; undated cards are kept for the fetch stage to verify.
    """
    dom = (domain or "").strip().lower().removeprefix("www.")
    keyword_re = keyword_pattern(keywords)
    page_limit = max(1, min(int(max_pages or TAG_PAGE_LIMIT), TAG_PAGE_LIMIT))
    start = date.fromisoformat(start_date[:10]) if start_date else None
    end = date.fromisoformat(end_date[:10]) if end_date else None
    collected: List[Dict[str, str]] = []
    seen = set()
    for slug in slugs or []:
        clean_slug = slugify_keyword(slug)
        if not clean_slug:
            continue
        seen_here = set()
        for page in range(1, page_limit + 1):
            if max_urls > 0 and len(collected) >= max_urls:
                return collected
            page_url = _tag_page_url(dom, clean_slug, page)
            html = _fetch_html(page_url)
            if html is None:
                break
            links = candidate_links(html, page_url, dom, keyword_re)
            new_links: List[Tuple[str, str, Optional[date]]] = []
            for url, title, listed_date in links:
                key = url.split("#")[0]
                if key in seen_here:
                    continue
                seen_here.add(key)
                if listed_date is not None:
                    if start and listed_date < start:
                        continue
                    if end and listed_date > end:
                        continue
                new_links.append((key, title, listed_date))
            for url, title, listed_date in new_links:
                if url in seen:
                    continue
                seen.add(url)
                collected.append({
                    "url": normalize_portal_url(url),
                    "title": title,
                    "published_date": listed_date.isoformat() if listed_date else "",
                })
                if max_urls > 0 and len(collected) >= max_urls:
                    return collected
            dated = [d for _, _, d in links if d is not None]
            if not new_links and page > 1:
                break
            if start and dated and len(dated) >= 3 and max(dated) < start:
                break
            if not links and page >= 3:
                break
    return collected


_ARCHIVE_SELECTOR = "h2 a[href], h3 a[href], h4 a[href], a:has(h2), a:has(h3), a.desc-text[href]"


def _fetch_index_html(
    url: str,
    form_data: Optional[Dict[str, str]] = None,
    timeout: float = 12.0,
) -> Optional[str]:
    headers = None
    data = None
    if form_data is not None:
        data = urlencode(form_data).encode("utf-8")
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
    try:
        status, body, _ = default_http_client.fetch(
            url, data=data, headers=headers, timeout=timeout, use_jitter=False
        )
    except Exception:
        return None
    if status != 200 or not body:
        return None
    return body.decode("utf-8", "replace")


def discover_archive_pages(
    domain: str,
    spec: ArchiveSpec,
    start_date: str,
    end_date: str,
    keywords: Sequence[str],
    max_pages: Optional[int] = None,
    max_urls: int = 5000,
) -> List[Dict[str, str]]:
    """Walks dated archive index pages inside the window and returns candidates.

    Each portal-day paginates until a page adds no new matching links or the
    spec.max_pages ceiling is reached. The candidate date comes from the article
    URL when the portal encodes it there, otherwise from the index day.
    """
    dom = (domain or "").strip().lower().removeprefix("www.")
    keyword_re = keyword_pattern(keywords)
    if not keyword_re or not spec.template_url or not spec.allows_discovery:
        return []
    start = date.fromisoformat(start_date[:10])
    end = date.fromisoformat(end_date[:10])
    if spec.earliest_year and start.year < spec.earliest_year:
        start = date(spec.earliest_year, 1, 1)
    cap = spec.max_pages if max_pages is None else max(1, min(int(max_pages), spec.max_pages))
    collected: List[Dict[str, str]] = []
    collected_urls = set()
    day = start
    while day <= end:
        if max_urls > 0 and len(collected) >= max_urls:
            return collected
        seen_today = set()
        for page in range(1, cap + 1):
            page_url = spec.page_url(day, page)
            html = _fetch_index_html(page_url, spec.form_data(day, page))
            if html is None:
                break
            soup = BeautifulSoup(html, "html.parser")
            new_links: List[Tuple[str, str]] = []
            for anchor in soup.select(_ARCHIVE_SELECTOR):
                href = (anchor.get("href") or "").strip()
                title = anchor.get_text(" ", strip=True)
                if not href or len(title) < 18:
                    continue
                url = urljoin(page_url, href).split("#")[0]
                if not _allowed_host(url, dom):
                    continue
                path = urlsplit(url).path
                if not spec.article_regex.search(path):
                    continue
                if not keyword_re.search(f"{title} {path}"):
                    continue
                if url not in seen_today:
                    seen_today.add(url)
                    new_links.append((url, title))
            if not new_links:
                break
            for url, title in new_links:
                if url in collected_urls:
                    continue
                collected_urls.add(url)
                published = article_date(url, spec) or day
                collected.append({
                    "url": normalize_portal_url(url),
                    "title": title,
                    "published_date": published.isoformat(),
                    "archive_date": day.isoformat(),
                })
                if max_urls > 0 and len(collected) >= max_urls:
                    return collected
        day += timedelta(days=1)
    return collected
