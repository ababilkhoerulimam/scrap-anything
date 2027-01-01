"""Classifies a URL as an article page or a listing page.

Discovery sources hand back tag, index, category, and search pages whenever the
topic keyword appears in their URL. Those pages are not articles; they used to
enter the corpus as records whose body was a pile of headlines. One classifier
shared by discovery and the fetch gate keeps both ends consistent.
"""

from typing import Final
from urllib.parse import parse_qsl, urlencode, urlparse, urlsplit, urlunsplit

ARTICLE: Final = "article"
LISTING: Final = "listing"
UNKNOWN: Final = "unknown"

REASON_LISTING_PAGE: Final = "Listing page URL"

# Query keys that mark an aggregated or paginated listing page.
_LISTING_QUERY_KEYS: Final = frozenset({"page", "paged", "s", "search", "q"})
# ?page=all is appended by normalize_portal_url to article URLs for single-page extraction.
_ARTICLE_PAGE_VALUES: Final = frozenset({"all"})

# Path segments that mark a page aggregating other articles.
_LISTING_SEGMENTS: Final = frozenset({
    "tag",
    "tags",
    "indeks",
    "index",
    "kategori",
    "category",
    "categories",
    "topik",
    "topic",
    "topics",
    "label",
    "labels",
    "search",
    "cari",
    "page",
    "author",
    "penulis",
    "redaksi",
    "arsip",
    "archive",
    "archives",
    "sitemap",
    "feed",
    "rss",
})


def classify_url(url: str) -> str:
    """Returns ARTICLE, LISTING, or UNKNOWN for one URL string."""
    if not url or not isinstance(url, str):
        return UNKNOWN
    try:
        parsed = urlparse(url.strip())
    except ValueError:
        return UNKNOWN
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return UNKNOWN
    segments = [seg for seg in parsed.path.lower().split("/") if seg]
    if not segments:
        return LISTING
    if any(seg in _LISTING_SEGMENTS for seg in segments):
        return LISTING
    for key, value in parse_qsl(parsed.query, keep_blank_values=True):
        name = key.lower()
        if name not in _LISTING_QUERY_KEYS:
            continue
        if name in {"page", "paged"} and value.strip().lower() in _ARTICLE_PAGE_VALUES:
            continue
        return LISTING
    return ARTICLE


def is_listing_url(url: str) -> bool:
    """True when the URL points at a tag, index, category, search, or root page."""
    return classify_url(url) == LISTING


_SINGLE_PAGE_QUERY: Final = frozenset({("page", "all"), ("single", "1")})


def strip_single_page_params(url: str) -> str:
    """Removes page=all and single=1 query params added for single-page extraction."""
    try:
        parts = urlsplit(url or "")
    except ValueError:
        return url
    if not parts.query:
        return url
    pairs = parse_qsl(parts.query, keep_blank_values=True)
    kept = [(key, value) for key, value in pairs if (key.lower(), value.lower()) not in _SINGLE_PAGE_QUERY]
    if len(kept) == len(pairs):
        return url
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(kept), parts.fragment))
