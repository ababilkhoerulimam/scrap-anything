"""Classifies a URL as an article page or a listing page.

Discovery sources hand back tag, index, category, and search pages whenever the
topic keyword appears in their URL. Those pages are not articles; they used to
enter the corpus as records whose body was a pile of headlines. One classifier
shared by discovery and the fetch gate keeps both ends consistent.
"""

from typing import Final
from urllib.parse import urlparse

ARTICLE: Final = "article"
LISTING: Final = "listing"
UNKNOWN: Final = "unknown"

REASON_LISTING_PAGE: Final = "Listing page URL"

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
    return ARTICLE


def is_listing_url(url: str) -> bool:
    """True when the URL points at a tag, index, category, search, or root page."""
    return classify_url(url) == LISTING
