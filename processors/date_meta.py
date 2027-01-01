"""Publication date extraction from page metadata (meta tags and JSON-LD)."""

from datetime import datetime, timedelta, timezone
import html as html_lib
import json
import re
from typing import Any, List, Optional

from dateutil.parser import isoparse

WIB = timezone(timedelta(hours=7))
PUBLISHED_META = {
    "article:published_time", "datepublished", "dtk:publishdate",
    "pubdate", "publishdate", "publication_date", "parsely-pub-date", "dc.date.issued", "dcterms.issued",
}

_META_TAG = re.compile(r"<meta\b[^>]*>", re.I)
_ATTR = re.compile(r'([a-zA-Z_:][-a-zA-Z0-9_:.]*)\s*=\s*(?:"([^"]*)"|\'([^\']*)\')')
_LD_BLOCK = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.I | re.S,
)
_DATE_PREFIX = re.compile(r"^\d{4}[-/]\d{2}[-/]\d{2}")


def parse_published_date(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not _DATE_PREFIX.match(value):
        return None
    try:
        stamp = isoparse(value[:10].replace("/", "-") + value[10:])
        return stamp.astimezone(WIB) if stamp.utcoffset() is not None else stamp.replace(tzinfo=WIB)
    except (ValueError, OverflowError):
        return None


def _utc_z(stamp: datetime) -> str:
    return stamp.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _jsonld_dates(payload: Any) -> Optional[List[str]]:
    """Collects datePublished values; None means the article is paywalled."""
    dates: List[str] = []
    nodes = [payload]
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
    return dates


def article_metadata(soup) -> Optional[datetime]:
    """Returns the page's publication datetime in WIB from a BeautifulSoup tree."""
    dates = []
    for meta in soup.find_all("meta", content=True):
        key = meta.get("property") or meta.get("name") or meta.get("itemprop") or ""
        if key.lower() in PUBLISHED_META:
            dates.append(meta["content"])
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            payload = json.loads(script.string or "")
        except ValueError:
            continue
        found = _jsonld_dates(payload)
        if found is None:
            return None
        dates.extend(found)
    dates.extend(tag["datetime"] for tag in soup.select('time[itemprop="datePublished"][datetime]'))
    for value in dates:
        stamp = parse_published_date(value)
        if stamp is not None:
            return stamp
    return None


def published_date_from_html(html: str) -> str:
    """Returns the ISO publication datetime from meta tags or JSON-LD, or ""."""
    if not html:
        return ""
    dates: List[str] = []
    for tag in _META_TAG.finditer(html):
        attrs = {}
        for match in _ATTR.finditer(tag.group(0)):
            value = match.group(2) if match.group(2) is not None else match.group(3)
            attrs[match.group(1).lower()] = html_lib.unescape(value or "")
        key = attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or ""
        if key.lower() in PUBLISHED_META and attrs.get("content"):
            dates.append(attrs["content"])
    for block in _LD_BLOCK.finditer(html):
        raw = block.group(1).strip()
        payload = None
        for candidate in (raw, html_lib.unescape(raw)):
            try:
                payload = json.loads(candidate)
                break
            except ValueError:
                continue
        if payload is None:
            continue
        found = _jsonld_dates(payload)
        if found is None:
            return ""
        dates.extend(found)
    for value in dates:
        stamp = parse_published_date(value)
        if stamp is not None:
            try:
                return _utc_z(stamp)
            except (ValueError, OverflowError):
                continue
    return ""
