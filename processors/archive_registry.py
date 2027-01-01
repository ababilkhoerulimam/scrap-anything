"""Data-driven registry of dated news archive index pages.

Each entry in config/portal_archives.json maps a portal domain to the index
page that lists every article published on one day, the URL pattern that
separates articles from navigation, and the pagination cap. Both the backfill
CLI and topic discovery read this registry instead of hardcoding portals.

Entry fields:
  discovery_mode "index" (default; needs template_url), "wayback" (needs
                 only article_regex; candidates come from the Wayback CDX CLI),
                 "wordpress" (public WP REST enumeration), "sitemap" (sitemap
                 archive crawl), "google_news" (RSS sharded fallback), or
                 "manual" (documented gap; skipped by automated discovery)
  template_url   page template; {day:%Y-%m-%d} and {page} are filled per request
  article_regex  regex matched against the article URL path; optional for
                 wordpress/sitemap/google_news/manual
  max_pages      pagination ceiling per day (stops earlier on an empty page)
  date_in_url    article URLs carry the publication date (YYYY/MM/DD or a
                 compact YYYYMMDDHHMMSS timestamp)
  method         HTTP method for the index page (GET by default, POST when set)
  form_template  urlencoded form body template for POST indexes
  earliest_year  oldest year the index still lists articles for; days before
                 it are skipped instead of fetched
  wp_api_base    explicit WordPress REST base (defaults to https://<domain>/wp-json/)
  sitemap_url    explicit sitemap URL (defaults to robots.txt + common paths)
  rate_limit_rps requests per second ceiling for this portal (0 = no extra delay)
  enabled        false keeps the entry documented but skips automated discovery
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Dict, Optional
from urllib.parse import parse_qsl, urlsplit

logger = logging.getLogger("archive_registry")

ARCHIVES_PATH = Path("config/portal_archives.json")
DISCOVERY_MODES = frozenset({"index", "wayback", "wordpress", "sitemap", "google_news", "manual"})
REGEX_REQUIRED_MODES = frozenset({"index", "wayback"})

_DATE_PATH_RE = re.compile(r"/((?:19|20)\d\d)[/-](\d{2})[/-](\d{2})(?:/|$)")
_DATE_COMPACT_RE = re.compile(r"/((?:19|20)\d\d)(\d{2})(\d{2})\d{6}-")


@dataclass(frozen=True)
class ArchiveSpec:
    domain: str
    template_url: str
    article_regex: re.Pattern
    max_pages: int = 1
    date_in_url: bool = False
    method: str = "GET"
    form_template: str = ""
    earliest_year: Optional[int] = None
    discovery_mode: str = "index"
    wp_api_base: str = ""
    sitemap_url: str = ""
    rate_limit_rps: float = 0.0
    enabled: bool = True

    @property
    def allows_discovery(self) -> bool:
        return self.enabled and self.discovery_mode != "manual"

    def page_url(self, day: date, page: int) -> str:
        return self.template_url.format(day=day, page=page)

    def form_data(self, day: date, page: int) -> Optional[Dict[str, str]]:
        if self.method != "POST":
            return None
        body = self.form_template.format(day=day, page=page)
        return dict(parse_qsl(body, keep_blank_values=True))


def article_date(url: str, spec: ArchiveSpec) -> Optional[date]:
    """Publication date read from an article URL when the portal puts it there."""
    if not spec.date_in_url:
        return None
    path = urlsplit(url).path
    for pattern in (_DATE_PATH_RE, _DATE_COMPACT_RE):
        match = pattern.search(path)
        if match:
            try:
                return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
            except ValueError:
                continue
    return None


def load_archive_registry(path: Optional[Path] = None) -> Dict[str, ArchiveSpec]:
    """Loads verified archive specs keyed by lowercase domain; bad entries are skipped."""
    registry_path = Path(path) if path else ARCHIVES_PATH
    try:
        raw = json.loads(registry_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("archive registry unreadable path=%s err=%s", registry_path, exc)
        return {}
    if not isinstance(raw, dict):
        logger.warning("archive registry must be a JSON object path=%s", registry_path)
        return {}
    specs: Dict[str, ArchiveSpec] = {}
    for domain, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        discovery_mode = str(entry.get("discovery_mode", "index")).strip().lower()
        if discovery_mode not in DISCOVERY_MODES:
            logger.warning("archive registry entry skipped domain=%s err=discovery_mode", domain)
            continue
        try:
            template_url = str(entry.get("template_url", "")).strip()
            raw_regex = entry.get("article_regex")
            if raw_regex is None:
                if discovery_mode in REGEX_REQUIRED_MODES:
                    raise KeyError("article_regex")
                article_regex = re.compile(r"")
            else:
                article_regex = re.compile(str(raw_regex), re.I)
        except (KeyError, re.error) as exc:
            logger.warning("archive registry entry skipped domain=%s err=%s", domain, exc)
            continue
        if discovery_mode == "index" and (not template_url or "://" not in template_url):
            logger.warning("archive registry entry skipped domain=%s err=template_url", domain)
            continue
        method = str(entry.get("method", "GET")).upper()
        form_template = str(entry.get("form_template", ""))
        if method == "POST" and not form_template:
            logger.warning("archive registry entry skipped domain=%s err=form_template", domain)
            continue
        page_default = {"wordpress": 100, "sitemap": 200}.get(discovery_mode, 1)
        try:
            max_pages = max(1, int(entry.get("max_pages", page_default)))
        except (TypeError, ValueError):
            max_pages = page_default
        try:
            rate_limit_rps = max(0.0, float(entry.get("rate_limit_rps", 0.0)))
        except (TypeError, ValueError):
            rate_limit_rps = 0.0
        earliest_year = entry.get("earliest_year")
        if earliest_year is not None:
            try:
                earliest_year = int(earliest_year)
            except (TypeError, ValueError):
                earliest_year = None
        specs[domain.strip().lower()] = ArchiveSpec(
            domain=domain.strip().lower(),
            template_url=template_url,
            article_regex=article_regex,
            max_pages=max_pages,
            date_in_url=bool(entry.get("date_in_url", False)),
            method=method,
            form_template=form_template,
            earliest_year=earliest_year,
            discovery_mode=discovery_mode,
            wp_api_base=str(entry.get("wp_api_base", "")).strip(),
            sitemap_url=str(entry.get("sitemap_url", "")).strip(),
            rate_limit_rps=rate_limit_rps,
            enabled=bool(entry.get("enabled", True)),
        )
    return specs
