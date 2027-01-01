"""Canonical harvest record shapes and the JSONL sink shared by all workers."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from processors.crawl_frontier import is_terminal
from processors.cleaner import normalize_timestamp

logger = logging.getLogger("record_writer")

PROGRESS_EVERY = 50

SCHEMA_VERSION = 2
DATE_STATUS_OK = "ok"
DATE_STATUS_MISSING = "missing"
DATE_STATUS_OUTSIDE = "outside_window"

# Deprecated name, kept so existing configs and callers still resolve. It no
# longer gates anything: quality comes from the body's shape (content_policy),
# and the only length gate is MIN_BODY_CHARS. Only build_news_record and
# build_topic_record still consult it, as a fallback for callers that pass no
# quality at all.
MIN_QUALITY_CHARS = 1000


def _utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_portal(portal: str, url: str = "") -> str:
    """Returns the article host without www.; falls back to the passed portal."""
    host = urlparse(url).netloc if url else ""
    if not host:
        raw = (portal or "").strip().lower()
        if "://" in raw:
            raw = urlparse(raw).netloc
        host = raw.split("/")[0].split(":")[0]
    host = host.lower().split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    return host


WIB = timezone(timedelta(hours=7))


def _wib_day(value: str) -> str:
    """Returns the WIB calendar day for a timestamp; window bounds are WIB dates."""
    normalized = normalize_timestamp(value) or value
    text = str(normalized).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text[:10]
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(WIB).date().isoformat()


def _date_status(publish_date: Optional[str], window_start: str, window_end: str) -> str:
    if not publish_date or not str(publish_date).strip():
        return DATE_STATUS_MISSING
    if window_start or window_end:
        day = _wib_day(str(publish_date).strip())
        if (window_start and day < window_start) or (window_end and day > window_end):
            return DATE_STATUS_OUTSIDE
    return DATE_STATUS_OK


def quality_of(content_chars: int, min_quality_chars: int = MIN_QUALITY_CHARS) -> str:
    """Legacy length rule: labels a body "ok" or "low" by character count.

    Kept for record builders that are handed no quality. New code should call
    content_policy.shape_decision, which reads the body instead of its size.
    """
    return "low" if content_chars < min_quality_chars else "ok"


def build_record(
    url: str,
    title: Optional[str],
    content: str,
    topic_id: str = "",
    portal: str = "",
    publish_date: Optional[str] = None,
    archive_date: Optional[str] = None,
    backend: str = "",
    quality: Optional[str] = None,
    content_chars: int = 0,
    discovery_source: str = "",
    window_start: str = "",
    window_end: str = "",
) -> Dict[str, Any]:
    """Single canonical record shape shared by every harvester and backfill.

    `portal` is always the article's host with any leading www. removed, so
    records from sitemap, WP-REST, archive, and tag discovery land in the same
    bucket. `date_status` reports whether publish_date is present and inside the
    optional window (ISO YYYY-MM-DD bounds).
    """
    chars = content_chars or len(content)
    return {
        "schema_version": SCHEMA_VERSION,
        "url": url,
        "title": title or "",
        "content": content,
        "topic": topic_id or "",
        "portal": normalize_portal(portal, url),
        "publish_date": publish_date or "",
        "archive_date": archive_date or "",
        "backend": backend or "",
        "quality": quality or quality_of(chars),
        "content_chars": chars,
        "harvested_at": _utc_stamp(),
        "discovery_source": discovery_source or "",
        "date_status": _date_status(publish_date, window_start, window_end),
    }


def build_news_record(
    url: str,
    title: Optional[str],
    published_date: Optional[str],
    archive_date: Optional[str],
    content: str,
    backend: str,
    quality: Optional[str] = None,
    content_chars: int = 0,
    discovery_source: str = "",
    window_start: str = "",
    window_end: str = "",
) -> Dict[str, Any]:
    """Backfill entry point kept as a thin wrapper over build_record."""
    return build_record(
        url=url,
        title=title,
        content=content,
        publish_date=published_date,
        archive_date=archive_date,
        backend=backend,
        quality=quality,
        content_chars=content_chars,
        discovery_source=discovery_source,
        window_start=window_start,
        window_end=window_end,
    )


def build_topic_record(
    url: str,
    title: Optional[str],
    content: str,
    topic_id: str,
    portal: str,
    publish_date: Optional[str],
    quality: Optional[str] = None,
    content_chars: int = 0,
    backend: str = "",
    discovery_source: str = "",
    window_start: str = "",
    window_end: str = "",
    archive_date: Optional[str] = None,
) -> Dict[str, Any]:
    """Topic harvester entry point kept as a thin wrapper over build_record."""
    return build_record(
        url=url,
        title=title,
        content=content,
        topic_id=topic_id,
        portal=portal,
        publish_date=publish_date,
        archive_date=archive_date,
        backend=backend,
        quality=quality,
        content_chars=content_chars,
        discovery_source=discovery_source,
        window_start=window_start,
        window_end=window_end,
    )


class JsonlSink:
    """Append-only JSONL writer that keeps the frontier in step with the file."""

    def __init__(
        self,
        handle,
        frontier,
        label: str,
        output_name: str,
        total: Optional[int] = None,
        progress_every: int = PROGRESS_EVERY,
    ):
        self._handle = handle
        self._frontier = frontier
        self._label = label
        self._output_name = output_name
        self._total = total
        self._progress_every = progress_every
        self._file_lock = asyncio.Lock()
        self._db_lock = asyncio.Lock()
        self.count = 0

    async def emit(self, record: Dict[str, Any], frontier_url: Optional[str] = None) -> None:
        url = frontier_url or record["url"]
        async with self._file_lock:
            self._handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._handle.flush()
            self.count += 1
            written = self.count
        async with self._db_lock:
            self._frontier.mark_completed(url)
        if written % self._progress_every == 0:
            await self.flush()
            logger.info("%s Harvested %s%s articles -> %s", self._label, written, self._progress_suffix(), self._output_name)

    async def fail(self, url: str, reason: str) -> None:
        """Records a failed fetch, terminal or retryable.

        This is the only place that decides terminality. A 404 and a rejected
        body shape describe the page, so retrying them spends requests to get
        the same answer; everything else keeps its retry budget.
        """
        async with self._db_lock:
            if is_terminal(reason):
                self._frontier.mark_dead(url, reason)
            else:
                self._frontier.mark_failed(url, error=reason)

    async def flush(self) -> None:
        async with self._file_lock:
            self._handle.flush()
        async with self._db_lock:
            self._frontier.flush()

    def _progress_suffix(self) -> str:
        return "" if self._total is None else "/" + str(self._total)
