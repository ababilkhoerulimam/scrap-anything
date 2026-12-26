"""Canonical URL and content keys, plus the JSONL merge built on them."""

from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Dict, Iterable, List, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit


def url_key(url: str) -> Tuple[str, str, str]:
    """Ignore tracking and amp suffixes while retaining query-based article IDs."""
    parsed = urlsplit(url or "")
    path = parsed.path.rstrip("/").removesuffix("/amp") or "/"
    query = sorted(
        (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in {"fbclid", "gclid"}
    )
    return (parsed.hostname or "").removeprefix("www."), path, urlencode(query)


def content_key(content: str) -> str:
    """SHA-256 of whitespace- and case-normalized body text, stable across processes."""
    normalized = " ".join((content or "").split()).casefold()
    return sha256(normalized.encode("utf-8")).hexdigest()


def _iter_jsonl(path: Path) -> Iterable[Dict[str, Any]]:
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict):
                yield record


def dedupe_records(
    records: Iterable[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """Deduplicates records by canonical URL and normalized content.

    On a URL collision the longer body wins. Records are emitted in
    (publish_date, url) order so the result does not depend on worker finish
    order. Empty bodies are never content-deduplicated.
    """
    by_url: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    url_dupes = 0
    for record in records:
        url = str(record.get("url") or "")
        if not url:
            continue
        key = url_key(url)
        old = by_url.get(key)
        if old is None:
            by_url[key] = record
            continue
        url_dupes += 1
        if len(str(record.get("content") or "")) > len(str(old.get("content") or "")):
            by_url[key] = record
    ordered = sorted(
        by_url.values(),
        key=lambda record: (str(record.get("publish_date") or ""), str(record.get("url") or "")),
    )
    seen_content = set()
    kept: List[Dict[str, Any]] = []
    content_dupes = 0
    for record in ordered:
        content = str(record.get("content") or "")
        if content.strip():
            digest = content_key(content)
            if digest in seen_content:
                content_dupes += 1
                continue
            seen_content.add(digest)
        kept.append(record)
    return kept, {"articles": len(kept), "url_dupes": url_dupes, "content_dupes": content_dupes}


def merge_jsonl_files(input_paths: Iterable[Any], output_path: Any) -> Dict[str, Any]:
    """Merges JSONL files into output_path, deduplicated and written atomically."""
    output = Path(output_path)
    records: List[Dict[str, Any]] = []
    for path in (Path(p) for p in input_paths):
        if path.exists():
            records.extend(_iter_jsonl(path))
    kept, stats = dedupe_records(records)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as directory:
        staged = Path(directory) / output.name
        with staged.open("w", encoding="utf-8") as target:
            for record in kept:
                target.write(json.dumps(record, ensure_ascii=False) + "\n")
        staged.replace(output)
    return {"status": "success", "output": str(output), **stats}
