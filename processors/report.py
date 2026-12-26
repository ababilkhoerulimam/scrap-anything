"""Dataset report written next to every JSONL output the engine produces."""

from collections import Counter
import json
import statistics
from pathlib import Path
from typing import Any, Dict

from processors.dedup import content_key


def report_path_for(dataset_path) -> Path:
    return Path(dataset_path).with_suffix(".report.json")


def build_report(dataset_path, window_start: str = "", window_end: str = "") -> Dict[str, Any]:
    path = Path(dataset_path)
    articles = 0
    by_month = Counter()
    by_domain = Counter()
    quality = Counter()
    date_status = Counter()
    chars = []
    dates = []
    seen_content = set()
    content_dupes = 0
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if not isinstance(record, dict):
                continue
            articles += 1
            published = str(record.get("publish_date") or "")
            by_month[published[:7] if len(published) >= 7 else ""] += 1
            by_domain[str(record.get("portal") or "")] += 1
            quality[str(record.get("quality") or "")] += 1
            date_status[str(record.get("date_status") or "")] += 1
            content = str(record.get("content") or "")
            chars.append(len(content))
            if content.strip():
                digest = content_key(content)
                if digest in seen_content:
                    content_dupes += 1
                seen_content.add(digest)
            if published:
                dates.append(published)
    return {
        "dataset": str(path),
        "window_wib": [window_start, window_end] if (window_start or window_end) else [],
        "articles": articles,
        "by_month": dict(sorted(by_month.items())),
        "by_domain": dict(by_domain.most_common()),
        "quality": dict(quality),
        "date_status": dict(date_status),
        "content_chars": {
            "min": min(chars) if chars else 0,
            "median": int(statistics.median(chars)) if chars else 0,
            "max": max(chars) if chars else 0,
            "total": sum(chars),
        },
        "date_range": [min(dates) if dates else "", max(dates) if dates else ""],
        "content_dupes": content_dupes,
    }


def write_report(
    dataset_path,
    window_start: str = "",
    window_end: str = "",
    report_path=None,
) -> Dict[str, Any]:
    report = build_report(dataset_path, window_start=window_start, window_end=window_end)
    target = Path(report_path) if report_path else report_path_for(dataset_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=1)
    tmp.replace(target)
    return report
