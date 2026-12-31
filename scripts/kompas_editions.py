"""Enumerate public Wayback captures under Kompas's legacy edition paths."""

from datetime import date, timedelta
import json
from time import sleep
from urllib.parse import urlsplit, urlunsplit

import requests

from processors.dedup import url_key
from processors.wayback import cdx_url, parse_cdx
from scripts.historical_discovery import LEGACY_KOMPAS, atomic_lines, date_hint
from scripts.topic_backfill import allowed_url


def edition_prefix(day):
    return f"www.kompas.com/kompas-cetak/{day:%y%m}/{day:%d}/"


def edition_candidates(day, captures):
    for row in captures:
        original = row["original"]
        if not allowed_url(original, ("kompas.com",)):
            continue
        parsed = urlsplit(original)
        if (not LEGACY_KOMPAS.fullmatch(parsed.path) or date_hint(original, "kompas.com") != day
                or parsed.path.rsplit("/", 1)[-1].lower() in {"index.htm", "index.html"}):
            continue
        original = urlunsplit(parsed._replace(netloc=parsed.hostname, fragment=""))
        stamp = row["timestamp"]
        yield {
            "url": original, "date_hint": day.isoformat(), "wayback_timestamp": stamp,
            "queries": [f"kompas-edition:{day.isoformat()}", f"wayback:{stamp[:8]}"],
        }


def requested_editions(explicit, start, end, step):
    if step < 1 or bool(start) != bool(end) or (start and start > end):
        raise ValueError("Provide a valid edition date range and positive step")
    days = set(explicit)
    if start:
        days.update(start + timedelta(days=offset) for offset in range(0, (end - start).days + 1, step))
    if not days:
        raise ValueError("Select --edition-date or an edition date range")
    return sorted(days)


def run_kompas_editions(args):
    days = requested_editions(args.edition_date, args.edition_start, args.edition_end, args.step)
    end = args.capture_end or date.today()
    if args.limit < 1 or args.delay < 0 or args.timeout <= 0:
        raise ValueError("Invalid CDX request limit, delay or timeout")
    if any(day.year < 1990 or day.year > 2089 or max(day, args.capture_start or day) > end for day in days):
        raise ValueError("Edition dates must fit the legacy path format and precede the capture deadline")
    entries = {}
    outcomes = []
    directory = args.out.with_suffix(".state") / "kompas_editions"
    directory.mkdir(parents=True, exist_ok=True)
    with requests.Session() as session:
        for day in days:
            prefix = edition_prefix(day)
            start = max(day, args.capture_start or day)
            checkpoint = directory / f"{day}_{start}_{end}_{args.limit}.json"
            if args.resume and checkpoint.exists():
                saved = json.loads(checkpoint.read_text(encoding="utf-8"))
            else:
                saved = None
            if saved and not (args.retry_failed and saved["outcome"]["status"] != 200):
                outcome, candidates = saved["outcome"], saved["candidates"]
            else:
                query = cdx_url(prefix, start, end, args.limit, match_type="prefix")
                outcome = {"edition_date": day.isoformat(), "prefix": prefix, "publisher": "kompas.com",
                           "source": "wayback_edition_prefix",
                           "request_attempts": 1 + (saved["outcome"].get("request_attempts", 1) if saved else 0)}
                candidates = []
                try:
                    response = session.get(query, timeout=(4, args.timeout))
                    outcome["status"] = response.status_code
                    if response.ok:
                        captures = parse_cdx(response.content)
                        candidates = list(edition_candidates(day, captures))
                        outcome.update({"captures": len(captures), "article_candidates": len(candidates),
                                        "limit_reached": len(captures) >= args.limit})
                except requests.RequestException as exc:
                    outcome["status"] = type(exc).__name__
                atomic_lines(checkpoint, (json.dumps({"outcome": outcome, "candidates": candidates}),))
                print(f"edition={day} status={outcome['status']} candidates={len(candidates)}", flush=True)
                sleep(args.delay)
            outcomes.append(outcome)
            for row in sorted(candidates, key=lambda item: item["wayback_timestamp"]):
                entries.setdefault(url_key(row["url"]), row)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    atomic_lines(args.out, (json.dumps(row, ensure_ascii=False) for row in entries.values()))
    summary = {"manifest": str(args.out), "editions_checked": len(days), "candidates": len(entries)}
    report = args.out.with_suffix(".report.json")
    atomic_lines(report, (json.dumps({**summary, "editions": outcomes}, indent=2),))
    return {**summary, "report": str(report)}
