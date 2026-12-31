"""Report which editions were queried and which produced verified articles."""

from collections import Counter, defaultdict
import csv
from datetime import date, timedelta
import io
import json

from processors.dedup import url_key
from scripts.historical_discovery import atomic_lines


def classify_edition(attempts, verified):
    if verified:
        return "verified"
    if any(attempt.get("limit_reached") for attempt in attempts):
        return "checked_limit_reached"
    if any(attempt.get("article_candidates", 0) for attempt in attempts):
        return "checked_with_candidates"
    if any(attempt["status"] == 200 for attempt in attempts):
        return "checked_empty"
    if any(attempt["status"] in (401, 403, 429, "robots_unavailable_or_restricted") for attempt in attempts):
        return "access_limited"
    return "check_failed" if attempts else "unscanned"


def run_edition_coverage(args):
    if args.start_date > args.end_date or args.out.suffix.lower() != ".csv":
        raise ValueError("Select a valid date range and a .csv output")
    report_path = args.out.with_suffix(".report.json")
    outputs = {args.out.resolve(), report_path.resolve()}
    if any(path.resolve() in outputs for path in (*args.evidence, *args.verified)):
        raise ValueError("Coverage output must differ from its inputs")
    events = defaultdict(list)
    verified = defaultdict(set)
    article_checks = defaultdict(dict)
    for source in args.evidence:
        payload = json.loads(source.read_text(encoding="utf-8-sig"))
        for attempt in payload["editions"]:
            publisher = attempt.get("publisher") or ("kompas.com" if attempt.get("prefix", "").startswith("www.kompas.com/") else None)
            if not publisher:
                raise ValueError(f"Edition evidence lacks a publisher: {source}")
            key = publisher, attempt.get("scope", "day"), date.fromisoformat(attempt["edition_date"])
            events[key].append(attempt)
    for source in args.verified:
        with source.open(encoding="utf-8-sig") as handle:
            for line in handle:
                if not line.strip():
                    continue
                row = json.loads(line)
                evidence_date = row.get("publish_date") or row.get("date_hint")
                if evidence_date:
                    day = date.fromisoformat(evidence_date[:10])
                    token = url_key(row["url"])
                    article_checks[row["domain"], "day", day][token] = row["status"]
                    article_checks[row["domain"], "year", date(day.year, 1, 1)][token] = row["status"]
                if row["status"] == "accepted":
                    day = date.fromisoformat(row["publish_date"][:10])
                    key = row["domain"], "day", day
                    verified[key].add(url_key(row["canonical_url"]))
                    verified[row["domain"], "year", date(day.year, 1, 1)].add(url_key(row["canonical_url"]))
    publishers = sorted(set(args.portal) or {key[0] for key in (*events, *verified)})
    target_days = (args.end_date - args.start_date).days + 1
    keys = {(publisher, "day", args.start_date + timedelta(days=offset))
            for offset in range(target_days) for publisher in publishers}
    keys |= {key for key in events if key[0] in publishers and key[1] == "year"
             and args.start_date.year <= key[2].year <= args.end_date.year}
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(("publisher", "scope", "period", "status", "attempts", "latest_response",
                     "largest_candidate_count", "verified_articles", "result_limit_reached",
                     "article_urls_checked", "article_login_required"))
    by_scope = defaultdict(Counter)
    for key in sorted(keys):
        publisher, scope, day = key
        attempts = events.get(key, [])
        count = len(verified.get(key, ()))
        status = classify_edition(attempts, count)
        by_scope[scope][status] += 1
        article_statuses = article_checks[key].values()
        writer.writerow((publisher, scope, day, status, sum(item.get("request_attempts", 1) for item in attempts),
                         attempts[-1]["status"] if attempts else "",
                         max((item.get("article_candidates", 0) for item in attempts), default=0),
                         count, any(item.get("limit_reached") for item in attempts),
                         sum(value != "skipped_url_date_hint" for value in article_statuses),
                         sum(value == "publisher_login_required" for value in article_statuses)))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    atomic_lines(args.out, output.getvalue().splitlines())
    result = {"coverage": str(args.out), "publishers": publishers, "rows": len(keys),
              "status_by_scope": {key: dict(value) for key, value in by_scope.items()}}
    atomic_lines(report_path, (json.dumps(result, indent=2, ensure_ascii=False),))
    return {**result, "report": str(report_path)}
