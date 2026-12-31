"""Verify historical candidate manifests with an incremental per-URL journal."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import csv
import io
import json
import sqlite3
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
import requests

from processors.date_meta import article_metadata, parse_published_date
from processors.dedup import url_key
from processors.wayback import parse_capture_timestamp, replay_capture, replay_url
from scripts.historical_discovery import (
    BROWSER_HEADERS, CATALOG, PublicPages, article_candidate, atomic_lines, date_hint, publication_period,
)
from scripts.topic_backfill import extract_article


RETRYABLE = {"ConnectionError", "ConnectTimeout", "ReadTimeout", "Timeout", "ChunkedEncodingError",
             "http_408", "http_425", "http_429", "http_500", "http_502", "http_503", "http_504"}


def load_candidates(paths, catalog):
    candidates = {}
    for path in paths:
        with path.open(encoding="utf-8-sig") as source:
            for line_number, line in enumerate(source, 1):
                if not line.strip():
                    continue
                item = json.loads(line)
                if not isinstance(item, dict) or not isinstance(item.get("url"), str) or not isinstance(
                    item.get("queries"), list
                ) or not all(isinstance(term, str) for term in item["queries"]):
                    raise ValueError(f"Invalid candidate at {path}:{line_number}")
                host = urlsplit(item["url"]).hostname
                if not host:
                    raise ValueError(f"Missing publisher host at {path}:{line_number}")
                domain = next((d for d in catalog if host == d or host.endswith("." + d)), host.removeprefix("www."))
                key = json.dumps(url_key(item["url"]))
                row = candidates.setdefault(key, {"url": item["url"], "queries": [], "domain": domain, "captures": {}})
                row["queries"] = sorted(set(row["queries"]) | set(item["queries"]))
                hint = parse_published_date(item.get("date_hint"))
                derived = date_hint(item["url"], domain)
                verified = parse_published_date(item.get("verified_publication_date"))
                if hint or derived:
                    row.setdefault("date_hint", str(hint.date() if hint else derived))
                if derived:
                    row.setdefault("url_date_hint", str(derived))
                if verified:
                    row["previous_verified_date"] = verified.isoformat()
                stamp = item.get("wayback_timestamp")
                if parse_capture_timestamp(stamp):
                    row["captures"][stamp] = item["url"]
    return candidates


def verification_priority(item, start, end):
    evidence = item.get("previous_verified_date") or item.get("date_hint") or ""
    if evidence and str(start) <= evidence[:10] <= str(end):
        return 0, evidence[:10]
    if item["captures"] or not evidence:
        return 1, ""
    return 2, ""


def skip_by_url_date(item, start, end):
    hint = item.get("url_date_hint")
    return bool(hint and not item.get("previous_verified_date") and not item["captures"] and
                not str(start) <= hint <= str(end))


def verify_candidate(client, item, start, end, *, head_probe=False):
    url = item["url"]
    previous = client.failures.copy()
    status = "not_article_candidate"
    article = None
    head_only = False
    if article_candidate(url, item["domain"]):
        def outside_window(head):
            stamp = article_metadata(BeautifulSoup(head, "html.parser"))
            return stamp is not None and not start <= stamp.date() <= end

        if head_probe and not item["captures"] and not item.get("previous_verified_date"):
            response = client.get(url, stop_after_head=outside_window)
        else:
            response = client.get(url)
        head_only = bool(response is not None and getattr(response, "archive_head_only", False))
        status = "fetch_failed"
        if response is not None and response.ok:
            location = urlsplit(response.url).path.rstrip("/").lower()
            if location in {"/login", "/log-in", "/sign-in", "/signin", "/member/login"}:
                status = "publisher_login_required"
            else:
                status, article = extract_article(
                    response, response.url, item["queries"], (item["domain"],), None, start, end,
                    "historical", split_date_status=True,
                )
        if not article:
            for stamp, original in sorted(item["captures"].items()):
                snapshot = client.get(replay_url(original, stamp), replay=True)
                if snapshot is None or not snapshot.ok:
                    continue
                replayed, captured = replay_capture(snapshot.url)
                status, article = extract_article(
                    snapshot, replayed, item["queries"], (item["domain"],), None, start, end,
                    "historical", capture=captured, split_date_status=True,
                )
                if article:
                    break
    failures = dict(client.failures - previous)
    result = {"status": status, "retryable": not article and bool(RETRYABLE.intersection(failures)), "failures": failures}
    if head_only:
        result["http_body_stopped_after_head"] = True
    if article:
        for key in ("url", "title", "publish_date", "content_chars", "archive_snapshot_url",
                    "archive_captured_at", "publication_date_source"):
            if key in article:
                result["canonical_url" if key == "url" else key] = article[key]
        result.setdefault("publication_date_source", "article_metadata")
    return result


def coverage_rows(rows, catalog, start, end):
    counts = defaultdict(Counter)
    verified_urls = defaultdict(set)
    unknown = Counter()
    for row in rows:
        inferred = row.get("publish_date") or row.get("date_hint")
        year = int(inferred[:4]) if inferred else None
        if year is None:
            unknown[row["domain"]] += 1
        elif start.year <= year <= end.year:
            group = row["domain"], year
            counts[group][row["status"]] += 1
            if row["status"] == "accepted":
                verified_urls[group].add(url_key(row["canonical_url"]))
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(("portal", "year", "status", "candidates_with_year", "verified_articles",
                     "portal_candidates_without_year", "skipped_by_date_hint"))
    for domain in sorted(catalog):
        for year in range(start.year, end.year + 1):
            matches = counts[domain, year]
            verified = len(verified_urls[domain, year])
            tested = sum(matches.values()) - matches["skipped_url_date_hint"]
            status = ("verified" if verified else "tested_no_verified" if tested else
                      "excluded_by_date_hint" if matches else "no_candidate_evidence")
            writer.writerow((domain, year, status, sum(matches.values()), verified, unknown[domain],
                             matches["skipped_url_date_hint"]))
    return output.getvalue().splitlines()


def run_verification(args):
    if args.start_date > args.end_date or args.workers < 1:
        raise ValueError("Invalid publication dates or worker count")
    if args.out.suffix.lower() != ".jsonl":
        raise ValueError("Verification output must use a .jsonl extension")
    coverage = args.out.with_suffix(".coverage.csv")
    accepted_path = args.out.with_suffix(".accepted.jsonl")
    report_path = args.out.with_suffix(".report.json")
    outputs = {path.resolve() for path in (args.out, coverage, accepted_path, report_path)}
    if any(path.resolve() in outputs for path in args.manifest):
        raise ValueError("Verification output must differ from its input manifests")
    catalog = sorted(
        (p["domain"] for p in json.loads(CATALOG.read_text(encoding="utf-8"))["portals"]),
        key=len, reverse=True,
    )
    candidates = load_candidates(args.manifest, catalog)
    grouped = defaultdict(list)
    skipped = set()
    for key, item in candidates.items():
        if getattr(args, "skip_outside_hints", False) and skip_by_url_date(item, args.start_date, args.end_date):
            skipped.add(key)
        else:
            grouped[item["domain"]].append((key, item))
    state = args.out.with_suffix(".state")
    state.mkdir(parents=True, exist_ok=True)
    database = state / "verification.sqlite3"
    with closing(sqlite3.connect(database)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS results (signature TEXT PRIMARY KEY, attempts INTEGER NOT NULL, result TEXT NOT NULL)")
        db.commit()

    def signature(key, item):
        material = [1, key, item["url"], item["captures"], str(args.start_date), str(args.end_date)]
        return sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()

    def verify_portal(entry):
        domain, entries = entry
        with closing(sqlite3.connect(database, timeout=30)) as db, requests.Session() as session:
            session.headers.update(BROWSER_HEADERS)
            client = PublicPages(domain, session)
            for key, item in sorted(entries, key=lambda entry: verification_priority(entry[1], args.start_date, args.end_date)):
                token = signature(key, item)
                existing = db.execute("SELECT attempts, result FROM results WHERE signature = ?", (token,)).fetchone()
                if existing:
                    previous = json.loads(existing[1])
                    retry = args.retry_failed and previous["retryable"]
                    recheck = getattr(args, "recheck_missing", False) and previous["status"] == "publication_date_missing"
                    if not retry and not recheck:
                        continue
                result = verify_candidate(client, item, args.start_date, args.end_date,
                                          head_probe=getattr(args, "head_probe", False))
                db.execute(
                    "INSERT INTO results VALUES (?, 1, ?) ON CONFLICT(signature) DO UPDATE SET "
                    "attempts = attempts + 1, result = excluded.result",
                    (token, json.dumps(result, ensure_ascii=False)),
                )
                db.commit()
        return domain, len(entries)

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for domain, count in pool.map(verify_portal, sorted(grouped.items(), key=lambda pair: -len(pair[1]))):
            print(f"portal={domain} candidates_checked={count}", flush=True)
    rows = []
    with closing(sqlite3.connect(database)) as db:
        for key, item in candidates.items():
            if key in skipped:
                rows.append({**item, "status": "skipped_url_date_hint", "retryable": False,
                             "failures": {}, "attempts": 0})
                continue
            attempts, payload = db.execute(
                "SELECT attempts, result FROM results WHERE signature = ?", (signature(key, item),)
            ).fetchone()
            rows.append({**item, **json.loads(payload), "attempts": attempts})
    atomic_lines(args.out, (json.dumps(row, ensure_ascii=False) for row in rows))
    seen_domains = {item["domain"] for item in candidates.values()}
    atomic_lines(coverage, coverage_rows(rows, set(catalog).union(seen_domains), args.start_date, args.end_date))
    accepted = {url_key(row["canonical_url"]): row for row in rows if row["status"] == "accepted"}

    def accepted_candidate(row):
        candidate = {"url": row["url"], "queries": row["queries"], "verified_publication_date": row["publish_date"]}
        if row["captures"]:
            candidate["wayback_timestamp"] = min(row["captures"])
        return json.dumps(candidate, ensure_ascii=False)

    atomic_lines(accepted_path, (accepted_candidate(row) for row in accepted.values()))
    report = {
        "manifest": str(args.out), "accepted_manifest": str(accepted_path), "coverage": str(coverage),
        "candidates": len(rows),
        "portals": len(seen_domains), "checked_candidates": len(rows) - len(skipped),
        "skipped_url_date_hint": len(skipped), "verified_articles": len(accepted),
        "http_bodies_stopped_after_head": sum(row.get("http_body_stopped_after_head", False) for row in rows),
        "portals_with_verified_articles": len({row["domain"] for row in accepted.values()}),
        "retryable": sum(row["retryable"] for row in rows),
        "status": dict(Counter(row["status"] for row in rows)),
        "verified_by_publication_period": dict(Counter(publication_period(int(
            row["publish_date"][:4])) for row in accepted.values())),
        "window": [str(args.start_date), str(args.end_date)],
    }
    atomic_lines(report_path, (json.dumps(report, indent=2, ensure_ascii=False),))
    return {**report, "report": str(report_path)}
