"""Per-portal and per-year coverage summary for archive discovery.

Combines the registry (discovery_mode / enabled / notes) with verification
manifest rows so a single command answers which portals are covered, which are
manual/disabled gaps, and how many candidates were verified per year.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import urlsplit

from processors.archive_registry import load_archive_registry
from processors.dedup import url_key

REPO_ROOT = Path(__file__).resolve().parent.parent
CATALOG_PATH = REPO_ROOT / "config" / "portals_catalog.json"


def _manifest_rows(paths):
    for path in paths:
        with Path(path).open(encoding="utf-8-sig") as source:
            for line in source:
                if line.strip():
                    row = json.loads(line)
                    if isinstance(row, dict):
                        yield row


def _row_domain(row):
    domain = row.get("domain")
    if domain:
        return str(domain).lower().removeprefix("www.")
    host = (urlsplit(str(row.get("url", ""))).hostname or "").lower()
    return host.removeprefix("www.")


def _row_status(row):
    if row.get("status"):
        return str(row["status"])
    if row.get("verified_publication_date") or row.get("publish_date"):
        return "accepted"
    return "candidate"


def _row_year(row):
    stamp = (row.get("publish_date") or row.get("verified_publication_date")
             or row.get("date_hint") or "")
    stamp = str(stamp)
    if len(stamp) >= 4 and stamp[:4].isdigit():
        return int(stamp[:4])
    return None


def build_coverage(rows, registry, catalog_domains, start, end):
    stats = defaultdict(lambda: {"candidates": 0, "verified": 0, "statuses": Counter(),
                                 "years": defaultdict(lambda: {"candidates": 0, "verified": 0}),
                                 "verified_urls": set()})
    for row in rows:
        domain = _row_domain(row)
        if not domain:
            continue
        status = _row_status(row)
        year = _row_year(row)
        entry = stats[domain]
        entry["candidates"] += 1
        entry["statuses"][status] += 1
        if start.year <= (year or 0) <= end.year:
            entry["years"][year]["candidates"] += 1
        if status == "accepted":
            key = url_key(str(row.get("canonical_url") or row.get("url") or ""))
            if key not in entry["verified_urls"]:
                entry["verified_urls"].add(key)
                entry["verified"] += 1
                if start.year <= (year or 0) <= end.year:
                    entry["years"][year]["verified"] += 1

    domains = sorted(set(catalog_domains) | set(registry) | set(stats))
    portals = []
    registry_summary = Counter()
    manual = []
    for domain in domains:
        spec = registry.get(domain)
        mode = spec.discovery_mode if spec else "unregistered"
        enabled = bool(spec.enabled) if spec else True
        registry_summary[f"{mode}:{'enabled' if enabled else 'disabled'}"] += 1
        entry = stats.get(domain)
        item = {
            "domain": domain,
            "mode": mode,
            "enabled": enabled,
            "candidates": entry["candidates"] if entry else 0,
            "verified": entry["verified"] if entry else 0,
            "statuses": dict(entry["statuses"]) if entry else {},
            "by_year": {str(year): dict(counts) for year, counts in sorted(entry["years"].items())}
            if entry else {},
        }
        portals.append(item)
        if not enabled or mode == "manual":
            manual.append(domain)

    years = {}
    for year in range(start.year, end.year + 1):
        verified = sum(entry["years"][year]["verified"] for entry in stats.values())
        candidates = sum(entry["years"][year]["candidates"] for entry in stats.values())
        years[str(year)] = {"candidates": candidates, "verified": verified}
    return {
        "window": [str(start), str(end)],
        "portals_total": len(domains),
        "portals_with_verified": sum(1 for item in portals if item["verified"]),
        "portals_without_candidates": sum(1 for item in portals if not item["candidates"]),
        "registry_summary": dict(sorted(registry_summary.items())),
        "manual_or_disabled": manual,
        "by_year": years,
        "portals": portals,
    }


def run_coverage(args):
    if args.start_date > args.end_date:
        raise ValueError("start-date must not be after end-date")
    registry = load_archive_registry()
    catalog_domains = []
    try:
        catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
        catalog_domains = [str(p["domain"]).lower().removeprefix("www.") for p in catalog.get("portals", [])]
    except (OSError, ValueError):
        pass
    report = build_coverage(_manifest_rows(args.manifest), registry, catalog_domains,
                            args.start_date, args.end_date)
    if getattr(args, "out", None):
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        report["report"] = str(out)
    return report
