"""
Lightweight archive audit probe for Indonesian news portals.

Checks, per portal:
  1. robots.txt (Sitemap directives + whether archive paths are disallowed)
  2. sitemap availability (robots-declared + common sitemap URLs)
  3. RSS feed availability
  4. dated index availability (templates from config/portal_archives.json,
     skipped when robots.txt disallows the index path)
  5. oldest native article year (binary search over dated index probes)

Outputs a JSON report and prints a classification summary:
  Full (2000+ native) / Parsial (YYYY+ native) / Hanya via arsip sekunder /
  Tidak direkomendasikan / butuh API resmi

Usage:
    python scripts/probe_archive_audit.py --tier 1
    python scripts/probe_archive_audit.py --portals detik.com,kompas.com
    python scripts/probe_archive_audit.py --tier 1 --out data/reports/archive_audit_t1.json
"""

from __future__ import annotations

import argparse
import json
import re
import time
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
CATALOG_PATH = REPO_ROOT / "config" / "portals_catalog.json"
ARCHIVES_PATH = REPO_ROOT / "config" / "portal_archives.json"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
HEADERS = {"User-Agent": UA, "Accept-Language": "id-ID,id;q=0.9,en;q=0.8"}

SITEMAP_PATHS = [
    "/sitemap.xml",
    "/sitemap_news.xml",
    "/sitemap-news.xml",
    "/sitemap_index.xml",
    "/wp-sitemap.xml",
    "/news-sitemap.xml",
]

RSS_PATHS = ["/rss", "/feed", "/rss.xml", "/feed.xml"]

PROBE_YEARS = list(range(2000, date.today().year + 1))


class Probe:
    def __init__(self, timeout: float = 12.0, delay: float = 0.4):
        self.timeout = timeout
        self.delay = delay
        self.sess = requests.Session()
        self.sess.headers.update(HEADERS)
        self._robots: Dict[str, RobotFileParser] = {}

    def allowed(self, domain: str, url: str) -> bool:
        parser = self._robots.get(domain)
        return parser is None or parser.can_fetch(UA, url)

    def get(self, url: str, **kw) -> Optional[requests.Response]:
        for attempt in range(2):
            time.sleep(self.delay)
            try:
                return self.sess.get(url, timeout=self.timeout, allow_redirects=True, **kw)
            except requests.RequestException:
                if attempt == 1:
                    return None
        return None

    # --- 1. robots.txt -------------------------------------------------
    def check_robots(self, domain: str) -> Dict[str, Any]:
        url = f"https://{domain}/robots.txt"
        r = self.get(url)
        out: Dict[str, Any] = {"url": url, "status": getattr(r, "status_code", None)}
        if r is None or r.status_code >= 400:
            out.update({"exists": False, "sitemaps": [], "notes": []})
            return out
        text = r.text
        sitemaps = re.findall(r"(?im)^\s*sitemap\s*:\s*(\S+)", text)
        rp = RobotFileParser()
        rp.parse(text.splitlines())
        self._robots[domain] = rp
        disallows = []
        for path in ("/indeks", "/search", "/arsip", "/wp-json"):
            if not rp.can_fetch(UA, f"https://{domain}{path}"):
                disallows.append(path)
        out.update({"exists": True, "sitemaps": sitemaps, "disallowed_paths": disallows})
        return out

    # --- 2. sitemap ----------------------------------------------------
    def check_sitemap(self, domain: str, robots_sitemaps: List[str]) -> Dict[str, Any]:
        candidates: List[str] = []
        for s in robots_sitemaps:
            if s not in candidates:
                candidates.append(s)
        for p in SITEMAP_PATHS:
            u = f"https://{domain}{p}"
            if u not in candidates:
                candidates.append(u)
        found: List[Dict[str, Any]] = []
        for u in candidates[:6]:
            r = self.get(u, stream=True)
            if r is None:
                continue
            ok = r.status_code == 200 and ("xml" in r.headers.get("Content-Type", "").lower() or r.text.lstrip().startswith("<?xml"))
            if ok:
                found.append({"url": u, "status": r.status_code, "bytes": len(r.content)})
                if len(found) >= 2:
                    break
        return {"available": bool(found), "found": found, "checked": candidates[:6]}

    def check_rss(self, domain: str) -> Dict[str, Any]:
        checked: List[str] = []
        for path in RSS_PATHS:
            u = f"https://{domain}{path}"
            checked.append(u)
            r = self.get(u)
            if r is None or r.status_code != 200:
                continue
            head = r.text[:2000].lower()
            if "<rss" in head or "<feed" in head or "rss" in r.headers.get("Content-Type", "").lower():
                return {"available": True, "url": u, "checked": checked}
        return {"available": False, "url": None, "checked": checked}

    # --- 3/4. dated index + oldest year --------------------------------
    @staticmethod
    def _matches_day(href: str, day: date) -> bool:
        path = urlparse(href).path
        if re.search(rf"/{day.year:04d}[/-]{day.month:02d}[/-]{day.day:02d}(?:/|$)", path):
            return True
        return bool(re.search(rf"/{day.year:04d}{day.month:02d}{day.day:02d}\d{{6}}-", path))

    def _index_hrefs(self, spec: Dict[str, Any], day: date, page: int = 1) -> Optional[set]:
        tpl = spec.get("template_url", "")
        if not tpl:
            return None
        url = tpl.format(day=day, page=page)
        kw: Dict[str, Any] = {}
        if str(spec.get("method", "GET")).upper() == "POST":
            form = str(spec.get("form_template", "")).format(day=day, page=page)
            from urllib.parse import parse_qsl
            kw["data"] = dict(parse_qsl(form, keep_blank_values=True))
        r = self.get(url, **kw)
        if r is None or r.status_code >= 400:
            return None
        try:
            pat = re.compile(spec.get("article_regex", r"/read/"), re.I)
        except re.error:
            return None
        hrefs = set()
        for m in re.finditer(r'href=["\']([^"\']+)["\']', r.text):
            href = m.group(1).split("#")[0]
            if pat.search(href):
                hrefs.add(href)
        return hrefs

    def _index_links(self, spec: Dict[str, Any], day: date, baseline: set) -> Optional[int]:
        hrefs = self._index_hrefs(spec, day)
        if hrefs is None:
            return None
        if spec.get("date_in_url"):
            hrefs = {h for h in hrefs if self._matches_day(h, day)}
        elif baseline and hrefs:
            # Portal ignores the date param and serves current news instead.
            overlap = len(hrefs & baseline) / max(1, len(hrefs))
            if overlap >= 0.7:
                return 0
        return len(hrefs)

    def find_oldest_year(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        baseline = self._index_hrefs(spec, date.today()) or set()
        if not baseline:
            baseline = self._index_hrefs(spec, date(2024, 1, 15)) or set()

        def has(year: int) -> Optional[int]:
            return self._index_links(spec, date(year, 6, 15), baseline)

        first = has(PROBE_YEARS[-1])
        if not first:
            return {"oldest_year": None, "probe_latest": first, "works": False}
        lo, hi = 0, len(PROBE_YEARS) - 1
        best = PROBE_YEARS[-1]
        while lo <= hi:
            mid = (lo + hi) // 2
            year = PROBE_YEARS[mid]
            n = has(year)
            if n:
                best = year
                hi = mid - 1
            else:
                lo = mid + 1
        return {"oldest_year": best, "works": True, "sample_links": has(best)}

    def check_index(self, domain: str, registry: Dict[str, Any]) -> Dict[str, Any]:
        spec = registry.get(domain)
        if not spec or not spec.get("template_url"):
            return {"has_template": False, "works": False, "oldest_year": None}
        sample = spec["template_url"].format(day=date(2024, 1, 15), page=1)
        if not self.allowed(domain, sample):
            return {"has_template": True, "template_url": spec.get("template_url"),
                    "works": False, "oldest_year": None, "robots_disallowed": True}
        res = self.find_oldest_year(spec)
        return {"has_template": True, "template_url": spec.get("template_url"), **res}


def classify(robots: Dict[str, Any], sitemap: Dict[str, Any], index: Dict[str, Any]) -> str:
    if index.get("robots_disallowed"):
        return "Tidak direkomendasikan / butuh API resmi"
    if robots.get("status") in (403, 429) or (robots.get("disallowed_paths") and not sitemap.get("available") and not index.get("works")):
        return "Tidak direkomendasikan / butuh API resmi"
    if index.get("works") and index.get("oldest_year"):
        y = index["oldest_year"]
        if y <= 2000:
            return "Full (2000+ native)"
        return f"Parsial ({y}+ native)"
    if sitemap.get("available"):
        return "Hanya via arsip sekunder"
    return "Tidak direkomendasikan / butuh API resmi"


def load_portals(tier: Optional[int], portals_arg: Optional[str]) -> List[Dict[str, Any]]:
    catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    portals = catalog.get("portals", [])
    if portals_arg:
        wanted = {d.strip().lower() for d in portals_arg.split(",") if d.strip()}
        return [p for p in portals if p["domain"].lower() in wanted]
    if tier is not None:
        return [p for p in portals if p.get("tier") == tier]
    return portals


def main() -> None:
    ap = argparse.ArgumentParser(description="Archive audit probe for news portals")
    ap.add_argument("--tier", type=int, default=1, help="Catalog tier to probe (default 1)")
    ap.add_argument("--portals", default=None, help="Comma-separated domains (overrides --tier)")
    ap.add_argument("--out", default="data/reports/archive_audit.json")
    ap.add_argument("--timeout", type=float, default=12.0)
    ap.add_argument("--delay", type=float, default=0.4)
    args = ap.parse_args()

    registry = json.loads(ARCHIVES_PATH.read_text(encoding="utf-8"))
    portals = load_portals(args.tier, args.portals)
    probe = Probe(timeout=args.timeout, delay=args.delay)

    results: List[Dict[str, Any]] = []
    for p in portals:
        domain = p["domain"].lower()
        print(f"probe domain={domain}", flush=True)
        robots = probe.check_robots(domain)
        sitemap = probe.check_sitemap(domain, robots.get("sitemaps", []))
        rss = probe.check_rss(domain)
        index = probe.check_index(domain, registry)
        label = classify(robots, sitemap, index)
        results.append({
            "domain": domain,
            "name": p.get("name"),
            "tier": p.get("tier"),
            "robots": robots,
            "sitemap": sitemap,
            "rss": rss,
            "index": index,
            "classification": label,
        })

    summary: Dict[str, int] = {}
    for r in results:
        summary[r["classification"]] = summary.get(r["classification"], 0) + 1

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "tier": args.tier if not args.portals else None,
        "portals_probed": len(results),
        "summary": summary,
        "results": results,
    }
    out_path = Path(args.out)
    if not out_path.is_absolute():
        out_path = REPO_ROOT / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"summary portals={len(results)}")
    for k, v in sorted(summary.items(), key=lambda x: -x[1]):
        print(f"class={k} | count={v}")
    print(f"report path={out_path}")


if __name__ == "__main__":
    main()
