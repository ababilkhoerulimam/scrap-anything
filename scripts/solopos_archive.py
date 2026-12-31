"""Discover public Solopos Pusat Data listings without accessing member articles."""

from datetime import date
import json
import re
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
import requests

from processors.date_meta import parse_published_date
from processors.dedup import url_key
from scripts.historical_discovery import BROWSER_HEADERS, PublicPages, atomic_lines
from scripts.topic_backfill import allowed_url


DOMAIN = "solopos.com"
ARTICLE = re.compile(r"^/berita/\d+/?$")


def catalog_cards(response, year):
    soup = BeautifulSoup(response.content, "html.parser")
    for card in soup.select("main article"):
        anchor = card.select_one("h2 a[href], h3 a[href]")
        when = card.select_one("time[datetime]")
        if not anchor or not when:
            continue
        remote = urljoin(response.url, anchor["href"])
        stamp = parse_published_date(when["datetime"])
        if allowed_url(remote, (DOMAIN,)) and ARTICLE.fullmatch(urlsplit(remote).path) and stamp and stamp.year == year:
            yield {"url": remote, "queries": [f"solopos-catalog:{response.url}"], "date_hint": stamp.date().isoformat(),
                   "date_hint_source": "publisher_catalog"}


def run_solopos_archive(args):
    if args.pages < 1 or any(not 1900 <= year <= date.today().year for year in args.year):
        raise ValueError("Select valid archive years and a positive page limit")
    rows = {}
    editions = []
    with requests.Session() as session:
        session.headers.update(BROWSER_HEADERS)
        client = PublicPages(DOMAIN, session)
        for year in sorted(set(args.year)):
            seen = set()
            outcome = {"edition_date": f"{year}-01-01", "scope": "year", "publisher": DOMAIN,
                       "source": "public_solopos_catalog", "article_candidates": 0, "pages": 0}
            editions.append(outcome)
            for page in range(1, args.pages + 1):
                url = f"https://pusdat.solopos.com/arsip/{year}" + (f"?page={page}" if page > 1 else "")
                before = client.failures.copy()
                response = client.get(url)
                failures = client.failures - before
                status = response.status_code if response is not None else next(iter(failures), "request_failed")
                outcome["status"] = status
                if status != 200:
                    break
                outcome["pages"] += 1
                cards = {url_key(item["url"]): item for item in catalog_cards(response, year)}
                fresh = cards.keys() - seen
                if not fresh:
                    break
                rows.update((key, item) for key, item in cards.items() if key in fresh)
                seen.update(fresh)
                outcome["article_candidates"] = len(seen)
                outcome["limit_reached"] = page == args.pages
    args.out.parent.mkdir(parents=True, exist_ok=True)
    atomic_lines(args.out, (json.dumps(item, ensure_ascii=False) for item in rows.values()))
    report = args.out.with_suffix(".report.json")
    summary = {"manifest": str(args.out), "candidates": len(rows), "editions": editions}
    atomic_lines(report, (json.dumps(summary, ensure_ascii=False, indent=2),))
    return {**summary, "report": str(report)}
