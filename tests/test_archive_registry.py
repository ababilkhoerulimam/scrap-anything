"""Archive registry loading, URL/date helpers, pagination, and discovery wiring."""

import json
import re
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from processors import discovery
from processors.archive_registry import ArchiveSpec, article_date, load_archive_registry
from processors.portal_catalog import ResolvedPortal
from processors.topic_config import TopicConfig
from scripts import topic_backfill, topic_harvester


class RegistryTests(unittest.TestCase):
    def test_shipped_registry_loads_verified_portals(self):
        registry = load_archive_registry()
        for domain in (
            "detik.com", "liputan6.com", "kompas.com",
            "cnnindonesia.com", "okezone.com", "republika.co.id",
        ):
            self.assertIn(domain, registry)
        detik = registry["detik.com"]
        self.assertEqual(
            detik.page_url(date(2026, 12, 20), 2),
            "https://news.detik.com/indeks?date=12/20/2026&page=2",
        )
        republika = registry["republika.co.id"]
        self.assertEqual(republika.method, "POST")
        self.assertEqual(republika.form_data(date(2026, 12, 20), 1), {"tanggal": "2026-12-20"})
        self.assertIsNone(registry["kompas.com"].form_data(date(2026, 12, 20), 1))
        tvone = registry["tvonenews.com"]
        self.assertEqual(tvone.discovery_mode, "wayback")
        self.assertEqual(tvone.template_url, "")
        self.assertTrue(tvone.article_regex.search("/sport/oneprix/486274-lewis-hamilton-sebut-chemistry"))
        self.assertFalse(tvone.article_regex.search("/sport/oneprix"))
        self.assertEqual(registry["detik.com"].discovery_mode, "index")

    def test_bad_entries_are_skipped(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "archives.json"
            path.write_text(json.dumps({
                "ok.example.com": {
                    "template_url": "https://ok.example.com/indeks/{day:%Y-%m-%d}?page={page}",
                    "article_regex": "/read/\\d+/",
                    "max_pages": 3,
                },
                "badregex.example.com": {"template_url": "https://bad.example.com/x", "article_regex": "("},
                "nopost.example.com": {"template_url": "https://n.example.com/x", "article_regex": "/x/", "method": "POST"},
                "badmode.example.com": {"discovery_mode": "carrier-pigeon", "article_regex": "/x/"},
                "waybacknoregex.example.com": {"discovery_mode": "wayback"},
                "notdict": "ignored",
            }), encoding="utf-8")
            registry = load_archive_registry(path)
        self.assertEqual(list(registry), ["ok.example.com"])
        self.assertEqual(registry["ok.example.com"].max_pages, 3)

    def test_article_date_reads_url_only_when_flag_set(self):
        kompas = ArchiveSpec("kompas.com", "https://x/{page}", re.compile(r"/read/"), date_in_url=True)
        cnn = ArchiveSpec("cnnindonesia.com", "https://x/{page}", re.compile(r"/\d{14}-"), date_in_url=True)
        detik = ArchiveSpec("detik.com", "https://x/{page}", re.compile(r"/d-"), date_in_url=False)
        self.assertEqual(
            article_date("https://nasional.kompas.com/read/2026/12/20/23584731/banjir", kompas),
            date(2026, 12, 20),
        )
        self.assertEqual(
            article_date("https://www.cnnindonesia.com/nasional/20261220221840-32-1441180/x", cnn),
            date(2026, 12, 20),
        )
        self.assertEqual(
            article_date("https://www.kompas.com/read/1999/05/17/123/arsip", kompas),
            date(1999, 5, 17),
        )
        self.assertIsNone(article_date("https://news.detik.com/berita/d-123/x", detik))

    def test_earliest_year_loaded_and_invalid_ignored(self):
        registry = load_archive_registry()
        self.assertEqual(registry["detik.com"].earliest_year, 2004)
        self.assertEqual(registry["liputan6.com"].earliest_year, 2007)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "archives.json"
            path.write_text(json.dumps({
                "a.example.com": {
                    "template_url": "https://a.example.com/i/{day:%Y-%m-%d}/{page}",
                    "article_regex": "/read/",
                    "earliest_year": "2001",
                },
                "b.example.com": {
                    "template_url": "https://b.example.com/i/{day:%Y-%m-%d}/{page}",
                    "article_regex": "/read/",
                    "earliest_year": "bad",
                },
            }), encoding="utf-8")
            custom = load_archive_registry(path)
        self.assertEqual(custom["a.example.com"].earliest_year, 2001)
        self.assertIsNone(custom["b.example.com"].earliest_year)


class ArchivePaginationTests(unittest.TestCase):
    def _spec(self, **kwargs):
        base = dict(
            domain="example.com",
            template_url="https://example.com/indeks/{day:%Y-%m-%d}?page={page}",
            article_regex=re.compile(r"/read/\d+/"),
            max_pages=5,
        )
        base.update(kwargs)
        return ArchiveSpec(**base)

    def test_archive_links_paginates_until_page_without_new_links(self):
        spec = self._spec()
        job = ("example.com", date(2026, 12, 20), spec, 5)
        pages = {
            "https://example.com/indeks/2026-12-20?page=1":
                '<h2><a href="https://example.com/read/1/amran-satu">Amran satu panjang</a></h2>'
                '<h2><a href="https://example.com/read/2/amran-dua">Amran dua panjang</a></h2>',
            "https://example.com/indeks/2026-12-20?page=2":
                '<h2><a href="https://example.com/read/2/amran-dua">Amran dua panjang</a></h2>'
                '<h2><a href="https://example.com/read/3/amran-tiga">Amran tiga panjang</a></h2>',
            "https://example.com/indeks/2026-12-20?page=3": "<html></html>",
        }
        calls = []

        def fake_fetch(url, domains, data=None, ignore_robots=False):
            calls.append(url)
            return SimpleNamespace(content=pages[url].encode(), url=url)

        with patch.object(topic_backfill, "fetch_page", side_effect=fake_fetch):
            links, pages_fetched = topic_backfill.archive_links(job, re.compile("amran", re.I))
        self.assertEqual(len(links), 3)
        self.assertEqual(pages_fetched, 3)
        self.assertEqual(calls[0], "https://example.com/indeks/2026-12-20?page=1")
        self.assertEqual(
            links["https://example.com/read/3/amran-tiga"],
            "https://example.com/indeks/2026-12-20?page=2",
        )

    def test_archive_jobs_skip_unregistered_domains_and_respect_cap(self):
        spec = self._spec(max_pages=4)
        jobs = list(topic_backfill.archive_jobs(
            ("example.com", "unknown.example.com"), date(2026, 12, 20), date(2026, 12, 21),
            {"example.com": spec}, pages=2,
        ))
        self.assertEqual(len(jobs), 2)
        self.assertEqual(jobs[0][3], 2)
        full = list(topic_backfill.archive_jobs(
            ("example.com",), date(2026, 12, 20), date(2026, 12, 20), {"example.com": spec},
        ))
        self.assertEqual(full[0][3], 4)

    def test_archive_jobs_skip_days_before_earliest_year(self):
        spec = self._spec(earliest_year=2008)
        jobs = list(topic_backfill.archive_jobs(
            ("example.com",), date(2007, 12, 30), date(2008, 1, 2), {"example.com": spec},
        ))
        self.assertEqual([job[1] for job in jobs], [date(2008, 1, 1), date(2008, 1, 2)])

    def test_archive_jobs_skip_wayback_only_specs(self):
        spec = self._spec(template_url="", discovery_mode="wayback")
        jobs = list(topic_backfill.archive_jobs(
            ("example.com",), date(2026, 12, 20), date(2026, 12, 21), {"example.com": spec},
        ))
        self.assertEqual(jobs, [])

    def test_post_archive_job_passes_form_data(self):
        spec = self._spec(
            method="POST",
            template_url="https://example.com/indeks",
            form_template="tanggal={day:%Y-%m-%d}",
        )
        job = ("example.com", date(2026, 12, 20), spec, 1)
        captured = {}

        def fake_fetch(url, domains, data=None, ignore_robots=False):
            captured["url"], captured["data"] = url, data
            return SimpleNamespace(content=b"<html></html>", url=url)

        with patch.object(topic_backfill, "fetch_page", side_effect=fake_fetch):
            links, pages_fetched = topic_backfill.archive_links(job, re.compile("amran", re.I))
        self.assertEqual(captured["url"], "https://example.com/indeks")
        self.assertEqual(captured["data"], {"tanggal": "2026-12-20"})
        self.assertEqual(links, {})
        self.assertEqual(pages_fetched, 1)


class ArchiveDiscoveryTests(unittest.TestCase):
    def test_discover_archive_pages_walks_window_and_dates_from_url(self):
        spec = ArchiveSpec(
            domain="kompas.com",
            template_url="https://indeks.kompas.com/?site=all&date={day:%Y-%m-%d}&page={page}",
            article_regex=re.compile(r"/read/\d{4}/\d{2}/\d{2}/\d+/"),
            max_pages=2,
            date_in_url=True,
        )
        page1 = (
            '<h2><a href="https://nasional.kompas.com/read/2026/12/20/23584731/amran-panen">'
            "Amran tinjau panen raya</a></h2>"
        )

        def fake_fetch(url, form_data=None, timeout=12.0):
            if "page=1" in url:
                return page1
            return "<html></html>"

        with patch.object(discovery, "_fetch_index_html", side_effect=fake_fetch):
            items = discovery.discover_archive_pages(
                domain="kompas.com", spec=spec,
                start_date="2026-12-20", end_date="2026-12-20",
                keywords=["amran"],
            )
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["url"], "https://nasional.kompas.com/read/2026/12/20/23584731/amran-panen?page=all")
        self.assertEqual(items[0]["published_date"], "2026-12-20")
        self.assertEqual(items[0]["archive_date"], "2026-12-20")

    def test_discover_archive_pages_clamps_start_to_earliest_year(self):
        spec = ArchiveSpec(
            domain="kompas.com",
            template_url="https://indeks.kompas.com/?site=all&date={day:%Y-%m-%d}&page={page}",
            article_regex=re.compile(r"/read/\d{4}/\d{2}/\d{2}/\d+/"),
            max_pages=1,
            date_in_url=True,
            earliest_year=2008,
        )
        calls = []

        def fake_fetch(url, form_data=None, timeout=12.0):
            calls.append(url)
            return "<html></html>"

        with patch.object(discovery, "_fetch_index_html", side_effect=fake_fetch):
            items = discovery.discover_archive_pages(
                domain="kompas.com", spec=spec,
                start_date="2007-01-01", end_date="2008-01-02",
                keywords=["amran"],
            )
        self.assertEqual(items, [])
        self.assertEqual(len(calls), 2)
        self.assertTrue(all("date=2008-" in url for url in calls))

    def test_discover_archive_pages_skips_wayback_only_specs(self):
        spec = ArchiveSpec(
            domain="tvonenews.com", template_url="",
            article_regex=re.compile(r"/\d{6,}-[a-z0-9-]+/?$"), discovery_mode="wayback",
        )
        with patch.object(discovery, "_fetch_index_html", side_effect=AssertionError("no index fetch")):
            items = discovery.discover_archive_pages(
                domain="tvonenews.com", spec=spec,
                start_date="2007-01-01", end_date="2007-01-02",
                keywords=["amran"],
            )
        self.assertEqual(items, [])

    def test_harvester_archive_source_adds_candidates(self):
        cfg = TopicConfig.model_validate({
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "discovery": {"window_start": "2025-12-26", "window_end": "2026-12-26", "sources": ["archive"]},
        })
        portals = [ResolvedPortal(domain="kompas.com", name="Kompas", adapter="sitemap")]

        class FakeFrontier:
            def __init__(self):
                self.items = []

            def add_candidates(self, items, portal):
                self.items.extend(items)
                return len(items)

        spec = ArchiveSpec(
            "kompas.com",
            "https://indeks.kompas.com/?site=all&date={day:%Y-%m-%d}&page={page}",
            re.compile(r"/read/"),
            date_in_url=True,
        )
        frontier = FakeFrontier()
        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "load_archive_registry", return_value={"kompas.com": spec}), \
             patch.object(topic_harvester, "discover_archive_pages", return_value=[{
                 "url": "https://nasional.kompas.com/read/2026/01/05/123/amran",
                 "title": "Amran",
                 "published_date": "2026-01-05",
                 "archive_date": "2026-01-05",
             }]):
            queued = topic_harvester.discover_topic_articles(cfg, frontier, days=365)
        self.assertEqual(queued, 1)
        self.assertEqual(frontier.items[0]["discovery_source"], "archive")
        self.assertEqual(frontier.items[0]["archive_date"], "2026-01-05")


class ProbeTests(unittest.TestCase):
    def test_matches_day_accepts_nineteen_nineties(self):
        from scripts.probe_archive_audit import Probe
        self.assertTrue(Probe._matches_day("https://x.example/read/1999/05/17/123/a", date(1999, 5, 17)))
        self.assertFalse(Probe._matches_day("https://x.example/read/2000/05/17/123/a", date(1999, 5, 17)))

    def test_check_index_respects_robots_disallow(self):
        from urllib.robotparser import RobotFileParser
        from scripts.probe_archive_audit import Probe, classify
        probe = Probe(delay=0)
        parser = RobotFileParser()
        parser.parse(["User-agent: *", "Disallow: /indeks"])
        probe._robots["x.example"] = parser
        spec = {
            "template_url": "https://x.example/indeks/{day:%Y-%m-%d}?page={page}",
            "article_regex": r"/read/\d+/",
        }
        with patch.object(probe, "get", side_effect=AssertionError("must not fetch disallowed index")):
            result = probe.check_index("x.example", {"x.example": spec})
        self.assertTrue(result["robots_disallowed"])
        self.assertFalse(result["works"])
        self.assertEqual(
            classify({"status": 200, "disallowed_paths": ["/indeks"]},
                     {"available": True}, result),
            "Tidak direkomendasikan / butuh API resmi",
        )

    def test_check_rss_detects_feed_and_skips_html(self):
        from scripts.probe_archive_audit import Probe
        probe = Probe(delay=0)

        def fake_get(url, **kw):
            if url.endswith("/rss"):
                return SimpleNamespace(status_code=200, text="<rss><channel></channel></rss>", headers={})
            return SimpleNamespace(status_code=200, text="<html></html>", headers={"Content-Type": "text/html"})

        with patch.object(probe, "get", side_effect=fake_get):
            result = probe.check_rss("x.example")
        self.assertTrue(result["available"])
        self.assertEqual(result["url"], "https://x.example/rss")
