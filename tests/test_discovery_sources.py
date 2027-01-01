"""Discovery sources: sitemap window/title, WP-REST search + probe, tag pages."""

import asyncio
import json
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from processors import discovery, portal_catalog
from processors.archive_registry import ArchiveSpec
from processors.crawl_frontier import CrawlFrontier
from processors.fetch_pipeline import FetchResult
from processors.portal_catalog import ResolvedPortal
from processors.topic_config import DiscoveryConfig, TopicConfig
from scripts import topic_harvester
from scripts.sitemap_backfill import parse_sitemap_xml


NEWS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"
        xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">
  <url>
    <loc>https://www.antaranews.com/berita/1/panen-raya</loc>
    <news:news>
      <news:publication_date>2026-01-05T10:00:00Z</news:publication_date>
      <news:title>Menteri Amran Sulaiman tinjau panen raya</news:title>
    </news:news>
  </url>
  <url>
    <loc>https://www.antaranews.com/berita/2/amran-lama</loc>
    <lastmod>2024-01-01T10:00:00Z</lastmod>
  </url>
  <url>
    <loc>https://www.antaranews.com/berita/3/amran-tanpa-tanggal</loc>
  </url>
  <url>
    <loc>https://www.antaranews.com/tag/amran-sulaiman</loc>
    <lastmod>2026-01-05T10:00:00Z</lastmod>
  </url>
</urlset>
"""


class TestSitemapWindowAndTitleMatch(unittest.TestCase):
    def test_window_drops_old_dated_entries_and_keeps_undated(self):
        articles, _ = parse_sitemap_xml(
            NEWS_XML,
            filter_keywords=["amran"],
            window_start="2025-12-26",
            window_end="2026-12-26",
        )
        urls = [a["url"] for a in articles]
        self.assertTrue(any("berita/1/panen-raya" in u for u in urls))
        self.assertTrue(any("berita/3/amran-tanpa-tanggal" in u for u in urls))
        self.assertFalse(any("berita/2/amran-lama" in u for u in urls))
        self.assertFalse(any("/tag/" in u for u in urls))

    def test_news_title_matches_when_url_has_no_keyword(self):
        articles, _ = parse_sitemap_xml(NEWS_XML, filter_keywords=["amran"])
        self.assertEqual(len(articles), 3)
        self.assertIn("berita/1/panen-raya", articles[0]["url"])

    def test_without_window_old_dated_entries_pass(self):
        articles, _ = parse_sitemap_xml(NEWS_XML, filter_keywords=["amran"])
        self.assertTrue(any("berita/2/amran-lama" in a["url"] for a in articles))

    def test_regex_fallback_honours_window(self):
        broken = (
            "<urlset><url><loc>https://x.example.com/berita/1/amran-baru</loc>"
            "<lastmod>2026-01-05T10:00:00Z</lastmod></url>"
            "<url><loc>https://x.example.com/berita/2/amran-lama</loc>"
            "<lastmod>2024-01-01T10:00:00Z</lastmod></url></urlset>"
        )
        articles, _ = parse_sitemap_xml(
            broken,
            filter_keywords=["amran"],
            window_start="2025-12-26",
            window_end="2026-12-26",
        )
        urls = [a["url"] for a in articles]
        self.assertEqual(len(urls), 1)
        self.assertIn("amran-baru", urls[0])


class TestWordPressRestSearch(unittest.TestCase):
    def test_uses_search_term_and_window_and_skips_listing_and_foreign_hosts(self):
        calls = []

        def fake_fetch(url, timeout=12.0, use_jitter=False):
            calls.append(url)
            posts = [
                {
                    "link": "https://www.example.com/2026/01/02/amran-a",
                    "title": {"rendered": "Amran A"},
                    "date": "2026-01-02T10:00:00",
                },
                {
                    "link": "https://www.example.com/tag/amran",
                    "title": {"rendered": "Tag"},
                    "date": "2026-01-02T10:00:00",
                },
                {
                    "link": "https://other.example.net/2026/01/02/amran",
                    "title": {"rendered": "Other"},
                    "date": "2026-01-02T10:00:00",
                },
            ]
            return 200, json.dumps(posts).encode(), {}

        with patch.object(discovery.default_http_client, "fetch", side_effect=fake_fetch):
            items = discovery.fetch_wordpress_rest_search(
                portal="example_com",
                base_api_url="https://www.example.com/wp-json/wp/v2",
                start_date="2025-12-26",
                end_date="2026-12-26",
                search_terms=["amran", "amran"],
                domain="example.com",
            )
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["url"], "https://www.example.com/2026/01/02/amran-a")
        self.assertEqual(len(calls), 1)
        self.assertIn("search=amran", calls[0])
        self.assertIn("after=2025-12-26T00:00:00", calls[0])
        self.assertIn("before=2026-12-26T23:59:59", calls[0])
        self.assertIn("per_page=100", calls[0])

    def test_paginates_until_short_page_and_caps_results(self):
        pages = {
            1: [
                {
                    "link": f"https://example.com/2026/01/02/amran-{i}",
                    "title": {"rendered": f"Amran {i}"},
                    "date": "2026-01-02T10:00:00",
                }
                for i in range(100)
            ],
            2: [
                {
                    "link": "https://example.com/2026/01/03/amran-extra",
                    "title": {"rendered": "Amran extra"},
                    "date": "2026-01-03T10:00:00",
                }
            ],
        }

        def fake_fetch(url, timeout=12.0, use_jitter=False):
            page = 1 if "&page=1" in url else 2
            return 200, json.dumps(pages.get(page, [])).encode(), {}

        with patch.object(discovery.default_http_client, "fetch", side_effect=fake_fetch):
            items = discovery.fetch_wordpress_rest_search(
                portal="example.com",
                base_api_url="https://example.com/wp-json/wp/v2",
                start_date="2025-12-26",
                end_date="2026-12-26",
                search_terms=["amran"],
                max_articles=500,
            )
        self.assertEqual(len(items), 101)


class TestTagPagesDiscovery(unittest.TestCase):
    def _html(self, cards):
        parts = ["<html><body>"]
        for href, title, date_text in cards:
            parts.append(
                f'<div class="card"><a href="{href}">{title}</a><span>{date_text}</span></div>'
            )
        parts.append('<a href="/tag/amran">Tag amran sulaiman lainnya</a>')
        parts.append('<a href="/berita/2026/01/02/tanpa-kata-kunci-panjang-sekali">Berita lain yang cukup panjang</a>')
        parts.append("</body></html>")
        return "".join(parts)

    def test_generic_domain_collects_in_window_and_stops_when_old(self):
        page1 = self._html([
            ("https://www.example.com/2026/01/10/amran-sulaiman-panen", "Amran Sulaiman tinjau panen raya", "10 Jan 2026"),
            ("https://www.example.com/2025/12/20/amran-sulaiman-lama", "Amran Sulaiman hadiri rapat", "20 Des 2025"),
            ("https://www.example.com/2026/01/02/amran-sulaiman-tanpa-tanggal", "Amran Sulaiman bicara kebijakan", ""),
        ])
        calls = []

        def fake_fetch(url, timeout=10.0, use_jitter=False):
            calls.append(url)
            if "page=1" in url:
                return 200, page1.encode(), {}
            return 404, b"", {}

        with patch.object(discovery.default_http_client, "fetch", side_effect=fake_fetch):
            items = discovery.discover_tag_pages(
                domain="example.com",
                slugs=["amran-sulaiman"],
                start_date="2025-12-26",
                end_date="2026-12-26",
                keywords=["amran"],
                max_pages=5,
            )
        urls = [i["url"] for i in items]
        self.assertIn("https://www.example.com/2026/01/10/amran-sulaiman-panen", urls)
        self.assertIn("https://www.example.com/2026/01/02/amran-sulaiman-tanpa-tanggal", urls)
        self.assertNotIn("https://www.example.com/2025/12/20/amran-sulaiman-lama", urls)
        self.assertEqual(calls[0], "https://example.com/tag/amran-sulaiman?page=1")
        self.assertEqual(len(calls), 2)

    def test_stops_paginating_when_page_dates_are_older_than_window(self):
        page1 = self._html([
            ("https://www.example.com/2024/01/01/amran-satu", "Amran Sulaiman satu", "01 Jan 2024"),
            ("https://www.example.com/2024/01/02/amran-dua", "Amran Sulaiman dua", "02 Jan 2024"),
            ("https://www.example.com/2024/01/03/amran-tiga", "Amran Sulaiman tiga", "03 Jan 2024"),
        ])
        calls = []

        def fake_fetch(url, timeout=10.0, use_jitter=False):
            calls.append(url)
            return 200, page1.encode(), {}

        with patch.object(discovery.default_http_client, "fetch", side_effect=fake_fetch):
            items = discovery.discover_tag_pages(
                domain="example.com",
                slugs=["amran-sulaiman"],
                start_date="2025-12-26",
                end_date="2026-12-26",
                keywords=["amran"],
                max_pages=10,
            )
        self.assertEqual(items, [])
        self.assertEqual(len(calls), 1)

    def test_detik_uses_sortby_time_template(self):
        self.assertEqual(
            discovery._tag_page_url("detik.com", "amran-sulaiman", 2),
            "https://www.detik.com/tag/amran-sulaiman/?sortby=time&page=2",
        )

    def test_derive_tag_slugs_prefers_configured(self):
        self.assertEqual(
            discovery.derive_tag_slugs(["amran", "amran sulaiman"], ["andi-amran-sulaiman", "amran-sulaiman"], "Andi Amran Sulaiman"),
            ["andi-amran-sulaiman", "amran-sulaiman"],
        )
        derived = discovery.derive_tag_slugs(["amran", "amran sulaiman"], [], "Andi Amran Sulaiman")
        self.assertEqual(derived[0], "andi-amran-sulaiman")
        self.assertIn("amran-sulaiman", derived)


class TestProbeWpRest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cache = Path(self.tmp.name) / "probe.json"
        self._orig_path = portal_catalog.WP_PROBE_CACHE_PATH
        portal_catalog.WP_PROBE_CACHE_PATH = self.cache
        portal_catalog.reset_wp_probe_cache()

    def tearDown(self):
        portal_catalog.WP_PROBE_CACHE_PATH = self._orig_path
        portal_catalog.reset_wp_probe_cache()
        self.tmp.cleanup()

    def test_success_is_cached_after_first_probe(self):
        calls = []

        def fake_fetch(url, timeout=6.0, use_jitter=False):
            calls.append(url)
            return 200, b'[{"link": "https://wp.example.com/1"}]', {}

        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=fake_fetch):
            self.assertTrue(portal_catalog.probe_wp_rest("wp.example.com"))
            self.assertTrue(portal_catalog.probe_wp_rest("wp.example.com"))
        self.assertEqual(len(calls), 1)
        self.assertEqual(json.loads(self.cache.read_text(encoding="utf-8")), {"wp.example.com": True})

    def test_404_is_cached_false_and_network_error_is_not_cached(self):
        def fake_404(url, timeout=6.0, use_jitter=False):
            return 404, b"", {}

        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=fake_404):
            self.assertFalse(portal_catalog.probe_wp_rest("nope.example.com"))
        self.assertIn("nope.example.com", json.loads(self.cache.read_text(encoding="utf-8")))

        def fake_network(url, timeout=6.0, use_jitter=False):
            return 0, b"", {}

        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=fake_network):
            self.assertFalse(portal_catalog.probe_wp_rest("flaky.example.com"))
        self.assertNotIn("flaky.example.com", json.loads(self.cache.read_text(encoding="utf-8")))

    def test_wp_api_base_for_reads_probe_cache_without_network(self):
        self.cache.write_text(json.dumps({"probe-only.test": True}), encoding="utf-8")
        portal_catalog.reset_wp_probe_cache()
        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=AssertionError("network")):
            base = portal_catalog.wp_api_base_for("probe-only.test")
        self.assertEqual(base, "https://probe-only.test/wp-json/wp/v2")

    def test_wp_api_base_for_ignores_false_and_missing_probe_cache(self):
        self.cache.write_text(json.dumps({"probe-only.test": False}), encoding="utf-8")
        portal_catalog.reset_wp_probe_cache()
        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=AssertionError("network")):
            self.assertIsNone(portal_catalog.wp_api_base_for("probe-only.test"))
            self.assertIsNone(portal_catalog.wp_api_base_for("never-probed.test"))

    def test_fingerprint_still_resolves_when_probe_cache_absent(self):
        self.cache.unlink(missing_ok=True)
        portal_catalog.reset_wp_probe_cache()
        with patch.object(portal_catalog.default_http_client, "fetch", side_effect=AssertionError("network")):
            base = portal_catalog.wp_api_base_for("beritajatim.com")
        self.assertIsNotNone(base)


class TestPortalCatalogErrors(unittest.TestCase):
    def test_invalid_fingerprints_json_raises_clear_value_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad = root / "fingerprints.json"
            bad.write_text("{not json", encoding="utf-8")
            with self.assertRaises(ValueError) as ctx:
                portal_catalog.PortalCatalogRegistry(
                    catalog_file=root / "absent.json",
                    fingerprints_file=bad,
                )
        self.assertIn("fingerprints.json", str(ctx.exception))

    def test_invalid_catalog_json_raises_clear_value_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad = root / "catalog.json"
            bad.write_text("{not json", encoding="utf-8")
            with self.assertRaises(ValueError) as ctx:
                portal_catalog.PortalCatalogRegistry(
                    catalog_file=bad,
                    fingerprints_file=root / "absent.json",
                )
        self.assertIn("catalog.json", str(ctx.exception))

    def test_unknown_preset_raises_value_error_with_preset_name(self):
        cfg = TopicConfig.model_validate({
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "portals": {"presets": ["does_not_exist"]},
        })
        with self.assertRaises(ValueError) as ctx:
            portal_catalog.resolve_topic_portals(cfg, catalog=portal_catalog.PortalCatalogRegistry())
        self.assertIn("does_not_exist", str(ctx.exception))


class TestArchiveDiscoveryDayPagination(unittest.TestCase):
    def test_old_urls_on_first_page_do_not_stop_next_day_pagination(self):
        spec = ArchiveSpec(
            domain="kompas.com",
            template_url="https://indeks.kompas.com/?date={day:%Y-%m-%d}&page={page}",
            article_regex=re.compile(r"/read/\d{4}/\d{2}/\d{2}/\d+/"),
            max_pages=2,
            date_in_url=True,
        )
        day1_url = "https://nasional.kompas.com/read/2026/12/20/1001/amran-hari-pertama-panen"
        day2_url = "https://nasional.kompas.com/read/2026/12/21/1002/amran-hari-kedua-panen"
        pages = {
            "https://indeks.kompas.com/?date=2026-12-20&page=1": (
                f'<h2><a href="{day1_url}">Amran tinjau panen hari pertama</a></h2>'
            ),
            "https://indeks.kompas.com/?date=2026-12-21&page=1": (
                f'<h2><a href="{day1_url}">Amran tinjau panen hari pertama</a></h2>'
            ),
            "https://indeks.kompas.com/?date=2026-12-21&page=2": (
                f'<h2><a href="{day2_url}">Amran tinjau panen hari kedua</a></h2>'
            ),
        }

        def fake_fetch(url, form_data=None, timeout=12.0):
            return pages.get(url, "<html></html>")

        with patch.object(discovery, "_fetch_index_html", side_effect=fake_fetch):
            items = discovery.discover_archive_pages(
                domain="kompas.com",
                spec=spec,
                start_date="2026-12-20",
                end_date="2026-12-21",
                keywords=["amran"],
            )
        urls = [item["url"] for item in items]
        self.assertEqual(len(urls), 2)
        self.assertTrue(any("amran-hari-pertama-panen" in url for url in urls))
        self.assertTrue(any("amran-hari-kedua-panen" in url for url in urls))


class TestDiscoverIntegration(unittest.TestCase):
    def _cfg(self, **discovery_kwargs):
        raw = {
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "discovery": {
                "window_start": "2025-12-26",
                "window_end": "2026-12-26",
                **discovery_kwargs,
            },
        }
        return TopicConfig.model_validate(raw)

    class _Frontier:
        def __init__(self):
            self.items = []

        def add_candidates(self, items, portal):
            self.items.extend(items)
            return len(items)

    def test_probe_success_uses_wp_search_and_skips_sitemap(self):
        cfg = self._cfg()
        portals = [ResolvedPortal(
            domain="example.com", name="Ex", adapter="sitemap",
            sitemap_url="https://example.com/sitemap.xml",
            wp_api_base="https://example.com/wp-json/wp/v2",
        )]
        frontier = self._Frontier()
        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "probe_wp_rest", return_value=True), \
             patch.object(topic_harvester, "fetch_wordpress_rest_search", return_value=[
                 {"url": "https://example.com/2026/01/02/amran-a", "title": "Amran", "published_date": "2026-01-02"}
             ]), \
             patch.object(topic_harvester, "fetch_sitemap_urls", side_effect=AssertionError("sitemap should be skipped")):
            queued = topic_harvester.discover_topic_articles(cfg, frontier, days=365)
        self.assertEqual(queued, 1)
        self.assertEqual(frontier.items[0]["discovery_source"], "wordpress_rest")

    def test_wp_empty_falls_back_to_sitemap_with_window(self):
        cfg = self._cfg()
        portals = [ResolvedPortal(domain="example.com", name="Ex", adapter="sitemap")]
        frontier = self._Frontier()
        captured = {}

        def fake_sitemap(url, **kwargs):
            captured.update(kwargs)
            return [{"url": "https://example.com/2026/01/03/amran-b", "title": "Amran B", "published_date": "2026-01-03"}]

        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "probe_wp_rest", return_value=True), \
             patch.object(topic_harvester, "fetch_wordpress_rest_search", return_value=[]), \
             patch.object(topic_harvester, "fetch_sitemap_urls", side_effect=fake_sitemap):
            queued = topic_harvester.discover_topic_articles(cfg, frontier, days=365)
        self.assertEqual(queued, 1)
        self.assertEqual(frontier.items[0]["discovery_source"], "sitemap")
        self.assertEqual(captured["window_start"], "2025-12-26")
        self.assertEqual(captured["window_end"], "2026-12-26")

    def test_tag_source_adds_items_with_tag_source(self):
        cfg = self._cfg(sources=["tag"], tag_slugs=["amran-sulaiman"], max_tag_pages=5)
        portals = [ResolvedPortal(domain="example.com", name="Ex", adapter="sitemap")]
        frontier = self._Frontier()
        captured = {}

        def fake_tag(**kwargs):
            captured.update(kwargs)
            return [{"url": "https://example.com/2026/01/04/amran-c", "title": "Amran C", "published_date": "2026-01-04"}]

        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "fetch_wordpress_rest_search", side_effect=AssertionError("disabled")), \
             patch.object(topic_harvester, "fetch_sitemap_urls", side_effect=AssertionError("disabled")), \
             patch.object(topic_harvester, "discover_tag_pages", side_effect=fake_tag):
            queued = topic_harvester.discover_topic_articles(cfg, frontier, days=365)
        self.assertEqual(queued, 1)
        self.assertEqual(frontier.items[0]["discovery_source"], "tag")
        self.assertEqual(captured["slugs"], ["amran-sulaiman"])
        self.assertEqual(captured["max_pages"], 5)
        self.assertEqual(captured["start_date"], "2025-12-26")
        self.assertEqual(captured["end_date"], "2026-12-26")


class TestFrontierDiscoverySource(unittest.TestCase):
    def test_column_migrates_and_round_trips(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "frontier.db"
            conn = sqlite3.connect(db)
            conn.execute("""
                CREATE TABLE crawl_frontier (
                    url TEXT PRIMARY KEY,
                    portal TEXT NOT NULL,
                    title TEXT,
                    published_date TEXT,
                    archive_date TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    discovered_at TEXT NOT NULL,
                    fetched_at TEXT,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    error_message TEXT
                )
            """)
            conn.commit()
            conn.close()
            frontier = CrawlFrontier(str(db))
            frontier.add_candidates(
                [{"url": "https://x.example.com/1", "title": "t", "discovery_source": "tag"}],
                portal="p",
            )
            batch = frontier.get_pending_batch(limit=5)
            self.assertEqual(batch[0]["discovery_source"], "tag")
            frontier.close()

    def test_worker_records_carry_discovery_source_and_window_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "frontier.db")
            out = str(Path(tmp) / "out.jsonl")
            frontier = CrawlFrontier(db_path=db)
            frontier.add_candidates([
                {
                    "url": "https://example.com/2026/01/02/amran-a",
                    "title": "t",
                    "published_date": "2026-01-02",
                    "discovery_source": "tag",
                },
                {
                    "url": "https://example.com/2024/01/02/amran-old",
                    "title": "t",
                    "published_date": "2024-01-02",
                    "discovery_source": "sitemap",
                },
            ], portal="example_com")
            frontier.flush()
            frontier.close()

            async def fake_fetch_article(*args, **kwargs):
                return FetchResult("x" * 200, "direct_http", None, "Judul", "2026-01-02", 200, "ok")

            with patch.object(topic_harvester, "fetch_article", side_effect=fake_fetch_article):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=out,
                    db_path=db,
                    concurrency=2,
                    limit_per_worker=10,
                    window_start="2025-12-26",
                    window_end="2026-12-26",
                ))
            rows = [
                json.loads(line)
                for line in Path(out).read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
        by_url = {r["url"]: r for r in rows}
        self.assertEqual(len(rows), 2)
        first = by_url["https://example.com/2026/01/02/amran-a"]
        self.assertEqual(first["discovery_source"], "tag")
        self.assertEqual(first["date_status"], "ok")
        old = by_url["https://example.com/2024/01/02/amran-old"]
        self.assertEqual(old["discovery_source"], "sitemap")
        self.assertEqual(old["date_status"], "outside_window")


class TestDiscoveryConfigTagFields(unittest.TestCase):
    def test_max_tag_pages_default_and_override(self):
        self.assertEqual(DiscoveryConfig().max_tag_pages, 60)
        cfg = TopicConfig.model_validate({
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "discovery": {"max_tag_pages": 5, "tag_slugs": [" Amran-Sulaiman ", "/andi-amran-sulaiman/"]},
        })
        self.assertEqual(cfg.discovery.max_tag_pages, 5)
        self.assertEqual(cfg.discovery.tag_slugs, ["amran-sulaiman", "andi-amran-sulaiman"])


if __name__ == "__main__":
    unittest.main()
