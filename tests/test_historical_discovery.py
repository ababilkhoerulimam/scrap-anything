from collections import Counter
from datetime import date
from gzip import compress
from threading import Lock
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import historical_discovery as discovery
from processors.archive_registry import load_archive_registry


class HistoricalDiscoveryTests(TestCase):
    def _args(self, **overrides):
        options = dict(start_date=date(2025, 1, 1), end_date=date(2025, 1, 31), max_sitemaps=3,
                       candidate_limit=1, full=False, wordpress=False, index_step=0, index_pages=1,
                       edition_page=[], query=[], search_period="year", wayback_limit=0, verify=0, related=0)
        return SimpleNamespace(**{**options, **overrides})

    def test_full_generic_sitemap_ignores_candidate_limit(self):
        items = [("https://news.example/one", "sitemap:source", None),
                 ("https://news.example/two", "sitemap:source", None)]
        with patch.object(discovery, "sitemap_candidates", return_value=iter(items)):
            report = discovery.discover_portal("news.example", None, [], self._args(full=True), Lock())
        self.assertEqual(len(report["candidates"]), 2)

    def test_disabled_portal_keeps_imported_seeds_without_network_discovery(self):
        spec = load_archive_registry()["tempo.co"]
        seed = {"url": "https://tempo.co/berita/lama", "queries": ["local"]}
        with patch.object(discovery, "sitemap_candidates", return_value=[]) as sitemap, patch.object(
            discovery, "search_google_news", return_value=[]
        ) as rss:
            report = discovery.discover_portal("tempo.co", spec, [seed], self._args(query=["news"]), Lock())
        sitemap.assert_not_called()
        rss.assert_not_called()
        self.assertEqual(report["candidates"], [seed])

    def test_nested_sitemap_does_not_confuse_lastmod_with_publication(self):
        url = "https://news.example/sitemap.xml"
        child = "https://news.example/issues-1999.xml.gz"
        bodies = {
            url: f"<sitemapindex><sitemap><loc>{child}</loc></sitemap></sitemapindex>".encode(),
            child: compress(b"""
                <urlset xmlns:news="urn:news">
                  <url><loc>https://news.example/berita/lama</loc><lastmod>2026-12-01</lastmod></url>
                  <url><loc>https://news.example/berita/baru</loc>
                    <news:news><news:publication_date>2026-12-01</news:publication_date></news:news>
                  </url>
                  <url><loc>https://outside.example/berita/lama</loc></url>
                </urlset>
            """),
        }
        client = SimpleNamespace(
            domain="news.example", robots=lambda _: ("https://news.example", Mock(site_maps=lambda: [url])),
            get=lambda link: SimpleNamespace(content=bodies[link], ok=True, url=link),
        )
        args = SimpleNamespace(start_date=date(1999, 1, 1), end_date=date(1999, 12, 31), max_sitemaps=2)
        counts = Counter()
        self.assertEqual(list(discovery.sitemap_candidates(client, args, counts)), [
            ("https://news.example/berita/lama", f"sitemap:{child}", None),
        ])
        self.assertEqual(counts["sitemaps_parsed"], 2)

    def test_google_news_mode_uses_rss_when_query_given_without_generic_sitemap(self):
        spec = load_archive_registry()["antaranews.com"]
        self.assertEqual(spec.discovery_mode, "google_news")
        hit = {"url": "https://www.antaranews.com/berita/123/demo", "provenance": "site:antaranews.com demo"}
        with patch.object(discovery, "search_google_news", return_value=[hit]) as rss, patch.object(
            discovery, "sitemap_candidates", side_effect=AssertionError("generic sitemap must not run")
        ):
            report = discovery.discover_portal(
                "antaranews.com", spec, [], self._args(query=["demo"]), Lock()
            )
        self.assertEqual(rss.call_count, 1)
        self.assertEqual([row["url"] for row in report["candidates"]], [hit["url"]])

    def test_wayback_mode_does_not_run_generic_sitemap(self):
        spec = load_archive_registry()["tvonenews.com"]
        self.assertEqual(spec.discovery_mode, "wayback")
        with patch.object(
            discovery, "sitemap_candidates", side_effect=AssertionError("generic sitemap must not run")
        ):
            report = discovery.discover_portal("tvonenews.com", spec, [], self._args(), Lock())
        self.assertEqual(report["candidates"], [])

    def test_resume_reuses_completed_portal_and_writes_compatible_manifest(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(
                portal=["news.example"], all_portals=False,
                start_date=date(1995, 1, 1), end_date=date(2019, 12, 31), capture_start=None, capture_end=None,
                max_sitemaps=1, candidate_limit=10, index_pages=1, index_step=0, workers=1,
                verify=1, related=0, wayback_limit=0, edition_page=[], seeds=[], resume=False,
                out=root / "manifest.jsonl",
            )
            candidate = {
                "url": "https://news.example/berita",
                "queries": ["sitemap:https://news.example/sitemap.xml"],
                "wayback_timestamp": "20000904060000",
            }
            result = {"domain": "news.example", "candidates": [candidate], "verified": [], "editions": []}
            with patch.object(discovery, "discover_portal", return_value=result) as remote:
                discovery.run_discovery(args)
                args.resume = True
                summary = discovery.run_discovery(args)
            remote.assert_called_once()
            self.assertEqual(summary["candidates"], 1)
            self.assertEqual(json.loads(args.out.read_text(encoding="utf-8")), candidate)
