from collections import Counter
from datetime import date
from gzip import compress
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import historical_discovery as discovery


class HistoricalDiscoveryTests(TestCase):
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
