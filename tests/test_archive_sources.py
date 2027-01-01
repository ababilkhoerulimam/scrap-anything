import json
import re
from datetime import date
from gzip import compress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from urllib.parse import parse_qs, urlsplit

from processors import discovery_sources as sources
from processors.archive_registry import ArchiveSpec, load_archive_registry


def _json_body(payload):
    return json.dumps(payload).encode()


class WordPressDiscoveryTests(TestCase):
    def test_stops_when_full_wordpress_page_repeats(self):
        pages = []

        def fetcher(url):
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url.endswith("/wp-json/"):
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            page = parse_qs(urlsplit(url).query)["page"][0]
            pages.append(page)
            if page == "3":
                return 400, b"", {}
            return 200, _json_body([{"link": "https://news.example/berita/1"}]), {}

        self.assertEqual(len(sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), per_page=1, fetcher=fetcher,
        )), 1)
        self.assertEqual(pages, ["1", "2"])

    def test_candidate_limit_stops_fetching_wordpress_pages(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url.endswith("/wp-json/"):
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            return 200, _json_body([{"link": "https://news.example/berita/1"}]), {}

        items = sources.discover_wordpress("news.example", date(2025, 1, 1), date(2025, 2, 1),
                                           per_page=1, max_candidates=1, fetcher=fetcher)
        self.assertEqual(len(items), 1)
        self.assertEqual(len(calls), 3)

    def test_enumerates_every_page_per_month(self):
        base = "https://news.example/wp-json/"
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url == base:
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            query = parse_qs(urlsplit(url).query)
            page = query["page"][0]
            if page == "1":
                return 200, _json_body([
                    {"link": "https://news.example/berita/1/a", "date": "2025-01-03T08:00:00"},
                    {"link": "https://news.example/berita/2/b", "date": "2025-01-04T09:00:00"},
                    {"link": "https://news.example/tag/mbg", "date": "2025-01-04T09:00:00"},
                    {"link": "https://other.example/berita/3/c", "date": "2025-01-04T09:00:00"},
                ]), {}
            if page == "2":
                return 200, _json_body([
                    {"link": "https://news.example/berita/4/d", "date": "2025-01-20T10:00:00"},
                ]), {}
            return 400, _json_body({"code": "rest_post_invalid_page_number"}), {}

        items = sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            per_page=2, delay=0, fetcher=fetcher,
        )
        self.assertEqual([item["url"] for item in items], [
            "https://news.example/berita/1/a",
            "https://news.example/berita/2/b",
            "https://news.example/berita/4/d",
        ])
        self.assertEqual(items[0]["date_hint"], "2025-01-03")
        self.assertEqual(items[0]["queries"], [f"wordpress:{base}"])
        self.assertEqual(len([c for c in calls if "/wp/v2/posts" in c]), 2)

    def test_returns_empty_without_posts_route(self):
        def fetcher(url):
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            return 200, _json_body({"routes": {"/wp/v2/pages": {}}}), {}

        self.assertEqual(sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), fetcher=fetcher,
        ), [])

    def test_applies_article_regex(self):
        def fetcher(url):
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url.endswith("/wp-json/"):
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            return 200, _json_body([
                {"link": "https://news.example/berita/1/a", "date": "2025-01-03T08:00:00"},
                {"link": "https://news.example/foto/2/b", "date": "2025-01-04T09:00:00"},
            ]), {}

        items = sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            article_regex=re.compile(r"/berita/"), fetcher=fetcher,
        )
        self.assertEqual([i["url"] for i in items], ["https://news.example/berita/1/a"])

    def test_skips_discovery_when_robots_disallows_the_api(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 200, b"User-agent: *\nDisallow: /wp-json/\n", {}
            raise AssertionError("disallowed request sent")

        from collections import Counter
        metrics = Counter()
        items = sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), fetcher=fetcher, metrics=metrics,
        )
        self.assertEqual(items, [])
        self.assertEqual(calls, ["https://news.example/robots.txt"])
        self.assertEqual(metrics["robots_disallowed"], 1)

    def test_respect_robots_false_skips_robots_request(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                raise AssertionError("robots request sent")
            if url.endswith("/wp-json/"):
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            return 200, _json_body([{"link": "https://news.example/berita/1"}]), {}

        items = sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), per_page=1,
            fetcher=fetcher, respect_robots=False,
        )
        self.assertEqual([item["url"] for item in items], ["https://news.example/berita/1"])
        self.assertNotIn("https://news.example/robots.txt", calls)

    def test_includes_rendered_post_title_for_prefiltering(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url.endswith("/wp-json/"):
                return 200, _json_body({"routes": {"/wp/v2/posts": {}}}), {}
            return 200, _json_body([
                {"link": "https://news.example/berita/1/a", "date": "2025-01-03T08:00:00",
                 "title": {"rendered": "Program MBG <b>Gratis</b>"}},
            ]), {}

        items = sources.discover_wordpress(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), per_page=1, fetcher=fetcher,
        )
        self.assertEqual(items[0]["title"], "Program MBG Gratis")
        self.assertTrue(any("title" in call for call in calls if "/wp/v2/posts" in call))


class SitemapDiscoveryTests(TestCase):
    def test_extracts_news_title_for_prefiltering(self):
        sitemap = (
            '<urlset xmlns:news="urn:news">'
            '<url><loc>https://news.example/berita/2025/01/06/x</loc>'
            '<news:news><news:title>Program MBG Gratis</news:title></news:news></url>'
            '</urlset>'
        ).encode()

        def fetcher(url):
            if url.endswith("/sitemap.xml"):
                return 200, sitemap, {}
            return 404, b"", {}

        items = sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            sitemap_url="https://news.example/sitemap.xml", max_sitemaps=1, fetcher=fetcher,
        )
        self.assertEqual(items[0]["title"], "Program MBG Gratis")

    def test_truncated_gzip_does_not_stop_next_sitemap(self):
        def fetcher(url):
            if url.endswith("/sitemap.xml"):
                return 200, compress(b"<urlset/>")[:-4], {}
            if url.endswith("/sitemap_index.xml"):
                return 200, b"<urlset><url><loc>https://news.example/berita/1</loc></url></urlset>", {}
            return 404, b"", {}

        items = sources.discover_sitemap("news.example", date(2025, 1, 1), date(2025, 1, 31),
                                         max_sitemaps=2, fetcher=fetcher)
        self.assertEqual([item["url"] for item in items], ["https://news.example/berita/1"])

    def test_follows_index_prioritizes_year_and_filters_range(self):
        index = "https://news.example/sitemap_index.xml"
        old_child = "https://news.example/sitemap-2020.xml"
        child = "https://news.example/sitemap-2025.xml"
        bodies = {
            "https://news.example/robots.txt": b"Sitemap: https://news.example/sitemap_index.xml\n",
            index: f"<sitemapindex><sitemap><loc>{old_child}</loc></sitemap>"
                   f"<sitemap><loc>{child}</loc></sitemap></sitemapindex>".encode(),
            old_child: b"<urlset><url><loc>https://news.example/berita/2020/01/01/x</loc></url></urlset>",
            child: compress(b"""
                <urlset xmlns:news="urn:news">
                  <url><loc>https://news.example/berita/2025/01/06/mbg</loc>
                    <news:news><news:publication_date>2025-01-06</news:publication_date></news:news>
                  </url>
                  <url><loc>https://news.example/berita/2024/12/31/lama</loc></url>
                  <url><loc>https://news.example/tag/mbg</loc></url>
                  <url><loc>https://other.example/berita/2025/01/07/x</loc></url>
                </urlset>
            """),
        }
        calls = []

        def fetcher(url):
            calls.append(url)
            if url in bodies:
                return 200, bodies[url], {}
            return 404, b"", {}

        items = sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            max_sitemaps=10, delay=0, fetcher=fetcher,
        )
        self.assertEqual([i["url"] for i in items], ["https://news.example/berita/2025/01/06/mbg"])
        self.assertEqual(items[0]["date_hint"], "2025-01-06")
        self.assertLess(calls.index(child), calls.index(old_child))

    def test_respect_robots_false_skips_robots_request(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                raise AssertionError("robots request sent")
            if url.endswith("/sitemap.xml"):
                return 200, b"<urlset><url><loc>https://news.example/berita/1</loc></url></urlset>", {}
            return 404, b"", {}

        items = sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31), sitemap_url="https://news.example/sitemap.xml",
            max_sitemaps=1, fetcher=fetcher, respect_robots=False,
        )
        self.assertEqual([item["url"] for item in items], ["https://news.example/berita/1"])
        self.assertNotIn("https://news.example/robots.txt", calls)

    def test_respects_max_sitemaps(self):
        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            return 404, b"", {}

        self.assertEqual(sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            max_sitemaps=2, fetcher=fetcher,
        ), [])
        self.assertEqual(len(calls), 1 + 2)

    def test_robots_transport_failure_is_not_cached(self):
        from collections import Counter

        attempts = []

        def robots_fetch(url):
            attempts.append(url)
            if len(attempts) == 1:
                return None
            return 404, ""

        policy = sources.RobotsPolicy(robots_fetch)
        self.assertFalse(policy.wait("https://news.example/a"))
        self.assertTrue(policy.wait("https://news.example/a"))
        self.assertEqual(len(attempts), 2)

    def test_redirect_to_disallowed_path_is_blocked(self):
        from collections import Counter

        calls = []

        def fetcher(url):
            calls.append(url)
            if url.endswith("/robots.txt"):
                return 200, b"User-agent: *\nDisallow: /private/\n", {}
            if url.endswith("/sitemap.xml"):
                return 302, b"", {"Location": "https://news.example/private/sitemap.xml"}
            if "/private/" in url:
                raise AssertionError("disallowed redirect target fetched")
            return 404, b"", {}

        metrics = Counter()
        items = sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            sitemap_url="https://news.example/sitemap.xml", max_sitemaps=3, fetcher=fetcher, metrics=metrics,
        )
        self.assertEqual(items, [])
        self.assertEqual(metrics["robots_disallowed"], 1)
        self.assertNotIn("https://news.example/private/sitemap.xml", calls)

    def test_redirect_to_other_domain_is_blocked(self):
        from collections import Counter

        def fetcher(url):
            if url.endswith("/robots.txt"):
                return 404, b"", {}
            if url.endswith("/sitemap.xml"):
                return 302, b"", {"Location": "https://other.example/sitemap.xml"}
            raise AssertionError("off-domain redirect target fetched")

        metrics = Counter()
        items = sources.discover_sitemap(
            "news.example", date(2025, 1, 1), date(2025, 1, 31),
            sitemap_url="https://news.example/sitemap.xml", max_sitemaps=2, fetcher=fetcher, metrics=metrics,
        )
        self.assertEqual(items, [])
        self.assertEqual(metrics["off_domain_redirect"], 1)


class RegistryModeTests(TestCase):
    def test_new_modes_load_without_regex_and_carry_fields(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "archives.json"
            path.write_text(json.dumps({
                "wp.example.com": {
                    "discovery_mode": "wordpress",
                    "wp_api_base": "https://wp.example.com/wp-json/",
                    "rate_limit_rps": 2,
                },
                "sm.example.com": {"discovery_mode": "sitemap", "sitemap_url": "https://sm.example.com/sitemap.xml"},
                "manual.example.com": {"discovery_mode": "manual", "enabled": False},
                "bad.example.com": {"discovery_mode": "wordpress", "article_regex": "("},
            }), encoding="utf-8")
            registry = load_archive_registry(path)
        self.assertEqual(sorted(registry), ["manual.example.com", "sm.example.com", "wp.example.com"])
        self.assertEqual(registry["wp.example.com"].wp_api_base, "https://wp.example.com/wp-json/")
        self.assertEqual(registry["wp.example.com"].rate_limit_rps, 2.0)
        self.assertEqual(registry["sm.example.com"].sitemap_url, "https://sm.example.com/sitemap.xml")
        self.assertFalse(registry["manual.example.com"].enabled)

    def test_dispatcher_skips_disabled_and_handles_other_modes(self):
        disabled = ArchiveSpec(
            "x.example.com", "", re.compile(r""), discovery_mode="wordpress", enabled=False,
        )
        self.assertEqual(sources.discover_for_spec(disabled, date(2025, 1, 1), date(2025, 1, 31)), [])
        index_spec = ArchiveSpec("x.example.com", "https://x/{page}", re.compile(r"/x/"), discovery_mode="index")
        self.assertEqual(sources.discover_for_spec(index_spec, date(2025, 1, 1), date(2025, 1, 31)), [])
