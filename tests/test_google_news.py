"""Google News RSS query builder, parser, link resolver, and search filter."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from processors import google_news


RSS_BODY = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>feed</title>
<item>
  <title>Prabowo pidato di Jakarta - detik.com</title>
  <link>https://news.google.com/rss/articles/CBMiAAA?oc=5</link>
  <pubDate>Sun, 20 Oct 2024 10:00:00 GMT</pubDate>
  <source url="https://www.detik.com">detik.com</source>
</item>
<item>
  <title>Tag Prabowo - detik.com</title>
  <link>https://news.google.com/rss/articles/CBMiBBB?oc=5</link>
  <pubDate>Sun, 20 Oct 2024 11:00:00 GMT</pubDate>
  <source url="https://www.detik.com">detik.com</source>
</item>
<item>
  <title>Berita lain - kompas.com</title>
  <link>https://news.google.com/rss/articles/CBMiCCC?oc=5</link>
  <pubDate>Sun, 20 Oct 2024 12:00:00 GMT</pubDate>
  <source url="https://www.kompas.com">kompas.com</source>
</item>
</channel></rss>
"""

BATCHEXECUTE_BODY = (
    ")]}'\n"
    '[["wrb.fr","Fbv4je","[\\"garturlres\\",\\"https://news.detik.com/berita/d-1/prabowo\\",1]",null,null,null,""],'
    '["di",21]]'
).encode()


class GoogleNewsTests(unittest.TestCase):
    def test_build_query_is_domain_specific_and_covers_end_date(self):
        query = google_news.build_rss_query("Prabowo", "detik.com", "2024-10-20", "2024-10-31")
        self.assertEqual(query, "site:detik.com Prabowo after:2024-10-20 before:2024-11-01")

    def test_parse_rss_strips_publisher_suffix_and_parses_date(self):
        items = google_news.parse_rss(RSS_BODY)
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0]["title"], "Prabowo pidato di Jakarta")
        self.assertEqual(items[0]["source_url"], "https://www.detik.com")
        self.assertEqual(items[0]["published_date"], "2024-10-20T10:00:00Z")

    def test_parse_rss_returns_empty_on_broken_xml(self):
        self.assertEqual(google_news.parse_rss(b"<rss><channel>"), [])

    def test_resolve_link_fetches_page_then_posts_batchexecute(self):
        calls = []

        def fake_fetch(url, data=None, headers=None, timeout=12.0, use_jitter=False):
            calls.append((url, data, headers))
            if "batchexecute" in url:
                return 200, BATCHEXECUTE_BODY, {}
            return 200, b'<html><div data-n-a-sg="SIG123" data-n-a-ts="1700000000"></div></html>', {}

        with patch.object(google_news.default_http_client, "fetch", side_effect=fake_fetch):
            url = google_news.resolve_link("https://news.google.com/rss/articles/CBMiAAA?oc=5")
        self.assertEqual(url, "https://news.detik.com/berita/d-1/prabowo")
        self.assertEqual(len(calls), 2)
        self.assertIn(b"f.req=", calls[1][1])
        self.assertEqual(calls[1][2]["Content-Type"], "application/x-www-form-urlencoded;charset=UTF-8")

    def test_resolve_link_returns_none_when_page_lacks_signature(self):
        with patch.object(google_news.default_http_client, "fetch", return_value=(200, b"<html></html>", {})):
            self.assertIsNone(google_news.resolve_link("https://news.google.com/rss/articles/CBMiAAA"))

    def test_extract_resolved_url_ignores_non_json(self):
        self.assertIsNone(google_news._extract_resolved_url("not json"))

    def test_search_filters_by_source_domain_and_skips_listing_pages(self):
        def fake_fetch(url, timeout=12.0, use_jitter=False):
            return 200, RSS_BODY, {}

        def fake_resolve(link, timeout=12.0):
            if "CBMiAAA" in link:
                return "https://news.detik.com/berita/d-1/prabowo"
            return "https://www.detik.com/tag/prabowo"

        with patch.object(google_news.default_http_client, "fetch", side_effect=fake_fetch), \
             patch.object(google_news, "resolve_link", side_effect=fake_resolve):
            results = google_news.search_google_news(["detik.com"], ["Prabowo"], "2024-10-20", "2024-10-20")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["url"], "https://news.detik.com/berita/d-1/prabowo")
        self.assertEqual(results[0]["provenance"], "site:detik.com Prabowo after:2024-10-20 before:2024-10-21")

    def test_search_reuses_rss_cache_across_runs(self):
        rss_calls = []

        def fake_fetch(url, timeout=12.0, use_jitter=False):
            rss_calls.append(url)
            return 200, RSS_BODY, {}

        def fake_resolve(link, timeout=12.0):
            if "CBMiAAA" in link:
                return "https://news.detik.com/berita/d-1/prabowo"
            return "https://www.detik.com/tag/prabowo"

        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(google_news.default_http_client, "fetch", side_effect=fake_fetch), \
             patch.object(google_news, "resolve_link", side_effect=fake_resolve):
            first = google_news.search_google_news(
                ["detik.com"], ["Prabowo"], "2024-10-20", "2024-10-20", cache_dir=Path(tmp))
            second = google_news.search_google_news(
                ["detik.com"], ["Prabowo"], "2024-10-20", "2024-10-20", cache_dir=Path(tmp))
        self.assertEqual(len(first), 1)
        self.assertEqual(len(second), 1)
        self.assertEqual(len(rss_calls), 1)

    def test_search_windows_split_by_month_and_quarter(self):
        self.assertEqual(list(google_news.search_windows("2025-01-06", "2025-04-10", "month")), [
            ("2025-01-06", "2025-02-05"),
            ("2025-02-06", "2025-03-05"),
            ("2025-03-06", "2025-04-05"),
            ("2025-04-06", "2025-04-10"),
        ])
        self.assertEqual(list(google_news.search_windows("2025-01-06", "2025-07-10", "quarter")), [
            ("2025-01-06", "2025-04-05"),
            ("2025-04-06", "2025-07-05"),
            ("2025-07-06", "2025-07-10"),
        ])
