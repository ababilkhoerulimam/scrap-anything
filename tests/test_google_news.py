"""Google News RSS query builder, parser, link resolver, and search filter."""

import hashlib
import os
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
    def test_recent_feed_cache_expires(self):
        from datetime import date

        day = date.today().isoformat()
        with tempfile.TemporaryDirectory() as folder, patch.object(
            google_news.default_http_client, "fetch", return_value=(200, b"<rss><channel/></rss>", {}),
        ) as fetch:
            cache = Path(folder)
            args = (["detik.com"], ["Prabowo"], day, day)
            google_news.search_google_news(*args, cache_dir=cache)
            cached = next(cache.glob("*.xml"))
            os.utime(cached, (0, 0))
            google_news.search_google_news(*args, cache_dir=cache)
            self.assertEqual(fetch.call_count, 2)

    def test_feed_rate_limit_stops_next_query_and_honors_http_date(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(
            google_news.default_http_client, "fetch",
            return_value=(429, b"", {"retry-after": "Thu, 01 Jan 1970 00:03:20 GMT"}),
        ) as fetch, patch.object(google_news, "time", return_value=100):
            state = google_news.NewsSearchState(Path(folder))
            results = google_news.search_google_news(["detik.com"], ["one", "two"], "2024-10-20", "2024-10-20",
                                                    state=state)
            self.assertEqual(results, [])
            fetch.assert_called_once()
            report = state.report()["detik.com"]
            self.assertEqual(report["feed_rate_limited"], 1)
            self.assertEqual(report["feeds_deferred"], 1)
            self.assertEqual(report["retry_after_seconds"], 100)

    def test_rate_limit_defers_pending_links_and_resume_reuses_resolved_urls(self):
        from datetime import date

        redirects = []
        rpc_responses = iter([
            (200, BATCHEXECUTE_BODY, {}),
            (429, b"", {"Retry-After": "120"}),
            (200, BATCHEXECUTE_BODY, {}),
        ])

        def fetch(url, **kwargs):
            if "/rss/search" in url:
                return 200, RSS_BODY, {}
            if url == google_news.BATCHEXECUTE_URL:
                self.assertEqual(kwargs["max_retries"], 0)
                return next(rpc_responses)
            redirects.append(url)
            return 200, b'<div data-n-a-sg="sig" data-n-a-ts="123"></div>', {}

        with tempfile.TemporaryDirectory() as folder, patch.object(
            google_news.default_http_client, "fetch", side_effect=fetch
        ), patch.object(google_news, "time") as clock:
            cache = Path(folder)
            inputs = (["detik.com"], ["Prabowo"], str(date(2024, 10, 20)), "2024-10-20")
            clock.return_value = 100
            first = google_news.NewsSearchState(cache)
            self.assertEqual(len(google_news.search_google_news(*inputs, state=first, resolve_workers=1)), 1)
            self.assertEqual(first.report()["detik.com"]["resolve_rate_limited"], 1)
            self.assertEqual(first.report()["detik.com"]["retry_after_seconds"], 120)
            self.assertEqual(len(redirects), 2)

            clock.return_value = 110
            paused = google_news.NewsSearchState(cache)
            self.assertEqual(len(google_news.search_google_news(*inputs, state=paused, resolve_workers=1)), 1)
            self.assertEqual(paused.report()["detik.com"]["resolve_deferred"], 1)
            self.assertEqual(len(redirects), 2)

            clock.return_value = 220
            resumed = google_news.NewsSearchState(cache)
            self.assertEqual(len(google_news.search_google_news(*inputs, state=resumed, resolve_workers=1)), 2)
            self.assertEqual(resumed.report()["detik.com"]["resolution_cache_hits"], 1)
            self.assertEqual(len(redirects), 3)

    def test_cache_ignores_bad_rss_on_disk_and_from_http(self):
        with tempfile.TemporaryDirectory() as folder:
            cache = Path(folder)
            url = google_news.rss_url(google_news.build_rss_query("Prabowo", "detik.com", "2024-10-20", "2024-10-20"))
            cached = cache / (hashlib.sha256(url.encode()).hexdigest() + ".xml")
            cached.write_bytes(b"<rss><channel>")
            with patch.object(google_news.default_http_client, "fetch", side_effect=[
                (200, b"<html><body>Temporary error</body></html>", {}),
                (200, RSS_BODY, {}),
            ]) as fetch, patch.object(google_news, "resolve_link", return_value="https://detik.com/berita/valid"):
                search_args = (["detik.com"], ["Prabowo"], "2024-10-20", "2024-10-20")
                self.assertEqual(google_news.search_google_news(*search_args, cache_dir=cache), [])
                self.assertEqual(cached.read_bytes(), b"<rss><channel>")
                self.assertTrue(google_news.search_google_news(*search_args, cache_dir=cache))
                self.assertTrue(google_news.search_google_news(*search_args, cache_dir=cache))
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(cached.read_bytes(), RSS_BODY)

    def test_title_filter_drops_unrelated_feed_items_before_resolve(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(
            google_news.default_http_client, "fetch", return_value=(200, RSS_BODY, {})
        ), patch.object(
            google_news, "resolve_link", return_value="https://news.detik.com/berita/d-1/prabowo"
        ) as resolve:
            state = google_news.NewsSearchState(Path(folder))
            results = google_news.search_google_news(
                ["detik.com"], ["Prabowo"], "2024-10-20", "2024-10-20", state=state, resolve_workers=1,
            )
            report = state.report()["detik.com"]
        self.assertEqual(len(results), 2)
        self.assertEqual(report["items_filtered"], 1)
        resolved_links = [call.args[0] for call in resolve.call_args_list]
        self.assertFalse(any("CBMiCCC" in link for link in resolved_links))

    def test_deferred_links_are_persisted_and_resolved_on_next_run(self):
        from datetime import date

        responses = iter([
            (200, BATCHEXECUTE_BODY, {}),
            (429, b"", {"Retry-After": "120"}),
            (200, BATCHEXECUTE_BODY, {}),
        ])

        def fetch(url, **kwargs):
            if "/rss/search" in url:
                return 200, RSS_BODY, {}
            if url == google_news.BATCHEXECUTE_URL:
                return next(responses)
            return 200, b'<div data-n-a-sg="sig" data-n-a-ts="123"></div>', {}

        with tempfile.TemporaryDirectory() as folder, patch.object(
            google_news.default_http_client, "fetch", side_effect=fetch
        ), patch.object(google_news, "time") as clock:
            cache = Path(folder)
            day = str(date(2024, 10, 20))
            clock.return_value = 100
            first = google_news.NewsSearchState(cache)
            first_results = google_news.search_google_news(
                ["detik.com"], ["Prabowo"], day, day, state=first, resolve_workers=1,
            )
            self.assertEqual(len(first_results), 1)
            self.assertEqual(first.report()["detik.com"]["deferred_pending"], 1)

            clock.return_value = 220
            second = google_news.NewsSearchState(cache)
            self.assertEqual(len(second.deferred_links()), 1)
            second_results = google_news.search_google_news(
                ["detik.com"], ["Berbeda"], day, day, state=second, resolve_workers=1,
            )
            report = second.report()["detik.com"]
            remaining = second.deferred_links()
        self.assertEqual(len(second_results), 1)
        self.assertEqual(second_results[0]["url"], "https://news.detik.com/berita/d-1/prabowo")
        self.assertEqual(report["deferred_pending"], 0)
        self.assertEqual(report["deferred_retried"], 1)
        self.assertEqual(remaining, [])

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
        def fake_fetch(url, **kwargs):
            return 200, RSS_BODY, {}

        def fake_resolve(link, **kwargs):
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

        def fake_fetch(url, **kwargs):
            rss_calls.append(url)
            return 200, RSS_BODY, {}

        def fake_resolve(link, **kwargs):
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
