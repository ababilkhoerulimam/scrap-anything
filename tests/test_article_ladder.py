import unittest
from unittest.mock import patch

import requests

from processors import article_ladder
from processors.fetch_pipeline import FetchResult


class _FakeRuntime:
    def __init__(self, result, capture=None):
        self.result = result
        self.capture = capture or article_ladder._Capture()
        self.calls = []

    def fetch(self, url, domain):
        self.calls.append((url, domain))
        return self.result, self.capture


class ArticleLadderTests(unittest.TestCase):
    def test_uses_captured_html_when_ladder_returned_one(self):
        capture = article_ladder._Capture()
        capture.write("https://x.com/a?page=all", 200, "<html>ok</html>", "curl_impersonate")
        result = FetchResult(
            "Isi artikel yang sudah bersih.", "curl_impersonate", None,
            "Judul", "2025-01-01T00:00:00Z",
        )
        runtime = _FakeRuntime(result, capture)
        with patch.object(article_ladder, "_runtime", return_value=runtime):
            response = article_ladder.fetch_article_response("https://x.com/a", "x.com")
        self.assertEqual(runtime.calls, [("https://x.com/a", "x.com")])
        self.assertEqual(response.url, "https://x.com/a?page=all")
        self.assertEqual(response.text, "<html>ok</html>")
        self.assertEqual(response.content, b"<html>ok</html>")
        self.assertEqual(response.backend, "curl_impersonate")
        self.assertEqual(response.precleaned_content, "Isi artikel yang sudah bersih.")

    def test_direct_http_pick_uses_first_paginated_page(self):
        capture = article_ladder._Capture()
        capture.write("https://x.com/a?page=1", 200, "<html>page1</html>", "direct_http")
        capture.write("https://x.com/a?page=2", 200, "<html>page2</html>", "direct_http")
        result = FetchResult("Gabungan isi.", "direct_http", None)
        runtime = _FakeRuntime(result, capture)
        with patch.object(article_ladder, "_runtime", return_value=runtime):
            response = article_ladder.fetch_article_response("https://x.com/a", "x.com")
        self.assertEqual(response.text, "<html>page1</html>")

    def test_synthesizes_html_from_text_only_rung(self):
        result = FetchResult(
            "Baris satu.\nBaris dua.", "headless_browser", None,
            "Judul Berita", "2025-01-02T03:04:05Z",
        )
        runtime = _FakeRuntime(result)
        with patch.object(article_ladder, "_runtime", return_value=runtime):
            response = article_ladder.fetch_article_response("https://x.com/a", "x.com")
        self.assertIn('<meta property="article:published_time" content="2025-01-02T03:04:05Z">', response.text)
        self.assertIn("<title>Judul Berita</title>", response.text)
        self.assertIn("<p>Baris satu.</p><p>Baris dua.</p>", response.text)
        self.assertEqual(response.precleaned_content, "Baris satu.\nBaris dua.")
        self.assertEqual(response.backend, "headless_browser")

    def test_retries_without_single_page_param_after_404(self):
        capture = article_ladder._Capture()
        capture.write("https://x.com/a", 200, "<html>bare</html>", "curl_impersonate")
        good = FetchResult("Isi artikel.", "curl_impersonate", None, "Judul", "2025-01-01T00:00:00Z")
        not_found = FetchResult(None, None, "HTTP 404 Not Found")

        class Runtime:
            def __init__(self):
                self.calls = []

            def fetch(self, url, domain):
                self.calls.append((url, domain))
                if url.endswith("?page=all"):
                    return not_found, article_ladder._Capture()
                return good, capture

        runtime = Runtime()
        with patch.object(article_ladder, "_runtime", return_value=runtime):
            response = article_ladder.fetch_article_response("https://x.com/a?page=all", "x.com")
        self.assertEqual(runtime.calls, [
            ("https://x.com/a?page=all", "x.com"), ("https://x.com/a", "x.com"),
        ])
        self.assertEqual(response.url, "https://x.com/a")
        self.assertEqual(response.precleaned_content, "Isi artikel.")

    def test_failure_raises_http_error(self):
        result = FetchResult(None, None, "HTTP 404 Not Found")
        runtime = _FakeRuntime(result)
        with patch.object(article_ladder, "_runtime", return_value=runtime):
            with self.assertRaises(requests.HTTPError):
                article_ladder.fetch_article_response("https://x.com/a", "x.com")


if __name__ == "__main__":
    unittest.main()
