import json
import re
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from processors import wayback


def _rows(*pairs):
    return json.dumps([[ts, url] for ts, url in pairs]).encode()


class WaybackTests(TestCase):
    def test_implicit_portal_mode_requires_nonempty_regex(self):
        with TemporaryDirectory() as folder:
            args = SimpleNamespace(portal=["antaranews.com"], start_date=date(2007, 1, 1),
                                   end_date=date(2007, 12, 31), regex=None, limit=100, delay=0,
                                   out=Path(folder) / "wayback.jsonl")
            with patch.object(wayback.default_http_client, "fetch", return_value=(200, b"[]", {})) as fetch:
                with self.assertRaisesRegex(ValueError, "article regex"):
                    wayback.run_wayback_discovery(args)
            fetch.assert_not_called()

    def test_disabled_portal_cannot_run_wildcard_discovery(self):
        with TemporaryDirectory() as folder:
            args = SimpleNamespace(portal=["tempo.co"], start_date=date(2007, 1, 1),
                                   end_date=date(2007, 12, 31), regex="/berita/", limit=100, delay=0,
                                   out=Path(folder) / "wayback.jsonl")
            with patch.object(wayback.default_http_client, "fetch", return_value=(200, b"[]", {})) as fetch:
                with self.assertRaisesRegex(ValueError, "disabled"):
                    wayback.run_wayback_discovery(args)
            fetch.assert_not_called()

    def test_parse_cdx_skips_header_and_bad_rows(self):
        body = json.dumps([
            ["timestamp", "original"],
            ["20070115120000", "http://www.kompas.com/read/2007/01/15/1/x"],
            ["short"],
            ["20070116090000", ""],
        ]).encode()
        rows = wayback.parse_cdx(body)
        self.assertEqual(rows, [{
            "timestamp": "20070115120000",
            "original": "http://www.kompas.com/read/2007/01/15/1/x",
        }])
        self.assertEqual(wayback.parse_cdx(b"not json"), [])

    def test_cdx_url_builds_query(self):
        url = wayback.cdx_url("kompas.com", date(2007, 1, 1), date(2007, 12, 31), 500)
        self.assertTrue(url.startswith("https://web.archive.org/cdx/search/cdx?"))
        self.assertIn("url=kompas.com", url)
        self.assertIn("from=20070101", url)
        self.assertIn("to=20071231", url)
        self.assertIn("limit=500", url)
        self.assertIn("collapse=urlkey", url)

    def test_discover_filters_host_and_regex_and_dedupes(self):
        pattern = re.compile(r"/read/\d{4}/\d{2}/\d{2}/\d+/")
        body = _rows(
            ("20070115120000", "http://www.kompas.com/read/2007/01/15/123/amran"),
            ("20070116090000", "http://www.kompas.com/read/2007/01/15/123/amran"),
            ("20070117090000", "http://www.kompas.com/tag/amran"),
            ("20070118090000", "http://other.example.org/read/2007/01/18/9/x"),
        )
        seen = {}

        def fake_fetch(url):
            seen["url"] = url
            return 200, body, {}

        items, counts = wayback.discover_wayback(
            ("kompas.com",), date(2007, 1, 1), date(2007, 12, 31),
            {"kompas.com": pattern}, delay=0, fetcher=fake_fetch,
        )
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["url"], "http://www.kompas.com/read/2007/01/15/123/amran")
        self.assertEqual(items[0]["queries"], ["wayback:20070115"])
        self.assertEqual(items[0]["wayback_timestamp"], "20070115120000")
        self.assertEqual(counts["kompas.com"], 1)
        self.assertIn("from=20070101", seen["url"])

    def test_discover_requires_regex_and_survives_failed_request(self):
        with self.assertRaises(ValueError):
            wayback.discover_wayback(
                ("unknown.example",), date(2007, 1, 1), date(2007, 1, 2), {}, delay=0,
                fetcher=lambda url: (200, b"[]", {}),
            )
        items, counts = wayback.discover_wayback(
            ("kompas.com",), date(2007, 1, 1), date(2007, 1, 2),
            {"kompas.com": re.compile(r"/read/")}, delay=0,
            fetcher=lambda url: (429, b"", {}),
        )
        self.assertEqual(items, [])
        self.assertEqual(dict(counts), {})

    def test_run_wayback_discovery_uses_registry_wayback_regex(self):
        body = _rows(
            ("20070115120000", "https://www.tvonenews.com/sport/oneprix/486274-lewis-hamilton-sebut-chemistry"),
            ("20070115120000", "https://www.tvonenews.com/sport/oneprix"),
        )
        with TemporaryDirectory() as directory:
            out = Path(directory) / "wayback.jsonl"
            args = SimpleNamespace(
                portal=["tvonenews.com"], start_date=date(2007, 1, 1), end_date=date(2007, 12, 31),
                regex=None, limit=100, delay=0, out=out,
            )
            with patch.object(wayback, "default_http_client") as client:
                client.fetch.return_value = (200, body, {})
                res = wayback.run_wayback_discovery(args)
        self.assertEqual(res["candidates"], 1)

    def test_kompas_registry_discovers_legacy_edition_articles(self):
        pattern = wayback.load_archive_registry()["kompas.com"].article_regex
        self.assertTrue(pattern.search("/kompas-cetak/9905/03/UTAMA/berita.htm"))
        self.assertFalse(pattern.search("/kompas-cetak/9905/03/"))
        self.assertTrue(pattern.search("/read/2007/01/15/123/berita"))

    def test_cdx_url_exact_omits_wildcard(self):
        url = wayback.cdx_url_exact("http://www.kompas.com/read/2007/01/15/1/x", date(2007, 1, 1), date(2007, 12, 31), 5)
        self.assertIn("url=http%3A%2F%2Fwww.kompas.com%2Fread%2F2007%2F01%2F15%2F1%2Fx", url)
        self.assertNotIn("matchType", url)
        self.assertIn("from=20070101", url)
        self.assertIn("limit=5", url)

    def test_discover_wayback_exact_picks_earliest_capture(self):
        body = _rows(
            ("20070620120000", "http://www.kompas.com/read/2007/01/15/1/x"),
            ("20070115120000", "http://www.kompas.com/read/2007/01/15/1/x"),
        )
        seen = []

        def fake_fetch(url):
            seen.append(url)
            return 200, body, {}

        items, misses = wayback.discover_wayback_exact(
            ["http://www.kompas.com/read/2007/01/15/1/x", "http://www.kompas.com/read/2007/01/15/1/x", ""],
            date(2007, 1, 1), date(2007, 12, 31), delay=0, fetcher=fake_fetch,
        )
        self.assertEqual(len(seen), 1)
        self.assertEqual(misses, 0)
        self.assertEqual(items, [{
            "url": "http://www.kompas.com/read/2007/01/15/1/x",
            "queries": ["wayback:20070115"],
            "wayback_timestamp": "20070115120000",
        }])

    def test_discover_wayback_exact_counts_misses_and_survives_errors(self):
        bodies = [b"[]", b"", json.dumps([["20070115120000", "http://x/read/1"]]).encode()]
        calls = []

        def fake_fetch(url):
            calls.append(url)
            body = bodies[len(calls) - 1]
            return (503 if len(calls) == 2 else 200), body, {}

        items, misses = wayback.discover_wayback_exact(
            ["http://x/read/1", "http://x/read/2", "http://x/read/3"],
            date(2007, 1, 1), date(2007, 12, 31), delay=0, fetcher=fake_fetch,
        )
        self.assertEqual(misses, 1)
        self.assertEqual([i["url"] for i in items], ["http://x/read/3"])

    def test_run_wayback_discovery_urls_file_mode(self):
        body = _rows(("20070615120000", "https://www.detik.com/berita/d-123/x"))
        with TemporaryDirectory() as directory:
            urls = Path(directory) / "urls.txt"
            urls.write_text("# candidates\nhttps://www.detik.com/berita/d-123/x\n", encoding="utf-8")
            out = Path(directory) / "wayback.jsonl"
            args = SimpleNamespace(
                portal=None, urls_file=urls, start_date=date(2007, 1, 1),
                end_date=date(2007, 12, 31), regex=None, limit=100, delay=0, out=out,
            )
            with patch.object(wayback, "default_http_client") as client:
                client.fetch.return_value = (200, body, {})
                res = wayback.run_wayback_discovery(args)
            lines = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(res["mode"], "exact")
        self.assertEqual(res["candidates"], 1)
        self.assertEqual(lines, [{"url": "https://www.detik.com/berita/d-123/x", "queries": ["wayback:20070615"],
                                  "wayback_timestamp": "20070615120000"}])

    def test_run_wayback_discovery_requires_portal_or_urls_file(self):
        with TemporaryDirectory() as directory:
            args = SimpleNamespace(
                portal=None, urls_file=None, start_date=date(2007, 1, 1),
                end_date=date(2007, 12, 31), regex=None, limit=100, delay=0,
                out=Path(directory) / "wayback.jsonl",
            )
            with self.assertRaises(ValueError):
                wayback.run_wayback_discovery(args)

    def test_run_wayback_discovery_writes_candidate_jsonl(self):
        body = _rows(("20070615120000", "https://www.detik.com/berita/d-123/x"))
        with TemporaryDirectory() as directory:
            out = Path(directory) / "wayback.jsonl"
            args = SimpleNamespace(
                portal=["detik.com"], start_date=date(2007, 1, 1), end_date=date(2007, 12, 31),
                regex=None, limit=100, delay=0, out=out,
            )
            with patch.object(wayback, "default_http_client") as client:
                client.fetch.return_value = (200, body, {})
                res = wayback.run_wayback_discovery(args)
            lines = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(res["candidates"], 1)
        self.assertEqual(res["by_portal"], {"detik.com": 1})
        self.assertEqual(lines, [{"url": "https://www.detik.com/berita/d-123/x", "queries": ["wayback:20070615"],
                                  "wayback_timestamp": "20070615120000"}])
