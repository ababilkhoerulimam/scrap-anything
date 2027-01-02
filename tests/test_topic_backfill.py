from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import requests

from scripts import topic_backfill


class TopicBackfillTests(TestCase):
    def test_registry_rss_uses_topic_keywords_and_skips_disabled_portals(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["antaranews.com", "tempo.co"])
            with patch.object(topic_backfill, "search_google_news", return_value=[]) as search:
                report = topic_backfill.run_backfill(args)
            self.assertEqual(report["candidates"], 0)
            self.assertEqual(search.call_args.args[:2], (("antaranews.com",), ["prabowo"]))

    def test_reports_rate_limited_rss_even_when_dated_index_yields_an_article(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["antaranews.com", "detik.com"])
            article = "https://news.detik.com/berita/d-123/demo"

            def blocked(domains, queries, start, end, *, state):
                state.count(domains[0], "resolve_rate_limited")
                state.defer({"Retry-After": "120"})
                return []

            with patch.object(topic_backfill, "search_google_news", side_effect=blocked), patch.object(
                topic_backfill, "archive_links", return_value=({article: "index"}, 1)
            ), patch.object(topic_backfill, "extract_candidate", return_value=(
                "accepted", {"url": article, "publish_date": "2024-10-20T01:00:00+07:00", "content": "article",
                             "discovery_queries": ["index"]},
            )):
                report = topic_backfill.run_backfill(args)
            self.assertEqual(report["articles"], 1)
            self.assertEqual(report["discovery_sources"]["google_news"]["by_portal"]["antaranews.com"]["status"],
                             "rate_limited")
            self.assertEqual(report["discovery_sources"]["index"]["unique_candidates"], 1)
            self.assertEqual(report["discovery_sources"]["index"]["article_status"], {"accepted": 1})
            stored = json.loads(Path(report["report"]).read_text(encoding="utf-8"))
            self.assertEqual(stored["discovery_sources"], report["discovery_sources"])

    def test_prefilter_drops_unrelated_spec_candidates_before_fetch(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["beritajatim.com"], prefilter_candidates=True)
            items = [
                {"url": "https://beritajatim.com/berita/olahraga", "queries": ["wordpress:x"],
                 "title": "Prabowo Hadiri Upacara"},
                {"url": "https://beritajatim.com/berita/bola", "queries": ["wordpress:x"],
                 "title": "Hasil Pertandingan Bola"},
            ]
            accepted = ("accepted", {
                "url": "https://beritajatim.com/berita/olahraga", "topic": "example",
                "publish_date": "2024-10-20T01:00:00+07:00",
                "content": "article", "discovery_queries": ["wordpress:x"],
            })
            with patch.object(topic_backfill, "discover_for_spec", return_value=items), patch.object(
                topic_backfill, "extract_candidate", return_value=accepted
            ) as extract:
                report = topic_backfill.run_backfill(args)
            self.assertEqual(extract.call_count, 1)
            self.assertEqual(report["candidates"], 1)
            self.assertEqual(report["candidates_filtered"], 1)

    def test_resume_prefilter_drops_saved_unmatched_candidates(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            first_args = self._args(root, portal=["beritajatim.com"], resume=True)
            items = [
                {"url": "https://beritajatim.com/berita/prabowo", "queries": ["wordpress:x"]},
                {"url": "https://beritajatim.com/berita/olahraga", "queries": ["wordpress:x"]},
            ]
            with patch.object(topic_backfill, "discover_for_spec", return_value=items), patch.object(
                topic_backfill, "extract_candidate", side_effect=lambda item, *a, **k: ("accepted", {
                    "url": item[0], "topic": "example", "publish_date": "2024-10-20T01:00:00+07:00",
                    "content": f"content {item[0]}", "discovery_queries": ["wordpress:x"],
                })
            ):
                first = topic_backfill.run_backfill(first_args)
            self.assertEqual(first["candidates"], 2)
            second_args = self._args(
                root, portal=["beritajatim.com"], resume=True, prefilter_candidates=True,
            )
            with patch.object(
                topic_backfill, "discover_for_spec", side_effect=AssertionError("rediscovered")
            ), patch.object(
                topic_backfill, "extract_candidate", side_effect=AssertionError("refetched")
            ):
                second = topic_backfill.run_backfill(second_args)
            self.assertEqual(second["candidates"], 1)
            self.assertEqual(second["candidates_filtered"], 1)

    def test_empty_configured_wordpress_source_is_valid(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["beritajatim.com"])
            with patch.object(topic_backfill, "discover_for_spec", return_value=[]) as discover:
                report = topic_backfill.run_backfill(args)
            discover.assert_called_once()
            self.assertEqual(report["articles"], 0)

    def test_explicit_rss_query_does_not_send_disabled_domains(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["detik.com", "tempo.co"], no_archive=True, query=["demo"])
            with patch.object(topic_backfill, "search_google_news", return_value=[]) as search:
                topic_backfill.run_backfill(args)
            self.assertEqual(search.call_args.args[0], ("detik.com",))

    def _topic(self, root):
        topic = root / "example.yaml"
        topic.write_text("topic:\n  id: example\n  name: Example\nkeywords: [prabowo]\n", encoding="utf-8")
        return topic

    def _args(self, root, **overrides):
        base = dict(
            topic=self._topic(root), start_date=date(2024, 10, 20), end_date=date(2024, 10, 20),
            portal=["detik.com"], archive_pages=None, archive_query=["demo"],
            no_archive=False, query=[], workers=1, search_results=None, output=root / "out.jsonl",
        )
        base.update(overrides)
        return SimpleNamespace(**base)

    def test_archive_and_search_merge_with_verified_dates(self):
        archive_url = "https://news.detik.com/indeks?date=10/20/2024&page=1"
        article_url = "https://news.detik.com/berita/d-123/demo-kabinet"
        old_url = "https://news.detik.com/berita/d-456/prabowo"
        header = '<meta property="article:published_time" content="{}">'
        content = "Prabowo membahas kebijakan kabinet dalam rapat bersama sejumlah menteri. " * 4
        with TemporaryDirectory() as directory:
            root = Path(directory)
            imported = root / "hits.jsonl"
            imported.write_text(
                json.dumps({"url": article_url + "?utm_source=search", "queries": ["demo Prabowo"]}) + "\n",
                encoding="utf-8",
            )
            args = self._args(root, search_results=imported)
            pages = {
                archive_url: f'<h2><a href="{article_url}">Demo di Jakarta</a></h2>'
                f'<h2><a href="{old_url}">Prabowo di Jakarta</a></h2>',
                article_url + "?utm_source=search": header.format("2024-10-19T18:00:00Z")
                + f'<link rel="canonical" href="{article_url}"><title>Demo di Jakarta</title>',
                old_url: header.format("2024-10-19T10:00:00+07:00") + "<title>Prabowo di Jakarta</title>",
            }

            def fetch(url, domains, data=None, ignore_robots=False, ladder=False):
                self.assertEqual(domains, ("detik.com",))
                if url not in pages:
                    raise requests.HTTPError("404")
                return SimpleNamespace(content=pages[url].encode(), text=pages[url], url=url)

            with patch.object(topic_backfill, "fetch_page", side_effect=fetch), patch.object(
                topic_backfill, "extract_clean_article_text", return_value=content
            ):
                report = topic_backfill.run_backfill(args)
                topic_backfill.run_backfill(args)
            self.assertEqual(report["archive_jobs"], 1)
            self.assertEqual(report["archive_pages"], 1)
            self.assertEqual(report["article_status"], {"accepted": 1, "date_missing_or_outside_range": 1})
            row = json.loads(args.output.read_text(encoding="utf-8"))
            self.assertEqual(row["url"], article_url)
            self.assertEqual(row["publish_date"], "2024-10-20T01:00:00+07:00")
            self.assertEqual(set(row["discovery_queries"]), {"demo Prabowo", archive_url})
            payload = json.loads(args.output.with_suffix(".report.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["archive_coverage"], {"detik.com": 2004})
            self.assertEqual(payload["fetch_success_rate"], {"attempted": 2, "fetch_failed": 0, "rate": 1.0})

    def test_pagination_passes_nonmatching_page_and_stops_on_repeated_links(self):
        spec = topic_backfill.load_archive_registry()["detik.com"]
        day = date(2019, 4, 17)
        bodies = [
            '<h2><a href="/berita/d-1/kabinet">Agenda kabinet</a></h2>',
            '<h2><a href="/berita/d-2/demo">Demo mahasiswa</a></h2>',
            '<h2><a href="/berita/d-2/demo?utm_source=index">Demo mahasiswa</a></h2>',
        ]
        urls = [spec.page_url(day, n) for n in range(1, 4)]
        responses = [SimpleNamespace(url=url, content=html.encode()) for url, html in zip(urls, bodies)]
        with patch.object(topic_backfill, "fetch_page", side_effect=responses) as get:
            links, fetched = topic_backfill.archive_links(
                ("detik.com", day, spec, 5), topic_backfill.re.compile("demo", topic_backfill.re.I),
            )
        self.assertEqual(get.call_count, 3)
        self.assertEqual(fetched, 3)
        self.assertEqual(links, {"https://news.detik.com/berita/d-2/demo": urls[1]})

    def test_query_uses_google_news_and_keeps_only_selected_portals(self):
        article_url = "https://news.detik.com/berita/d-123/prabowo-pidato"
        foreign_url = "https://other.example.org/2024/10/20/prabowo"
        provenance = "site:detik.com Prabowo after:2024-10-20 before:2024-10-21"
        content = "Prabowo membahas kebijakan kabinet dalam rapat bersama sejumlah menteri. " * 4
        page = (
            '<meta property="article:published_time" content="2024-10-20T08:00:00+07:00">'
            "<title>Prabowo pidato</title>"
        )
        with TemporaryDirectory() as directory:
            root = Path(directory)
            args = self._args(root, no_archive=True, archive_query=[], query=["Prabowo"])
            with patch.object(topic_backfill, "search_google_news", return_value=[
                {"url": article_url, "title": "Prabowo pidato", "published_date": "2024-10-20T01:00:00Z",
                 "provenance": provenance},
                {"url": foreign_url, "title": "Prabowo", "published_date": "2024-10-20T01:00:00Z",
                 "provenance": provenance},
            ]) as search, patch.object(
                topic_backfill, "fetch_page",
                return_value=SimpleNamespace(content=page.encode(), text=page, url=article_url),
            ), patch.object(topic_backfill, "extract_clean_article_text", return_value=content):
                report = topic_backfill.run_backfill(args)
            self.assertEqual(search.call_args.args[0], ("detik.com",))
            self.assertEqual(report["candidates"], 1)
            self.assertEqual(report["article_status"], {"accepted": 1})
            row = json.loads(args.output.read_text(encoding="utf-8"))
            self.assertEqual(row["url"], article_url)
            self.assertEqual(row["discovery_queries"], [provenance])

    def test_archive_days_before_earliest_year_are_skipped_and_reported(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            empty = root / "hits.jsonl"
            empty.write_text("", encoding="utf-8")
            args = self._args(
                root, start_date=date(2000, 1, 1), end_date=date(2000, 1, 2),
                search_results=empty, output=root / "out.jsonl",
            )
            report = topic_backfill.run_backfill(args)
            self.assertEqual(report["archive_jobs"], 0)
            self.assertEqual(report["archive_pages"], 0)
            self.assertEqual(report["archive_days_skipped"], 2)
            self.assertEqual(report["archive_coverage"], {"detik.com": 2004})

    def test_replays_a_later_capture_of_a_pre_2000_article(self):
        article = "http://www.kompas.com/arsip/news.asp?id=123"
        requested = f"https://web.archive.org/web/20010204090000id_/{article}"
        actual = f"https://web.archive.org/web/20010205120000id_/{article}"
        body = "Prabowo disebut dalam laporan tentang perkembangan politik di Jakarta. " * 5
        page = f'<meta name="DC.date.issued" content="1998-05-23"><title>Kabar Jakarta</title><article><p>{body}</p></article>'
        with TemporaryDirectory() as directory:
            root = Path(directory)
            hits = root / "hits.jsonl"
            hits.write_text(json.dumps({
                "url": article, "queries": ["wayback:20010204"], "wayback_timestamp": "20010204090000",
            }), encoding="utf-8")
            args = self._args(
                root, portal=["kompas.com"], no_archive=True, search_results=hits,
                start_date=date(1998, 5, 1), end_date=date(1998, 5, 31),
            )
            robots = requests.Response()
            robots.status_code = 404
            robots.url = "http://www.kompas.com/robots.txt"
            robots._content = b""
            redirect = requests.Response()
            redirect.status_code = 302
            redirect.headers["Location"] = actual
            snapshot = requests.Response()
            snapshot.status_code = 200
            snapshot.url = actual
            snapshot._content = page.encode()
            topic_backfill.ROBOTS._rules.clear()
            topic_backfill.ROBOTS._last.clear()
            with patch.object(topic_backfill, "fetch_article_response",
                              side_effect=requests.HTTPError("HTTP 404 Not Found")), patch.object(
                topic_backfill.requests, "get", side_effect=[robots, redirect, snapshot],
            ) as get:
                self.assertEqual(topic_backfill.run_backfill(args)["articles"], 1)
            self.assertEqual(
                [call.args[0] for call in get.call_args_list],
                ["http://www.kompas.com/robots.txt", requested, actual],
            )
            topic_backfill.ROBOTS._rules.clear()
            topic_backfill.ROBOTS._last.clear()
            row = json.loads(args.output.read_text(encoding="utf-8"))
            self.assertEqual(row["url"], article)
            self.assertEqual(row["publish_date"], "1998-05-23T00:00:00+07:00")
            self.assertEqual(row["archive_snapshot_url"], actual)
            self.assertEqual(row["archive_captured_at"], "2001-02-05T12:00:00+00:00")

    def test_archive_only_rejects_capture_without_publication_date(self):
        article = "http://www.kompas.com/artikel.html"
        timestamp = "19991216090000"
        url = f"https://web.archive.org/web/{timestamp}id_/{article}"
        response = SimpleNamespace(content=b"<title>Prabowo</title>", url=url)
        with patch.object(topic_backfill, "fetch_page", return_value=response) as fetch:
            result = topic_backfill.extract_candidate(
                (article, {"wayback:19991216"}, {(timestamp, article)}),
                ("kompas.com",), None, date(1999, 1, 1), date(1999, 12, 31), "prabowo", True,
            )
        fetch.assert_called_once_with(url, ("kompas.com",), replay=True)
        self.assertEqual(result, ("date_missing_or_outside_range", None))

    def test_legacy_kompas_dateline_must_agree_with_edition_url(self):
        article = "http://www.kompas.com/kompas-cetak/9905/03/UTAMA/berita.htm"
        timestamp = "20000708182231"
        url = f"https://web.archive.org/web/{timestamp}id_/{article}"
        body = "Prabowo disebut dalam laporan tentang perkembangan politik di Jakarta. " * 5
        html = f"<title>Kabar Jakarta</title><font>Senin,  3   Mei  1999</font><p>{body}</p>"
        response = SimpleNamespace(text=html, content=html.encode(), url=url)
        item = article, {"wayback:20000708"}, {(timestamp, article)}
        start, end = date(1999, 5, 1), date(1999, 5, 31)
        with patch.object(topic_backfill, "fetch_page", return_value=response):
            status, row = topic_backfill.extract_candidate(
                item, ("kompas.com",), topic_backfill.re.compile("Prabowo"), start, end, "prabowo", True,
            )
            self.assertEqual(status, "accepted")
            self.assertEqual(row["publish_date"], "1999-05-03T00:00:00+07:00")
            self.assertEqual(row["publication_date_source"], "kompas_edition_dateline")
            response.content = html.replace("  3   Mei", "  4   Mei").encode()
            status, _ = topic_backfill.extract_candidate(
                item, ("kompas.com",), None, start, end, "prabowo", True,
            )
        self.assertEqual(status, "date_missing_or_outside_range")

    def test_run_backfill_writes_heartbeat_with_final_counters(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["beritajatim.com"])
            with patch.object(topic_backfill, "discover_for_spec", return_value=[]):
                with self.assertLogs("topic_backfill", level="INFO") as logs:
                    topic_backfill.run_backfill(args)
            heartbeat = json.loads((root / "out.heartbeat.json").read_text(encoding="utf-8"))
            self.assertEqual(heartbeat["stage"], "done")
            self.assertEqual(heartbeat["counters"]["source_specs"], 1)
            self.assertEqual(heartbeat["counters"]["articles"], 0)
            self.assertIn("pid", heartbeat)
            self.assertGreaterEqual(heartbeat["elapsed_seconds"], 0)
            self.assertTrue(any("backfill stage=done" in line for line in logs.output))

    def test_wayback_mode_portal_is_routed_to_cdx_discovery(self):
        from collections import Counter
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["tvonenews.com"])
            hit = {
                "url": "https://www.tvonenews.com/berita/486274-demo-prabowo",
                "queries": ["wayback:20241020"], "wayback_timestamp": "20241020090000",
            }
            with patch.object(
                topic_backfill, "discover_wayback", return_value=([hit], Counter({"tvonenews.com": 1}))
            ) as cdx, patch.object(topic_backfill, "extract_candidate", return_value=(
                "accepted", {"url": hit["url"], "publish_date": "2024-10-20T09:00:00+07:00",
                             "content": "prabowo article", "discovery_queries": ["wayback:20241020"]},
            )):
                report = topic_backfill.run_backfill(args)
            cdx.assert_called_once()
            self.assertEqual(cdx.call_args.args[0], ("tvonenews.com",))
            self.assertEqual(report["discovery_sources"]["wayback"]["by_portal"]["tvonenews.com"], {
                "status": "complete", "candidates": 1,
            })
            self.assertEqual(report["discovery_sources"]["wayback"]["unique_candidates"], 1)
            self.assertEqual(report["articles"], 1)

    def test_fetch_page_honors_robots_disallow_before_requesting(self):
        from processors import discovery_sources
        robots = requests.Response()
        robots.status_code = 200
        robots._content = b"User-agent: *\nDisallow: /indeks\n"
        page = requests.Response()
        page.status_code = 200
        page._content = b"<html></html>"
        topic_backfill.ROBOTS._rules.clear()
        topic_backfill.ROBOTS._last.clear()
        with patch.object(topic_backfill.requests, "get", side_effect=[robots, page]) as get, patch.object(
            discovery_sources, "sleep"
        ) as pause:
            with self.assertRaisesRegex(ValueError, "robots"):
                topic_backfill.fetch_page("https://example.com/indeks?page=1", ("example.com",))
        self.assertEqual(get.call_count, 1)
        pause.assert_not_called()
        topic_backfill.ROBOTS._rules.clear()

    def test_fetch_page_ignore_robots_skips_robots_check_but_keeps_pacing(self):
        from processors import discovery_sources
        page = requests.Response()
        page.status_code = 200
        page._content = b"<html></html>"
        page.url = "https://example.com/a"
        topic_backfill.ROBOTS._rules.clear()
        topic_backfill.ROBOTS._last.clear()
        with patch.object(topic_backfill.requests, "get", side_effect=[page, page]) as get, patch.object(
            discovery_sources, "sleep"
        ) as pause:
            topic_backfill.fetch_page("https://example.com/a", ("example.com",), ignore_robots=True)
            topic_backfill.fetch_page("https://example.com/b", ("example.com",), ignore_robots=True)
        self.assertEqual(get.call_count, 2)
        self.assertGreaterEqual(pause.call_count, 1)
        topic_backfill.ROBOTS._rules.clear()
        topic_backfill.ROBOTS._last.clear()

    def test_fetch_page_ladder_uses_article_ladder_and_skips_robots_when_ignored(self):
        response = SimpleNamespace(url="https://example.com/berita/1", status_code=200)
        with patch.object(topic_backfill, "fetch_article_response", return_value=response) as ladder, patch.object(
            topic_backfill, "ROBOTS"
        ) as robots:
            robots.wait.return_value = True
            result = topic_backfill.fetch_page(
                "https://example.com/berita/1", ("example.com",), ignore_robots=True, ladder=True,
            )
        self.assertIs(result, response)
        ladder.assert_called_once_with("https://example.com/berita/1", "example.com")
        self.assertFalse(robots.wait.call_args.kwargs["check_robots"])

    def test_extract_candidate_uses_ladder_for_live_fetch(self):
        body = "Prabowo membahas kebijakan pangan dalam rapat kabinet di Jakarta. " * 10
        html = '<meta property="article:published_time" content="2024-10-20T08:00:00+07:00"><title>Prabowo</title>'
        response = SimpleNamespace(
            url="https://detik.com/berita/1", content=html.encode(), text=html,
            backend="curl_impersonate", precleaned_content=body,
        )
        with patch.object(topic_backfill, "fetch_page", return_value=response) as fetch:
            status, row = topic_backfill.extract_candidate(
                ("https://detik.com/berita/1", {"index"}, set()),
                ("detik.com",), topic_backfill.re.compile("Prabowo"), date(2024, 10, 20), date(2024, 10, 20),
                "prabowo", ignore_robots=True,
            )
        fetch.assert_called_once_with(
            "https://detik.com/berita/1", ("detik.com",), ignore_robots=True, ladder=True,
        )
        self.assertEqual(status, "accepted")
        self.assertEqual(row["backend"], "curl_impersonate")
        self.assertEqual(row["quality"], "ok")

    def test_extract_article_rejects_reader_envelope(self):
        body = "URL Source: https://detik.com/berita/1\nMarkdown Content:\n" + "Prabowo membahas kebijakan pangan. " * 10
        html = '<meta property="article:published_time" content="2024-10-20T08:00:00+07:00"><title>Prabowo</title>'
        response = SimpleNamespace(
            url="https://detik.com/berita/1", content=html.encode(), text=html,
            backend="jina_reader", precleaned_content=body,
        )
        evidence = {"fetched": False, "extracted": False}
        with patch.object(topic_backfill, "fetch_page", return_value=response):
            status, row = topic_backfill.extract_candidate(
                ("https://detik.com/berita/1", {"index"}, set()),
                ("detik.com",), None, date(2024, 10, 20), date(2024, 10, 20), "prabowo", evidence=evidence,
            )
        self.assertEqual(status, "no_body")
        self.assertIsNone(row)

    def test_archive_links_forwards_ignore_robots_to_fetch_page(self):
        spec = topic_backfill.load_archive_registry()["detik.com"]
        day = date(2019, 4, 17)
        url = spec.page_url(day, 1)
        body = '<h2><a href="/berita/d-2/demo">Demo mahasiswa</a></h2>'
        with patch.object(
            topic_backfill, "fetch_page", return_value=SimpleNamespace(url=url, content=body.encode()),
        ) as get:
            topic_backfill.archive_links(
                ("detik.com", day, spec, 1), topic_backfill.re.compile("demo", topic_backfill.re.I),
                ignore_robots=True,
            )
        self.assertTrue(get.call_args.kwargs.get("ignore_robots"))

    def test_run_backfill_forwards_ignore_robots_to_discovery(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["beritajatim.com"], ignore_robots=True)
            with patch.object(topic_backfill, "discover_for_spec", return_value=[]) as discover:
                topic_backfill.run_backfill(args)
            self.assertIs(discover.call_args.kwargs.get("respect_robots"), False)

    def test_resume_retries_rss_discovery_after_rate_limit(self):
        with TemporaryDirectory() as folder:
            args = self._args(Path(folder), portal=["antaranews.com"], no_archive=True,
                              query=["Prabowo"], resume=True)

            def limited(domains, queries, start, end, *, state):
                state.count(domains[0], "resolve_rate_limited")
                state.defer({"Retry-After": "120"})
                return []

            with patch.object(topic_backfill, "search_google_news", side_effect=limited) as search:
                first = topic_backfill.run_backfill(args)
                second = topic_backfill.run_backfill(args)
            self.assertEqual(search.call_count, 2)
            for report in (first, second):
                self.assertEqual(
                    report["discovery_sources"]["google_news"]["by_portal"]["antaranews.com"]["status"],
                    "rate_limited",
                )

    def test_fetch_page_paces_requests_with_registry_rate_limit(self):
        from processors import discovery_sources
        robots = requests.Response()
        robots.status_code = 404
        robots._content = b""
        page = requests.Response()
        page.status_code = 200
        page._content = b"<html></html>"
        page.url = "https://tvonenews.com/a"
        topic_backfill.ROBOTS._rules.clear()
        topic_backfill.ROBOTS._last.clear()
        with patch.object(topic_backfill.requests, "get", side_effect=[robots, page, page]) as get, patch.object(
            discovery_sources, "sleep"
        ) as pause:
            topic_backfill.fetch_page("https://tvonenews.com/a", ("tvonenews.com",))
            topic_backfill.fetch_page("https://tvonenews.com/b", ("tvonenews.com",))
        self.assertEqual(get.call_count, 3)
        self.assertGreaterEqual(pause.call_count, 1)
        topic_backfill.ROBOTS._rules.clear()
        topic_backfill.ROBOTS._last.clear()

    def test_resume_skips_completed_portal_discovery_and_reuses_candidates(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["beritajatim.com"], resume=True)
            items = [{"url": "https://beritajatim.com/berita/demo", "queries": ["demo"]}]
            accepted = ("accepted", {
                "url": "https://beritajatim.com/berita/demo", "topic": "example",
                "publish_date": "2024-10-20T01:00:00+07:00",
                "content": "article", "discovery_queries": ["demo"],
            })
            with patch.object(topic_backfill, "discover_for_spec", return_value=items), patch.object(
                topic_backfill, "extract_candidate", return_value=accepted
            ):
                first = topic_backfill.run_backfill(args)
            self.assertEqual(first["candidates"], 1)
            with patch.object(
                topic_backfill, "discover_for_spec", side_effect=AssertionError("rediscovered")
            ) as discover, patch.object(
                topic_backfill, "extract_candidate", side_effect=AssertionError("refetched")
            ):
                second = topic_backfill.run_backfill(args)
            discover.assert_not_called()
            self.assertEqual(second["candidates"], 1)
            self.assertEqual(second["articles"], 1)
            self.assertEqual(second["discovery_sources"], first["discovery_sources"])

    def test_crash_during_discovery_persists_completed_portal_candidates(self):
        import sqlite3
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["beritajatim.com", "balipost.com"], resume=True)
            first_items = [{"url": "https://balipost.com/news/demo", "queries": ["demo"]}]
            second_items = [{"url": "https://beritajatim.com/berita/demo", "queries": ["demo"]}]

            def discover(spec, start, end, **kwargs):
                if spec.domain == "balipost.com":
                    return first_items
                raise RuntimeError("crash during second portal")

            with patch.object(topic_backfill, "discover_for_spec", side_effect=discover):
                with self.assertRaises(RuntimeError):
                    topic_backfill.run_backfill(args)
            db = sqlite3.connect(root / "out.state" / "backfill.sqlite3")
            keys = [row[0] for row in db.execute("SELECT key FROM discovered")]
            db.close()
            self.assertEqual(keys, ['["balipost.com", "/news/demo", ""]'])

            def accept(item, *args, **kwargs):
                url = item[0]
                return "accepted", {
                    "url": url, "topic": "example", "publish_date": "2024-10-20T01:00:00+07:00",
                    "content": f"content {url}", "discovery_queries": ["demo"],
                }

            def discover_resume(spec, start, end, **kwargs):
                if spec.domain == "balipost.com":
                    raise AssertionError("rediscovered completed portal")
                return second_items

            with patch.object(topic_backfill, "discover_for_spec", side_effect=discover_resume) as discover, patch.object(
                topic_backfill, "extract_candidate", side_effect=accept
            ):
                report = topic_backfill.run_backfill(args)
            self.assertEqual(report["candidates"], 2)
            self.assertEqual(report["articles"], 2)
            self.assertEqual(discover.call_count, 1)

    def test_resume_skips_completed_archive_index_jobs(self):
        archive_url = "https://news.detik.com/indeks?date=10/20/2024&page=1"
        article_url = "https://news.detik.com/berita/d-123/demo"
        with TemporaryDirectory() as directory:
            root = Path(directory)
            args = self._args(root, resume=True)
            index_page = f'<h2><a href="{article_url}">Demo di Jakarta</a></h2>'

            def fetch(url, domains, data=None, ignore_robots=False, ladder=False):
                if url != archive_url:
                    raise requests.HTTPError("404")
                return SimpleNamespace(url=url, content=index_page.encode(), text=index_page)

            accepted = ("accepted", {
                "url": article_url, "topic": "example", "publish_date": "2024-10-20T01:00:00+07:00",
                "content": "article", "discovery_queries": [archive_url],
            })
            with patch.object(topic_backfill, "fetch_page", side_effect=fetch), patch.object(
                topic_backfill, "extract_candidate", return_value=accepted
            ):
                first = topic_backfill.run_backfill(args)
            self.assertEqual(first["archive_pages"], 1)
            with patch.object(
                topic_backfill, "fetch_page", side_effect=AssertionError("refetched index")
            ) as get, patch.object(
                topic_backfill, "extract_candidate", side_effect=AssertionError("refetched article")
            ):
                second = topic_backfill.run_backfill(args)
            get.assert_not_called()
            self.assertEqual(second["archive_jobs"], 1)
            self.assertEqual(second["archive_pages"], 1)
            self.assertEqual(second["articles"], 1)
            self.assertEqual(second["discovery_sources"]["index"]["by_portal"]["detik.com"]["pages_fetched"], 1)

    def test_replay_cannot_redirect_outside_selected_portal(self):
        redirect = requests.Response()
        redirect.status_code = 302
        redirect.headers["Location"] = "https://web.archive.org/web/20010101000000id_/https://other.example/news"
        url = "https://web.archive.org/web/20010101000000id_/https://kompas.com/artikel.html"
        with patch.object(topic_backfill.requests, "get", return_value=redirect) as get:
            with self.assertRaises(ValueError):
                topic_backfill.fetch_page(url, ("kompas.com",), replay=True)
        self.assertEqual(get.call_count, 1)


class CandidateInterleavingTests(TestCase):
    def _topic(self, root):
        topic = root / "example.yaml"
        topic.write_text("topic:\n  id: example\n  name: Example\nkeywords: [prabowo]\n", encoding="utf-8")
        return topic

    def _args(self, root, **overrides):
        base = dict(
            topic=self._topic(root), start_date=date(2024, 10, 20), end_date=date(2024, 10, 20),
            portal=["detik.com"], archive_pages=None, archive_query=["demo"],
            no_archive=False, query=[], workers=1, search_results=None, output=root / "out.jsonl",
        )
        base.update(overrides)
        return SimpleNamespace(**base)

    def test_orders_candidates_round_robin_across_hosts(self):
        candidates = {
            "a1": ("https://a.example/1", set(), set()),
            "a2": ("https://a.example/2", set(), set()),
            "a3": ("https://a.example/3", set(), set()),
            "b1": ("https://b.example/1", set(), set()),
            "b2": ("https://b.example/2", set(), set()),
            "c1": ("https://c.example/1", set(), set()),
        }
        order = topic_backfill.interleave_candidates_by_host(candidates)
        self.assertEqual(order[:3], ["a1", "b1", "c1"])
        self.assertEqual([key for key in order if key.startswith("a")], ["a1", "a2", "a3"])
        self.assertEqual([key for key in order if key.startswith("b")], ["b1", "b2"])
        self.assertEqual(sorted(order), sorted(candidates))

    def test_extract_runs_interleaved_across_portals(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            args = self._args(root, portal=["beritajatim.com", "fajar.co.id"], query=["demo"], workers=1)
            items = {
                "beritajatim.com": [
                    {"url": f"https://beritajatim.com/a{i}", "queries": ["wordpress:x"]} for i in range(3)
                ],
                "fajar.co.id": [
                    {"url": f"https://fajar.co.id/b{i}", "queries": ["wordpress:x"]} for i in range(2)
                ],
            }
            seen = []

            def accept(item, *args, **kwargs):
                seen.append(item[0])
                return ("accepted", None)

            with patch.object(
                topic_backfill, "discover_for_spec", side_effect=lambda spec, *a, **k: items[spec.domain]
            ), patch.object(topic_backfill, "search_google_news", return_value=[]), patch.object(
                topic_backfill, "extract_candidate", side_effect=accept
            ):
                topic_backfill.run_backfill(args)
            self.assertEqual(seen[:4], [
                "https://beritajatim.com/a0",
                "https://fajar.co.id/b0",
                "https://beritajatim.com/a1",
                "https://fajar.co.id/b1",
            ])


class ProgressHeartbeatTests(TestCase):
    def test_progress_writes_heartbeat_immediately_on_enter(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "run.heartbeat.json"
            with topic_backfill.Progress(path, interval=60.0):
                self.assertTrue(path.exists())
                data = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(data["stage"], "starting")

    def test_import_configures_info_logging_for_run_logs(self):
        import subprocess
        import sys
        root = Path(__file__).resolve().parents[1]
        code = (
            "import logging, scripts.topic_backfill; "
            "root = logging.getLogger(); "
            "print(root.level <= logging.INFO and bool(root.handlers))"
        )
        result = subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "True")

    def test_heartbeat_thread_writes_snapshot_before_exit(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "run.heartbeat.json"
            with topic_backfill.Progress(path, interval=0.05) as progress:
                with self.assertLogs("topic_backfill", level="INFO"):
                    progress.set_stage("extract")
                progress.add("extract_done", 2)
                progress.set("articles", 1)
                for _ in range(20):
                    if path.exists():
                        break
                    time.sleep(0.02)
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(data["stage"], "extract")
            self.assertEqual(data["counters"], {"extract_done": 2, "articles": 1})
            self.assertIn("pid", data)
            self.assertGreaterEqual(data["elapsed_seconds"], 0)

    def test_failure_marks_stage_and_stops_heartbeat(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "run.heartbeat.json"
            with self.assertRaises(RuntimeError):
                with topic_backfill.Progress(path, interval=0.05):
                    raise RuntimeError("boom")
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(data["stage"], "failed:RuntimeError")
