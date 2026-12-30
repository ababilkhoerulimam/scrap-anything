from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import requests

from scripts import topic_backfill


class TopicBackfillTests(TestCase):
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

            def fetch(url, domains, data=None):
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
