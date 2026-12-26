from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from scripts import topic_backfill


class TopicBackfillTests(TestCase):
    def test_archive_and_search_merge_with_verified_dates(self):
        archive_url = "https://news.detik.com/indeks?date=10/20/2024&page=1"
        article_url = "https://news.detik.com/berita/d-123/demo-kabinet"
        old_url = "https://news.detik.com/berita/d-456/prabowo"
        header = '<meta property="article:published_time" content="{}">'
        content = "Prabowo membahas kebijakan kabinet dalam rapat bersama sejumlah menteri. " * 4
        with TemporaryDirectory() as directory:
            root = Path(directory)
            topic = root / "example.yaml"
            topic.write_text("topic:\n  id: example\n  name: Example\nkeywords: [prabowo]\n", encoding="utf-8")
            imported = root / "hits.jsonl"
            imported.write_text(
                json.dumps({"url": article_url + "?utm_source=search", "queries": ["demo Prabowo"]}) + "\n",
                encoding="utf-8",
            )
            args = SimpleNamespace(
                topic=topic, start_date=date(2024, 10, 20), end_date=date(2024, 10, 20),
                portal=["detik.com"], archive_pages=1, archive_query=["demo"],
                no_archive=False, query=[], search_pages=1, workers=1,
                search_results=imported, output=root / "out.jsonl",
            )
            pages = {
                archive_url: f'<h2><a href="{article_url}">Demo di Jakarta</a></h2>'
                f'<h2><a href="{old_url}">Prabowo di Jakarta</a></h2>',
                article_url + "?utm_source=search": header.format("2024-10-19T18:00:00Z")
                + f'<link rel="canonical" href="{article_url}"><title>Demo di Jakarta</title>',
                old_url: header.format("2024-10-19T10:00:00+07:00") + "<title>Prabowo di Jakarta</title>",
            }

            def fetch(url, domains):
                self.assertEqual(domains, ("detik.com",))
                return SimpleNamespace(content=pages[url].encode(), text=pages[url], url=url)

            with patch.object(topic_backfill, "fetch_page", side_effect=fetch), patch.object(
                topic_backfill, "extract_clean_article_text", return_value=content
            ):
                report = topic_backfill.run_backfill(args)
                topic_backfill.run_backfill(args)
            self.assertEqual(report["archive_pages"], 1)
            self.assertEqual(report["article_status"], {"accepted": 1, "date_missing_or_outside_range": 1})
            row = json.loads(args.output.read_text(encoding="utf-8"))
            self.assertEqual(row["url"], article_url)
            self.assertEqual(row["publish_date"], "2024-10-20T01:00:00+07:00")
            self.assertEqual(set(row["discovery_queries"]), {"demo Prabowo", archive_url})

    def test_brave_partitions_dates_and_enforces_portal(self):
        response = SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"web": {"results": [
                {"url": "https://news.detik.com/berita/d-123/prabowo"},
                {"url": "https://detik.com.example.org/prabowo"},
            ]}},
        )
        with patch.object(topic_backfill.requests, "get", return_value=response) as get:
            rows = list(topic_backfill.search_links(
                ("detik.com",), ["Prabowo"], date(2024, 10, 20), date(2024, 11, 1), 2, "test"
            ))
        self.assertEqual(len(rows), 2)
        self.assertIn("2024-10-20 to 2024-10-31", rows[0][1])
        self.assertEqual(get.call_args_list[1].kwargs["params"]["freshness"], "2024-11-01to2024-11-01")
