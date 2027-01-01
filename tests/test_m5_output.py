"""Topic export through processors.exporter, fetch-time dates, and automatic reports."""

import asyncio
from datetime import date
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from processors.date_meta import published_date_from_html
from processors.exporter import TOPIC_ARTICLE_COLUMNS, export_topic_dataset
from processors.fetch_pipeline import FetchResult, fetch_article
from processors.report import report_path_for, write_report

RECORDS = [
    {
        "schema_version": 2, "url": "https://a.com/1", "title": "Satu",
        "content": "Isi pertama yang cukup panjang untuk dihitung.", "topic": "demo",
        "portal": "a.com", "publish_date": "2026-01-15T08:00:00+07:00", "archive_date": "",
        "backend": "curl_impersonate", "quality": "ok", "content_chars": 47,
        "harvested_at": "2026-01-16T00:00:00Z", "discovery_source": "tag", "date_status": "ok",
    },
    {
        "schema_version": 2, "url": "https://b.com/2", "title": "Dua",
        "content": "Isi kedua yang berbeda dari yang pertama.", "topic": "demo",
        "portal": "b.com", "publish_date": "2026-02-20T09:00:00+07:00", "archive_date": "",
        "backend": "curl_impersonate", "quality": "low", "content_chars": 41,
        "harvested_at": "2026-02-21T00:00:00Z", "discovery_source": "archive", "date_status": "outside_window",
    },
]


class TopicExportTests(unittest.TestCase):
    def _write_input(self, base):
        path = base / "demo.jsonl"
        path.write_text("\n".join(json.dumps(r) for r in RECORDS) + "\n", encoding="utf-8")
        return path

    def test_sqlite_duckdb_parquet_share_one_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            source = self._write_input(base)
            targets = {}
            for fmt in ("sqlite", "duckdb", "parquet"):
                target = base / f"out.{fmt}"
                res = export_topic_dataset(source, format_type=fmt, output_path=target, topic_id="demo")
                self.assertEqual(res["status"], "success", res)
                self.assertEqual(res["count"], 2)
                self.assertEqual(res["format"], fmt)
                targets[fmt] = target

            conn = sqlite3.connect(str(targets["sqlite"]))
            try:
                cols_sqlite = [row[1] for row in conn.execute("PRAGMA table_info(articles)").fetchall()]
                rows_sqlite = conn.execute(
                    "SELECT url, quality, publish_date FROM articles ORDER BY url"
                ).fetchall()
            finally:
                conn.close()
            self.assertEqual(tuple(cols_sqlite), TOPIC_ARTICLE_COLUMNS)
            self.assertEqual(rows_sqlite[0][0], "https://a.com/1")

            import duckdb

            dconn = duckdb.connect(str(targets["duckdb"]))
            try:
                cols_duck = [row[0] for row in dconn.execute("DESCRIBE articles").fetchall()]
                count_duck = dconn.execute("SELECT COUNT(*) FROM articles").fetchone()[0]
            finally:
                dconn.close()
            self.assertEqual(tuple(cols_duck), TOPIC_ARTICLE_COLUMNS)
            self.assertEqual(count_duck, 2)

            import pandas as pd

            df = pd.read_parquet(targets["parquet"])
            self.assertEqual(tuple(df.columns), TOPIC_ARTICLE_COLUMNS)
            self.assertEqual(len(df), 2)

    def test_default_target_uses_topic_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            source = self._write_input(base)
            res = export_topic_dataset(
                source, format_type="sqlite", topic_id="demo", analytics_dir=str(base / "analytics")
            )
            self.assertEqual(res["status"], "success")
            self.assertTrue((base / "analytics" / "demo.db").exists())

    def test_duplicate_url_keeps_longer_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            source = base / "dup.jsonl"
            short = dict(RECORDS[0])
            long = dict(RECORDS[0], content="Isi yang jauh lebih panjang " * 5)
            source.write_text(json.dumps(short) + "\n" + json.dumps(long) + "\n", encoding="utf-8")
            target = base / "dup.db"
            res = export_topic_dataset(source, format_type="sqlite", output_path=target)
            self.assertEqual(res["count"], 1)
            conn = sqlite3.connect(str(target))
            try:
                content = conn.execute("SELECT content FROM articles").fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(content, long["content"])

    def test_empty_input_is_warn_and_unsupported_format_is_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "empty.jsonl"
            source.write_text("", encoding="utf-8")
            self.assertEqual(export_topic_dataset(source, format_type="sqlite")["status"], "warn")
            self.assertEqual(export_topic_dataset(source, format_type="xml")["status"], "error")

    def test_topic_harvester_delegates_to_exporter(self):
        from scripts import topic_harvester

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            source = self._write_input(base)
            cfg = SimpleNamespace(topic=SimpleNamespace(id="demo"), get_output_path=lambda: source)
            with patch.object(topic_harvester, "load_topic_config", return_value=cfg):
                res = topic_harvester.export_topic_dataset(
                    "demo", format_type="sqlite", out_path=str(base / "x.db")
                )
            self.assertEqual(res["status"], "success")
            self.assertTrue((base / "x.db").exists())


ARTICLE_HTML = (
    '<html><head><meta property="article:published_time" content="2026-12-01T08:00:00+07:00">'
    "<title>Judul Berita</title></head><body><article><p>"
    + ("Paragraf berita yang cukup panjang dan berisi informasi penting. " * 8)
    + "</p></article></body></html>"
)


class FetchDateTests(unittest.TestCase):
    def test_published_date_from_html_reads_meta_and_jsonld(self):
        self.assertEqual(
            published_date_from_html(
                '<meta property="article:published_time" content="2026-12-01T08:00:00+07:00">'
            ),
            "2026-12-01T01:00:00Z",
        )
        ld = '<script type="application/ld+json">{"datePublished": "2026-01-02T08:00:00Z"}</script>'
        self.assertEqual(published_date_from_html(ld), "2026-01-02T08:00:00Z")
        paywalled = (
            '<script type="application/ld+json">'
            '{"datePublished": "2026-01-02T08:00:00Z", "isAccessibleForFree": "false"}'
            "</script>"
        )
        self.assertEqual(published_date_from_html(paywalled), "")
        self.assertEqual(published_date_from_html(""), "")

    def test_fetch_article_fills_published_date_from_page_metadata(self):
        class FakeCurl:
            async def fetch_async(self, session, url, **kwargs):
                return 200, ARTICLE_HTML

        class FakeChannel:
            def extract(self, url, config=None):
                return {"status": "failed", "content": ""}

        res = asyncio.run(fetch_article(
            session=object(),
            curl_backend=FakeCurl(),
            channel=FakeChannel(),
            url="https://news.example.com/a",
            min_content_length=120,
        ))
        self.assertIsNone(res.reason)
        self.assertEqual(res.published_date, "2026-12-01T01:00:00Z")

    def test_harvest_worker_uses_fetched_date_and_classifies_window(self):
        from scripts import topic_harvester

        record = {}

        class FakeSink:
            async def emit(self, rec, **kwargs):
                record.update(rec)

            async def fail(self, url, reason):
                raise AssertionError(reason)

        async def fake_worker(**kwargs):
            await kwargs["process_item"](
                {"url": "https://news.example.com/a", "portal": "news.example.com"}, FakeSink()
            )
            return 1

        async def fake_fetch(*args, **kwargs):
            return FetchResult(
                "x" * 200, "curl_impersonate", None, "Judul",
                "2026-12-01T08:00:00+07:00", 200, "ok", "article",
            )

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "run_async_worker", fake_worker), \
                 patch.object(topic_harvester, "fetch_article", fake_fetch):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=str(Path(tmp) / "part0.jsonl"),
                    db_path=str(Path(tmp) / "frontier.db"),
                    concurrency=2,
                    limit_per_worker=5,
                    window_start="2025-12-26",
                    window_end="2026-12-26",
                ))
        self.assertEqual(record["publish_date"], "2026-12-01T08:00:00+07:00")
        self.assertEqual(record["date_status"], "ok")

    def test_discovery_date_wins_over_fetched_date(self):
        from scripts import topic_harvester

        record = {}

        class FakeSink:
            async def emit(self, rec, **kwargs):
                record.update(rec)

            async def fail(self, url, reason):
                raise AssertionError(reason)

        async def fake_worker(**kwargs):
            await kwargs["process_item"](
                {"url": "https://news.example.com/a", "portal": "news.example.com",
                 "published_date": "2026-05-05T00:00:00+07:00"},
                FakeSink(),
            )
            return 1

        async def fake_fetch(*args, **kwargs):
            return FetchResult(
                "x" * 200, "curl_impersonate", None, "Judul",
                "2026-12-01T08:00:00+07:00", 200, "ok", "article",
            )

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "run_async_worker", fake_worker), \
                 patch.object(topic_harvester, "fetch_article", fake_fetch):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=str(Path(tmp) / "part0.jsonl"),
                    db_path=str(Path(tmp) / "frontier.db"),
                    concurrency=2,
                    limit_per_worker=5,
                    window_start="2025-12-26",
                    window_end="2026-12-26",
                ))
        self.assertEqual(record["publish_date"], "2026-05-05T00:00:00+07:00")


class ReportTests(unittest.TestCase):
    def test_report_counts_and_dupes(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            dataset = base / "demo.jsonl"
            records = [
                {"url": "https://a.com/1", "content": "sama", "publish_date": "2026-01-15T08:00:00+07:00",
                 "portal": "a.com", "quality": "ok", "date_status": "ok"},
                {"url": "https://b.com/2", "content": "SAMA", "publish_date": "2026-02-20T09:00:00+07:00",
                 "portal": "b.com", "quality": "low", "date_status": "outside_window"},
                {"url": "https://c.com/3", "content": "", "publish_date": "",
                 "portal": "a.com", "quality": "ok", "date_status": "missing"},
            ]
            dataset.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
            report = write_report(dataset, "2025-12-26", "2026-12-26")
            self.assertTrue((base / "demo.report.json").exists())
            self.assertEqual(report["articles"], 3)
            self.assertEqual(report["window_wib"], ["2025-12-26", "2026-12-26"])
            self.assertEqual(report["by_month"], {"": 1, "2026-01": 1, "2026-02": 1})
            self.assertEqual(report["by_domain"], {"a.com": 2, "b.com": 1})
            self.assertEqual(report["quality"], {"ok": 2, "low": 1})
            self.assertEqual(report["date_status"], {"ok": 1, "outside_window": 1, "missing": 1})
            self.assertEqual(report["date_accuracy"], {
                "ok": 1, "missing": 1, "outside_window": 1, "total": 3, "rate": 0.3333,
            })
            self.assertEqual(report["content_dupes"], 1)
            self.assertEqual(
                report["date_range"],
                ["2026-01-15T08:00:00+07:00", "2026-02-20T09:00:00+07:00"],
            )
            self.assertEqual(report["content_chars"], {"min": 0, "median": 4, "max": 4, "total": 8})
            self.assertEqual(report_path_for(dataset).name, "demo.report.json")
            saved = json.loads((base / "demo.report.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["articles"], 3)

    def test_report_extra_adds_fetch_rate_and_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            dataset = base / "demo.jsonl"
            dataset.write_text(json.dumps({
                "url": "https://a.com/1", "content": "x", "publish_date": "2007-01-15T08:00:00+07:00",
                "portal": "a.com", "quality": "ok", "date_status": "ok",
            }) + "\n", encoding="utf-8")
            report = write_report(dataset, "2007-01-01", "2007-12-31", extra={
                "article_status": {"accepted": 3, "fetch_failed": 1},
                "archive_coverage": {"detik.com": 2004},
                "archive_days_skipped": 0,
            })
            self.assertEqual(report["fetch_success_rate"], {"attempted": 4, "fetch_failed": 1, "rate": 0.75})
            self.assertEqual(report["archive_coverage"], {"detik.com": 2004})
            self.assertEqual(report["date_accuracy"]["rate"], 1.0)

    def test_topic_backfill_writes_report(self):
        from scripts import topic_backfill

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            topic = root / "example.yaml"
            topic.write_text("topic:\n  id: example\n  name: Example\nkeywords: [prabowo]\n", encoding="utf-8")
            article_url = "https://news.detik.com/berita/d-123/prabowo"
            page = (
                '<meta property="article:published_time" content="2024-10-20T08:00:00+07:00">'
                "<title>Prabowo</title>"
            )
            args = SimpleNamespace(
                topic=topic, start_date=date(2024, 10, 20), end_date=date(2024, 10, 20),
                portal=["detik.com"], archive_pages=None, archive_query=[], no_archive=True,
                query=["Prabowo"], workers=1, search_results=None, output=root / "out.jsonl",
            )
            content = "Prabowo membahas kebijakan kabinet dalam rapat bersama sejumlah menteri. " * 4
            with patch.object(topic_backfill, "search_google_news", return_value=[
                {"url": article_url, "title": "Prabowo",
                 "published_date": "2024-10-20T01:00:00Z", "provenance": "q"},
            ]), patch.object(
                topic_backfill, "fetch_page",
                return_value=SimpleNamespace(content=page.encode(), text=page, url=article_url),
            ), patch.object(topic_backfill, "extract_clean_article_text", return_value=content):
                report = topic_backfill.run_backfill(args)
            self.assertEqual(report["articles"], 1)
            report_file = root / "out.report.json"
            self.assertTrue(report_file.exists())
            payload = json.loads(report_file.read_text(encoding="utf-8"))
            self.assertEqual(payload["articles"], 1)
            self.assertEqual(payload["by_domain"], {"news.detik.com": 1})
            self.assertEqual(report["report"], str(report_file))


if __name__ == "__main__":
    unittest.main()
