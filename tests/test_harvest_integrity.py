"""Integrity tests for harvest record ordering, limit distribution, and worker failures."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from processors.content_policy import MIN_BODY_CHARS
from processors.fetch_pipeline import REASON_NOT_FOUND, FetchResult
from processors.record_writer import JsonlSink, build_topic_record
from scripts import topic_harvester


class _FakeFrontier:
    def __init__(self, db_path=None):
        self.db_path = db_path
        self.reset_calls = 0
        self.requeue_calls = 0
        self.flushes = 0
        self.closed = False

    def reset_in_progress(self):
        self.reset_calls += 1
        return 3

    def requeue_dead(self, before, reason_like=""):
        self.requeue_calls += 1
        return 5

    def flush(self):
        self.flushes += 1

    def close(self):
        self.closed = True


class _FakeProcess:
    exitcode = 0
    instances = []

    def __init__(self, target=None, args=()):
        self.target = target
        self.args = args
        self.started = False
        self.joined = False
        self.exitcode = type(self).exitcode
        type(self).instances.append(self)

    def start(self):
        self.started = True

    def join(self):
        self.joined = True


class TestSinkFlushOrder(unittest.TestCase):
    def test_emit_flushes_handle_before_mark_completed(self):
        events = []

        class Handle:
            def write(self, data):
                events.append("write")

            def flush(self):
                events.append("flush")

        class Frontier:
            def mark_completed(self, url, immediate=False):
                events.append("mark_completed")

            def mark_failed(self, url, error="", immediate=False):
                events.append("mark_failed")

        sink = JsonlSink(Handle(), Frontier(), "test", "out.jsonl")
        asyncio.run(sink.emit({"url": "https://a.example.com/1", "content": "body"}))

        self.assertIn("flush", events)
        self.assertLess(events.index("write"), events.index("flush"))
        self.assertLess(events.index("flush"), events.index("mark_completed"))


class TestDateStatusNormalization(unittest.TestCase):
    def test_date_status_compares_wib_day(self):
        # 01:00 WIB on Jan 1 is still Dec 31 in UTC, but the window is WIB dates.
        record = build_topic_record(
            "https://a.example.com/x", "T", "body", "sports", "",
            "2026-01-01T01:00:00+07:00",
            window_start="2026-01-01", window_end="2026-12-31",
        )
        self.assertEqual(record["date_status"], "ok")

    def test_date_status_utc_previous_day_still_inside_wib_window(self):
        # 20:00 UTC Dec 31 is 03:00 WIB Jan 1.
        record = build_topic_record(
            "https://a.example.com/x", "T", "body", "sports", "",
            "2025-12-31T20:00:00Z",
            window_start="2026-01-01", window_end="2026-01-01",
        )
        self.assertEqual(record["date_status"], "ok")

    def test_date_status_rejects_wib_day_outside_window(self):
        # 23:30 UTC-05:00 on Jan 1 is 11:30 WIB Jan 2.
        record = build_topic_record(
            "https://a.example.com/x", "T", "body", "sports", "",
            "2026-01-01T23:30:00-05:00",
            window_start="2026-01-01", window_end="2026-01-01",
        )
        self.assertEqual(record["date_status"], "outside_window")


class TestWorkerFallbackGate(unittest.TestCase):
    def test_worker_passes_min_body_chars_as_fallback(self):
        captured = {}

        class FakeSink:
            async def emit(self, record, **kwargs):
                raise AssertionError("should not emit")

            async def fail(self, url, reason):
                captured["failed_url"] = url

        async def fake_worker(**kwargs):
            await kwargs["process_item"](
                {"url": "https://news.example.com/a", "portal": "news.example.com"},
                FakeSink(),
            )
            return 0

        async def fake_fetch(*args, **kwargs):
            captured.update(kwargs)
            return FetchResult(None, "", "HTTP 500", "", "", 500, "low", "error")

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "run_async_worker", fake_worker), \
                 patch.object(topic_harvester, "fetch_article", fake_fetch):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=str(Path(tmp) / "part0.jsonl"),
                    db_path=str(Path(tmp) / "frontier.db"),
                    concurrency=1,
                    limit_per_worker=1,
                ))

        self.assertEqual(captured["min_content_length"], MIN_BODY_CHARS)
        self.assertEqual(captured["fallback_min_content_length"], MIN_BODY_CHARS)


    def test_worker_retries_404_without_page_all_and_records_bare_url(self):
        captured = {}

        class FakeSink:
            async def emit(self, record, **kwargs):
                captured["record"] = record
                captured["frontier_url"] = kwargs.get("frontier_url")

            async def fail(self, url, reason):
                captured["failed_url"] = url

        async def fake_worker(**kwargs):
            await kwargs["process_item"](
                {"url": "https://www.liputan6.com/news/read/1/a?page=all", "portal": "liputan6_com"},
                FakeSink(),
            )
            return 0

        calls = []

        async def fake_fetch(session, curl, channel, url, **kwargs):
            calls.append(url)
            if url.endswith("?page=all"):
                return FetchResult(None, None, REASON_NOT_FOUND)
            return FetchResult(
                "Isi artikel.", "curl_impersonate", None, "Judul", "2025-01-02T00:00:00Z", 20, "ok", "article",
            )

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "run_async_worker", fake_worker), \
                 patch.object(topic_harvester, "fetch_article", side_effect=fake_fetch):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=str(Path(tmp) / "part0.jsonl"),
                    db_path=str(Path(tmp) / "frontier.db"),
                    concurrency=1,
                    limit_per_worker=1,
                ))
        self.assertEqual(calls, [
            "https://www.liputan6.com/news/read/1/a?page=all",
            "https://www.liputan6.com/news/read/1/a",
        ])
        self.assertEqual(captured["record"]["url"], "https://www.liputan6.com/news/read/1/a")
        self.assertEqual(captured["frontier_url"], "https://www.liputan6.com/news/read/1/a?page=all")


class TestLimitDistribution(unittest.TestCase):
    def test_split_limit_gives_remainder_to_leading_cores(self):
        self.assertEqual(topic_harvester._split_limit(10, 3), [4, 3, 3])
        self.assertEqual(topic_harvester._split_limit(10, 2), [5, 5])
        self.assertEqual(topic_harvester._split_limit(2, 3), [1, 1, 0])
        self.assertEqual(topic_harvester._split_limit(0, 2), [0, 0])


class TestHarvestParentProcesses(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.out = Path(self.temp_dir.name) / "out.jsonl"
        _FakeProcess.instances = []
        _FakeProcess.exitcode = 0

    def tearDown(self):
        self.temp_dir.cleanup()

    def _run_harvest(self, exitcode, retry_failed=False):
        _FakeProcess.exitcode = exitcode
        created = {}

        def make_frontier(db_path):
            created["frontier"] = _FakeFrontier(db_path)
            return created["frontier"]

        with patch.object(topic_harvester, "Process", _FakeProcess), \
             patch.object(topic_harvester, "CrawlFrontier", make_frontier), \
             patch.object(topic_harvester, "discover_topic_articles", return_value=0), \
             patch.object(topic_harvester, "merge_jsonl_files", return_value={
                 "articles": 0, "url_dupes": 0, "content_dupes": 0,
             }):
            topic_harvester.harvest_topic(
                topic_name="ikn", days=30, cores=3, concurrency=2,
                limit=10, resume=False, output_override=str(self.out),
                retry_failed=retry_failed,
            )
        return created["frontier"], _FakeProcess.instances

    def test_limit_is_distributed_without_dropping_remainder(self):
        frontier, processes = self._run_harvest(exitcode=0)
        limits = [proc.args[5] for proc in processes]
        self.assertEqual(limits, [4, 3, 3])
        self.assertEqual(frontier.reset_calls, 0)

    def test_retry_failed_requeues_dead_rows_before_workers(self):
        frontier, _ = self._run_harvest(exitcode=0, retry_failed=True)
        self.assertEqual(frontier.requeue_calls, 1)

    def test_nonzero_worker_exitcode_logs_error_and_resets_in_progress(self):
        with self.assertLogs("topic_harvester", level="ERROR") as logs:
            frontier, processes = self._run_harvest(exitcode=1)

        self.assertEqual(len(processes), 3)
        self.assertTrue(all(proc.joined for proc in processes))
        self.assertEqual(frontier.reset_calls, 1)
        self.assertTrue(any("exitcode=1" in line for line in logs.output))


if __name__ == "__main__":
    unittest.main()
