"""Behavioral tests for shared helpers: SQLite WAL, proxy setup, checkpoints, pacing."""

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from processors.backfill_checkpoint import BackfillCheckpoint
from processors.cli_support import configure_proxy
from processors.http_client import ResilientHttpClient
from processors.portal_pacing import SLOW_PORTAL_DOMAINS
from processors.sqlite_util import connect_wal


class ConnectWalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "test.db"

    def test_connection_uses_wal_and_is_closed_after_context(self):
        with connect_wal(self.db_path) as conn:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            conn.execute("CREATE TABLE t (v TEXT)")
            conn.execute("INSERT INTO t VALUES ('a')")

        with self.assertRaises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")

        with connect_wal(self.db_path) as reopened:
            self.assertEqual(reopened.execute("SELECT v FROM t").fetchone()[0], "a")

    def test_row_factory_and_extra_pragmas_are_applied(self):
        with connect_wal(
            self.db_path,
            row_factory=sqlite3.Row,
            extra_pragmas=("PRAGMA foreign_keys = ON",),
        ) as conn:
            self.assertEqual(conn.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            conn.execute("CREATE TABLE t (name TEXT)")
            conn.execute("INSERT INTO t VALUES ('satu')")
            row = conn.execute("SELECT name FROM t").fetchone()
            self.assertEqual(row["name"], "satu")

    def test_exception_rolls_back_and_closes_connection(self):
        with connect_wal(self.db_path) as conn:
            conn.execute("CREATE TABLE t (v TEXT)")

        with self.assertRaises(RuntimeError):
            with connect_wal(self.db_path) as conn:
                conn.execute("INSERT INTO t VALUES ('batal')")
                raise RuntimeError("boom")

        with self.assertRaises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")

        with connect_wal(self.db_path) as reopened:
            self.assertEqual(reopened.execute("SELECT COUNT(*) FROM t").fetchone()[0], 0)


class ConfigureProxyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.client = ResilientHttpClient()

    def test_explicit_proxy_is_pinned_and_reported(self):
        with patch("processors.cli_support.default_http_client", self.client):
            count, source = configure_proxy(proxy="1.2.3.4:8080:user:pass")

        self.assertEqual(count, 1)
        self.assertEqual(source, "1.2.3.4:8080:user:pass")
        self.assertEqual(self.client.get_active_proxy(), "http://user:pass@1.2.3.4:8080")

    def test_explicit_proxies_file_loads_unique_entries(self):
        proxies_file = self.root / "proxies.txt"
        proxies_file.write_text("# comment\n10.0.0.1:8080\n\n10.0.0.1:8080\n", encoding="utf-8")

        with patch("processors.cli_support.default_http_client", self.client):
            count, source = configure_proxy(proxies_file=str(proxies_file))

        self.assertEqual(count, 1)
        self.assertEqual(source, str(proxies_file))
        self.assertEqual(self.client.get_active_proxy(), "http://10.0.0.1:8080")

    def test_default_proxies_file_is_used_when_present(self):
        default_file = self.root / "default_proxies.txt"
        default_file.write_text("10.0.0.2:9090\n", encoding="utf-8")

        with patch("processors.cli_support.default_http_client", self.client), patch(
            "processors.cli_support.DEFAULT_PROXIES_FILE", default_file
        ):
            count, source = configure_proxy()

        self.assertEqual(count, 1)
        self.assertEqual(source, str(default_file))
        self.assertEqual(self.client.get_active_proxy(), "http://10.0.0.2:9090")

    def test_missing_default_proxies_file_reports_zero(self):
        missing = self.root / "missing_proxies.txt"

        with patch("processors.cli_support.default_http_client", self.client), patch(
            "processors.cli_support.DEFAULT_PROXIES_FILE", missing
        ):
            count, source = configure_proxy()

        self.assertEqual(count, 0)
        self.assertEqual(source, "")
        self.assertIsNone(self.client.get_active_proxy())


class BackfillCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "nested" / "checkpoint.db"
        self.settings = {"topic": "prabowo", "start_date": "2025-01-01"}

    def test_signature_ignores_capture_order(self):
        first = BackfillCheckpoint.signature(("https://a.com/1", None, ["b", "a"]))
        second = BackfillCheckpoint.signature(("https://a.com/1", None, ("a", "b")))
        other = BackfillCheckpoint.signature(("https://a.com/2", None, ["a", "b"]))

        self.assertEqual(first, second)
        self.assertNotEqual(first, other)

    def test_candidates_and_accepted_results_resume_after_reopen(self):
        signature = BackfillCheckpoint.signature(("https://a.com/1", None, ["cap"]))
        with BackfillCheckpoint(self.path, self.settings) as checkpoint:
            checkpoint.save_candidates([{"url": "https://a.com/1", "date_hint": "2025-01-02"}])
            checkpoint.save_result(signature, "accepted", {"url": "https://a.com/1"}, {"attempts": []})

        self.assertTrue(self.path.exists())
        with BackfillCheckpoint(self.path, self.settings) as resumed:
            self.assertEqual(
                resumed.saved_candidates(),
                [{"url": "https://a.com/1", "date_hint": "2025-01-02"}],
            )
            self.assertEqual(
                resumed.completed(),
                {signature: ["accepted", {"url": "https://a.com/1"}, {"attempts": []}]},
            )

    def test_fetch_failed_results_are_not_persisted(self):
        failed = BackfillCheckpoint.signature(("https://a.com/fail", None, []))
        rejected_with_fetch_failure = BackfillCheckpoint.signature(("https://a.com/rej", None, []))
        rejected = BackfillCheckpoint.signature(("https://a.com/plain", None, []))
        with BackfillCheckpoint(self.path, self.settings) as checkpoint:
            checkpoint.save_result(failed, "fetch_failed", {"url": "https://a.com/fail"}, {})
            checkpoint.save_result(
                rejected_with_fetch_failure,
                "rejected",
                {"url": "https://a.com/rej"},
                {"attempts": [{"status": "fetch_failed"}]},
            )
            checkpoint.save_result(
                rejected,
                "rejected",
                {"url": "https://a.com/plain"},
                {"attempts": [{"status": "http_error"}]},
            )

            completed = checkpoint.completed()
            self.assertNotIn(failed, completed)
            self.assertNotIn(rejected_with_fetch_failure, completed)
            self.assertEqual(completed[rejected][0], "rejected")

    def test_different_settings_rejected_on_open(self):
        with BackfillCheckpoint(self.path, self.settings) as checkpoint:
            checkpoint.save_result(
                BackfillCheckpoint.signature(("https://a.com/1", None, [])),
                "accepted",
                {"url": "https://a.com/1"},
                {},
            )

        with self.assertRaises(ValueError):
            with BackfillCheckpoint(self.path, {"topic": "other"}):
                pass


class PortalPacingTests(unittest.TestCase):
    def test_slow_domains_are_bare_lowercase_hosts(self):
        self.assertIn("fajar.co.id", SLOW_PORTAL_DOMAINS)
        for domain in SLOW_PORTAL_DOMAINS:
            self.assertEqual(domain, domain.lower())
            self.assertNotIn("/", domain)
            self.assertNotIn(":", domain)


if __name__ == "__main__":
    unittest.main()
