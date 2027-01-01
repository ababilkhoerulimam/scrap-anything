import json
import re
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase

from processors.archive_registry import ArchiveSpec
from scripts.archive_coverage import build_coverage, run_coverage
from scripts.probe_archive_audit import Probe


class _Resp:
    def __init__(self, text, status=200):
        self.status_code = status
        self.text = text


class ProbeTemplateDiscoveryTests(TestCase):
    def _probe(self, handler):
        probe = Probe(delay=0)
        probe.get = lambda url, **kw: handler(url)
        return probe

    def test_detects_query_date_index_with_dated_articles(self):
        def handler(url):
            match = re.search(r"date=(\d{4})-(\d{2})-(\d{2})", url)
            if not match:
                return None
            year, month, day = match.groups()
            if int(year) < 2020:
                return _Resp("<html></html>")
            slug = f"/berita/{year}/{month}/{day}/judul-berita-{day}"
            return _Resp(f'<a href="{slug}">a</a>')

        found = self._probe(handler).try_candidate_templates("news.example")
        self.assertIsNotNone(found)
        self.assertTrue(found["works"])
        self.assertEqual(found["oldest_year"], 2020)
        self.assertIn("/indeks?date=", found["template_url"])
        self.assertIn(r"\d+", found["suggested_config"]["article_regex"])

    def test_rejects_index_that_ignores_date_parameter(self):
        same = '<a href="/berita/2026/12/31/sama-saja">a</a>'

        def handler(url):
            return _Resp(same)

        found = self._probe(handler).try_candidate_templates("news.example")
        self.assertIsNone(found)

    def test_article_like_and_regex_inference(self):
        self.assertFalse(Probe._is_article_like("/tag/mbg"))
        self.assertFalse(Probe._is_article_like("/indeks"))
        self.assertTrue(Probe._is_article_like("/berita/12345/judul-berita"))
        regex = Probe._infer_article_regex({
            "/berita/12345/judul-satu", "/berita/67890/judul-dua",
        })
        self.assertTrue(re.search(regex, "/berita/999/judul-lain"))


class ArchiveCoverageTests(TestCase):
    def test_filters_exact_dates_and_resolves_most_specific_portal(self):
        rows = [
            {"url": "https://news.detik.com/a", "verified_publication_date": "2025-05-31"},
            {"url": "https://news.detik.com/b", "verified_publication_date": "2025-06-01"},
            {"url": "https://metro.news.detik.com/c", "date_hint": "2025-06-30"},
            {"url": "https://news.detik.com/d"},
        ]
        report = build_coverage(rows, {}, ["detik.com", "metro.news.detik.com"],
                                date(2025, 6, 1), date(2025, 6, 30))
        self.assertEqual(report["portals_total"], 2)
        self.assertEqual(report["by_year"]["2025"], {"candidates": 2, "verified": 1})
        portals = {portal["domain"]: portal for portal in report["portals"]}
        self.assertEqual(portals["detik.com"]["verified"], 1)
        self.assertEqual(portals["detik.com"]["undated_candidates"], 1)
        self.assertEqual(portals["metro.news.detik.com"]["candidates"], 1)

    def test_output_cannot_replace_input(self):
        with TemporaryDirectory() as folder:
            manifest = Path(folder) / "verify.jsonl"
            fixture = b'{"url":"https://example.com/article"}\n'
            manifest.write_bytes(fixture)
            args = SimpleNamespace(manifest=[manifest], out=manifest, start_date=date(2025, 1, 1),
                                   end_date=date(2025, 12, 31))
            with self.assertRaisesRegex(ValueError, "differ"):
                run_coverage(args)
            self.assertEqual(manifest.read_bytes(), fixture)

    def test_groups_by_portal_and_year_and_marks_disabled(self):
        spec_ok = ArchiveSpec(domain="ok.example", template_url="https://ok.example/indeks?date={day}",
                              article_regex=re.compile(r"/read/"), discovery_mode="index")
        spec_manual = ArchiveSpec(domain="waf.example", template_url="", article_regex=re.compile(r""),
                                  discovery_mode="manual", enabled=False)
        rows = [
            {"domain": "ok.example", "status": "accepted", "canonical_url": "https://ok.example/read/1",
             "publish_date": "2025-03-01"},
            {"domain": "ok.example", "status": "accepted", "canonical_url": "https://ok.example/read/1",
             "publish_date": "2025-03-01"},
            {"domain": "ok.example", "status": "fetch_failed", "date_hint": "2025-04-01"},
            {"domain": "other.example", "status": "accepted", "url": "https://other.example/a",
             "verified_publication_date": "2026-01-02"},
        ]
        report = build_coverage(
            rows, {"ok.example": spec_ok, "waf.example": spec_manual},
            ["ok.example", "waf.example", "other.example"],
            date(2025, 1, 1), date(2026, 12, 31),
        )
        self.assertEqual(report["portals_total"], 3)
        self.assertEqual(report["portals_with_verified"], 2)
        self.assertIn("waf.example", report["manual_or_disabled"])
        self.assertEqual(report["registry_summary"]["manual:disabled"], 1)
        self.assertEqual(report["by_year"]["2025"]["verified"], 1)
        self.assertEqual(report["by_year"]["2025"]["candidates"], 3)
        self.assertEqual(report["by_year"]["2026"]["verified"], 1)
        portal = next(p for p in report["portals"] if p["domain"] == "ok.example")
        self.assertEqual(portal["verified"], 1)
        self.assertEqual(portal["candidates"], 3)

    def test_run_coverage_reads_manifest_and_writes_report(self):
        with TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "verify.jsonl"
            manifest.write_text(json.dumps({
                "domain": "ok.example", "status": "accepted",
                "canonical_url": "https://ok.example/read/1", "publish_date": "2025-05-05",
            }) + "\n", encoding="utf-8")
            out = Path(tmp) / "coverage.json"
            args = SimpleNamespace(manifest=[manifest], start_date=date(2025, 1, 1),
                                   end_date=date(2025, 12, 31), out=out)
            report = run_coverage(args)
            self.assertEqual(report["by_year"]["2025"]["verified"], 1)
            self.assertTrue(out.exists())
