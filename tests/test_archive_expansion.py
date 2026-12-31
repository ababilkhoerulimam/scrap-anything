from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase

from scripts.edition_coverage import run_edition_coverage
from scripts.historical_verification import skip_by_url_date, verification_priority
from scripts.kompas_editions import requested_editions
from scripts.pdf_editions import Line, article_regions


class ArchiveExpansionTests(TestCase):
    def test_edition_range_includes_explicit_days_and_respects_step(self):
        start = date(1999, 5, 1)
        end = date(1999, 5, 6)
        self.assertEqual(
            requested_editions([date(1999, 5, 2)], start, end, 2),
            [date(1999, 5, day) for day in (1, 2, 3, 5)],
        )

    def test_date_hint_never_excludes_a_capture_or_prior_verified_date(self):
        start, end = date(1999, 1, 1), date(1999, 12, 31)
        item = {"url_date_hint": "2020-05-10", "date_hint": "2020-05-10", "captures": {}}
        self.assertTrue(skip_by_url_date(item, start, end))
        self.assertEqual(verification_priority(item, start, end)[0], 2)
        item["captures"] = {"20000708182231": "capture"}
        self.assertFalse(skip_by_url_date(item, start, end))
        item["previous_verified_date"] = "1999-05-03T00:00:00+07:00"
        self.assertEqual(verification_priority(item, start, end)[0], 0)

    def test_coverage_keeps_unscanned_dates_separate_from_errors_and_empty_results(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            evidence = root / "evidence.json"
            evidence.write_text(json.dumps({"editions": [
                {"publisher": "kompas.com", "edition_date": "1999-05-01", "status": 503},
                {"publisher": "kompas.com", "edition_date": "1999-05-02", "status": 200, "article_candidates": 0},
                {"publisher": "kompas.com", "edition_date": "1999-05-04", "status": 200,
                 "article_candidates": 12, "limit_reached": True},
            ]}), encoding="utf-8")
            args = SimpleNamespace(evidence=[evidence], verified=[], start_date=date(1999, 5, 1),
                                   end_date=date(1999, 5, 4), portal=[], out=root / "coverage.csv")
            summary = run_edition_coverage(args)
            self.assertEqual(summary["status_by_scope"]["day"], {
                "check_failed": 1, "checked_empty": 1, "unscanned": 1, "checked_limit_reached": 1,
            })

    def test_pdf_layout_keeps_two_body_columns_in_reading_order(self):
        lines = [
            Line("KABARDARIKOTA", (185, 64, 450, 90), 27, 0.98),
            Line("PUSATPASAR", (185, 82, 329, 108), 27, 0.98),
        ]
        for n in range(5):
            y = 123 + n * 14
            lines.extend([
                Line(f"masthead editorial {n} news office", (40, y, 160, y + 10), 10),
                Line(f"left {n} longer than a few words in the column.", (185, y, 310, y + 10), 10),
                Line(f"right {n} longer than a few words in the column.", (330, y, 502, y + 10), 10),
            ])
        articles = list(article_regions(lines, 550, 730))
        self.assertEqual(len(articles), 1)
        article = articles[0]
        self.assertEqual(article["title"], "KABARDARIKOTA PUSATPASAR")
        self.assertEqual(len(article["body_regions"]), 2)
        self.assertLess(article["content"].index("left 4"), article["content"].index("right 0"))
        self.assertNotIn("masthead", article["content"])
