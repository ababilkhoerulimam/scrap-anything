from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from scripts import historical_verification as verify
from scripts.kompas_editions import edition_candidates, edition_prefix


class HistoricalVerificationTests(TestCase):
    def test_resume_retries_only_transient_rows_and_retains_attempts(self):
        a = "https://example.com/berita/1999/04/01/a"
        b = "https://example.com/berita/1999/04/01/b"
        with TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "candidates.jsonl"
            manifest.write_text("".join(json.dumps({"url": url, "queries": ["pilot"]}) + "\n" for url in (a, b)),
                                encoding="utf-8")
            args = SimpleNamespace(manifest=[manifest], out=root / "verified.jsonl",
                                   start_date=date(1999, 1, 1), end_date=date(1999, 12, 31),
                                   workers=1, retry_failed=False)
            first = [
                {"status": "fetch_failed", "retryable": True, "failures": {"ReadTimeout": 1}},
                {"status": "publication_date_missing", "retryable": False, "failures": {}},
            ]
            with patch.object(verify, "verify_candidate", side_effect=first) as request:
                verify.run_verification(args)
                verify.run_verification(args)
                self.assertEqual(request.call_count, 2)
            args.retry_failed = True
            ok = {"status": "accepted", "retryable": False, "failures": {}, "canonical_url": a,
                  "publish_date": "1999-04-01T00:00:00+07:00"}
            with patch.object(verify, "verify_candidate", return_value=ok) as request:
                report = verify.run_verification(args)
                request.assert_called_once()
            rows = [json.loads(line) for line in args.out.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([row["attempts"] for row in rows], [2, 1])
            self.assertEqual(report["verified_by_publication_period"], {"before_2000": 1})
            accepted = json.loads(args.out.with_suffix(".accepted.jsonl").read_text(encoding="utf-8"))
            self.assertEqual(accepted["url"], a)
            coverage = args.out.with_suffix(".coverage.csv").read_text(encoding="utf-8")
            self.assertIn("example.com,1999,verified,2,1,0", coverage)

    def test_edition_prefix_candidates_skip_other_editions_and_clean_default_ports(self):
        day = date(1999, 5, 3)
        self.assertEqual(edition_prefix(day), "www.kompas.com/kompas-cetak/9905/03/")
        rows = [
            {"timestamp": "20010121000000", "original": "http://www.kompas.com:80/kompas-cetak/9905/03/LN/news.htm"},
            {"timestamp": "20010121000000", "original": "http://www.kompas.com/kompas-cetak/9905/04/LN/news.htm"},
            {"timestamp": "20010121000000", "original": "http://www.kompas.com/kompas-cetak/9905/03/index.htm"},
            {"timestamp": "20010121000000", "original": "http://www.kompas.com:8080/kompas-cetak/9905/03/LN/news.htm"},
        ]
        candidates = list(edition_candidates(day, rows))
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["url"], "http://www.kompas.com/kompas-cetak/9905/03/LN/news.htm")
