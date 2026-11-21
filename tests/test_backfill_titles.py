"""Tests for the offline title backfill."""

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts.backfill_titles import fill_title, main

ARTICLE = "Jakarta - Pelatih Persib menyebut anak asuhnya bermain disiplin. " * 3
ENVELOPE = "Title: Hasil PSS vs Borneo\nURL Source: https://a.example.com/x\n\n" + ARTICLE


class FillTitleTests(unittest.TestCase):
    def test_envelope_title_is_used(self):
        updated, filled = fill_title({"url": "u", "title": "", "content": ENVELOPE})

        self.assertTrue(filled)
        self.assertEqual(updated["title"], "Hasil PSS vs Borneo")

    def test_existing_title_is_never_overwritten(self):
        record = {"url": "u", "title": "Judul Asli", "content": ENVELOPE}

        updated, filled = fill_title(record)

        self.assertFalse(filled)
        self.assertEqual(updated["title"], "Judul Asli")

    def test_article_without_envelope_is_left_alone(self):
        updated, filled = fill_title({"url": "u", "title": "", "content": ARTICLE})

        self.assertFalse(filled)
        self.assertEqual(updated["title"], "")

    def test_only_the_title_key_changes(self):
        record = {"url": "u", "title": "", "content": ENVELOPE, "quality": "reject"}

        updated, _ = fill_title(record)

        self.assertEqual(set(updated), set(record))


class CommandLineTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = Path(self.temp_dir.name) / "corpus.jsonl"
        records = [
            {"url": "https://a.example.com/1", "title": "", "content": ENVELOPE},
            {"url": "https://a.example.com/2", "title": "Sudah Ada", "content": ENVELOPE},
            {"url": "https://a.example.com/3", "title": "", "content": ARTICLE},
        ]
        with open(self.path, "w", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record) + "\n")
        self.original = self.path.read_bytes()

    def tearDown(self):
        self.temp_dir.cleanup()

    def _run(self, *flags):
        buffer = io.StringIO()
        with patch.object(sys, "argv", ["backfill_titles.py", "--path", str(self.path), *flags]):
            with redirect_stdout(buffer):
                code = main()
        return code, buffer.getvalue()

    def test_dry_run_writes_nothing(self):
        code, output = self._run("--dry-run", "--report")

        self.assertEqual(code, 0)
        self.assertEqual(self.path.read_bytes(), self.original)
        self.assertIn("filled=1", output)
        self.assertIn("already_titled=1", output)
        self.assertIn("no_title_available=1", output)

    def test_apply_fills_the_empty_title(self):
        code, output = self._run("--apply", "--report")

        self.assertEqual(code, 0)
        self.assertIn("filled=1", output)
        rows = [json.loads(line) for line in self.path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(rows[0]["title"], "Hasil PSS vs Borneo")
        self.assertEqual(rows[1]["title"], "Sudah Ada")
        self.assertEqual(rows[2]["title"], "")

    def test_apply_keeps_an_existing_backup(self):
        existing = self.path.with_suffix(".jsonl.bak")
        existing.write_bytes(b"snapshot lama\n")

        self._run("--apply")

        self.assertEqual(existing.read_bytes(), b"snapshot lama\n")
        self.assertTrue(self.path.with_suffix(".jsonl.titlebak").exists())

    def test_apply_is_idempotent(self):
        self._run("--apply")
        once = self.path.read_bytes()
        code, output = self._run("--apply", "--report")

        self.assertEqual(code, 0)
        self.assertEqual(self.path.read_bytes(), once)
        self.assertIn("filled=0", output)


if __name__ == "__main__":
    unittest.main()
