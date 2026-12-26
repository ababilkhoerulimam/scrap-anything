"""Canonical URL/content dedup, merge, and cross-process stable DAPT hashing."""

from contextlib import redirect_stdout
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from processors.dapt import build_dapt_corpus, dedup_key
from processors.dedup import content_key, dedupe_records, merge_jsonl_files, url_key

REPO_ROOT = Path(__file__).resolve().parent.parent


class UrlKeyTests(unittest.TestCase):
    def test_www_trailing_slash_and_amp_collapse_to_one_key(self):
        self.assertEqual(
            url_key("https://www.example.com/berita/x/amp?utm_source=a&id=7"),
            url_key("http://example.com/berita/x/?id=7&fbclid=z"),
        )

    def test_query_article_ids_are_kept_and_sorted(self):
        self.assertNotEqual(url_key("https://a.com/read?id=1"), url_key("https://a.com/read?id=2"))
        self.assertEqual(url_key("https://a.com/read?b=2&a=1"), url_key("https://a.com/read?a=1&b=2"))

    def test_path_case_is_preserved(self):
        self.assertNotEqual(url_key("https://a.com/X"), url_key("https://a.com/x"))


class ContentKeyTests(unittest.TestCase):
    def test_whitespace_and_case_are_normalized(self):
        self.assertEqual(content_key("Halo   Dunia\n"), content_key("halo dunia"))

    def test_different_text_differs(self):
        self.assertNotEqual(content_key("satu"), content_key("dua"))

    def test_digest_is_sha256_hex(self):
        self.assertEqual(len(content_key("apa saja")), 64)
        self.assertEqual(content_key("apa saja"), content_key("apa saja"))


class DedupeRecordsTests(unittest.TestCase):
    def test_longer_body_wins_on_url_collision(self):
        records = [
            {"url": "https://www.a.com/x?utm_source=1", "content": "pendek", "publish_date": "2026-01-01"},
            {"url": "https://a.com/x/", "content": "lebih panjang isinya", "publish_date": "2026-01-01"},
        ]
        kept, stats = dedupe_records(records)
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0]["content"], "lebih panjang isinya")
        self.assertEqual(stats["url_dupes"], 1)

    def test_identical_content_from_two_urls_keeps_first_by_date_url(self):
        records = [
            {"url": "https://b.com/2", "content": "sama persis", "publish_date": "2026-01-02"},
            {"url": "https://a.com/1", "content": "sama  persis", "publish_date": "2026-01-01"},
        ]
        kept, stats = dedupe_records(records)
        self.assertEqual([r["url"] for r in kept], ["https://a.com/1"])
        self.assertEqual(stats["content_dupes"], 1)

    def test_empty_bodies_are_not_content_deduplicated(self):
        records = [
            {"url": "https://a.com/1", "content": "", "publish_date": "2026-01-01"},
            {"url": "https://a.com/2", "content": "", "publish_date": "2026-01-01"},
        ]
        kept, stats = dedupe_records(records)
        self.assertEqual(len(kept), 2)
        self.assertEqual(stats["content_dupes"], 0)

    def test_records_without_url_are_dropped(self):
        kept, _ = dedupe_records([{"content": "x"}, {"url": "https://a.com/1", "content": "y"}])
        self.assertEqual([r["url"] for r in kept], ["https://a.com/1"])


class MergeJsonlFilesTests(unittest.TestCase):
    def test_merge_writes_deduped_output_atomically(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            first = base / "a.jsonl"
            second = base / "b.jsonl"
            first.write_text("\n".join([
                json.dumps({"url": "https://www.a.com/1?utm_source=x", "content": "satu", "publish_date": "2026-01-01"}),
                json.dumps({"url": "https://a.com/2", "content": "dua", "publish_date": "2026-01-02"}),
            ]) + "\n", encoding="utf-8")
            second.write_text("\n".join([
                json.dumps({"url": "https://a.com/1/", "content": "satu lebih panjang", "publish_date": "2026-01-01"}),
                json.dumps({"url": "https://a.com/3", "content": "DUA", "publish_date": "2026-01-03"}),
            ]) + "\n", encoding="utf-8")
            out = base / "merged.jsonl"
            res = merge_jsonl_files([first, second], out)
            rows = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual(res["status"], "success")
            self.assertEqual(res["articles"], 2)
            self.assertEqual(res["url_dupes"], 1)
            self.assertEqual(res["content_dupes"], 1)
            self.assertEqual([r["url"] for r in rows], ["https://a.com/1/", "https://a.com/2"])
            self.assertEqual(rows[0]["content"], "satu lebih panjang")

    def test_merge_can_include_existing_output_as_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out.jsonl"
            part = Path(tmp) / "out.jsonl.part0"
            out.write_text(
                json.dumps({"url": "https://a.com/1", "content": "lama", "publish_date": "2026-01-01"}) + "\n",
                encoding="utf-8",
            )
            part.write_text(
                json.dumps({"url": "https://a.com/1", "content": "baru lebih panjang", "publish_date": "2026-01-01"}) + "\n",
                encoding="utf-8",
            )
            merge_jsonl_files([out, part], out)
            rows = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["content"], "baru lebih panjang")


class DaptStableHashTests(unittest.TestCase):
    def test_dedup_key_is_stable_across_hash_seeds(self):
        script = "from processors.dapt import dedup_key; print(dedup_key(['satu','dua','tiga']))"
        outputs = []
        for seed in ("1", "2"):
            env = dict(os.environ, PYTHONHASHSEED=seed, PYTHONPATH=str(REPO_ROOT))
            proc = subprocess.run(
                [sys.executable, "-c", script],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            outputs.append(proc.stdout.strip())
        self.assertEqual(outputs[0], outputs[1])
        self.assertEqual(len(outputs[0]), 64)
        self.assertEqual(outputs[0], dedup_key(["satu", "dua", "tiga"]))

    def test_dapt_corpus_dedups_same_40_word_prefix(self):
        words = " ".join(f"kata{i}" for i in range(45))
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.jsonl"
            out = Path(tmp) / "out.txt"
            src.write_text(
                json.dumps({"content": words + " ekor satu"}) + "\n"
                + json.dumps({"content": words + " ekor dua"}) + "\n",
                encoding="utf-8",
            )
            stats = build_dapt_corpus(input_path=src, output_path=out, min_words=20)
            self.assertEqual(stats["articles_retained"], 1)
            self.assertEqual(stats["discarded_duplicate"], 1)


class TopicMergeCliTests(unittest.TestCase):
    def test_topic_merge_writes_output_and_report(self):
        from cli import main

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            src = base / "in.jsonl"
            src.write_text(
                json.dumps({
                    "url": "https://a.com/1", "content": "isi", "publish_date": "2026-01-01",
                    "portal": "a.com", "quality": "ok",
                }) + "\n"
                + json.dumps({
                    "url": "https://a.com/1/", "content": "isi", "publish_date": "2026-01-01",
                    "portal": "a.com", "quality": "ok",
                }) + "\n",
                encoding="utf-8",
            )
            out = base / "merged.jsonl"
            argv = ["cli.py", "topic", "merge", str(src), "--output", str(out)]
            buf = io.StringIO()
            with patch.object(sys, "argv", argv), redirect_stdout(buf):
                main()
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["articles"], 1)
            self.assertTrue(out.exists())
            self.assertTrue((base / "merged.report.json").exists())


if __name__ == "__main__":
    unittest.main()
