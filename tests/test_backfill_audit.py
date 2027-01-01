import hashlib
import json
from datetime import date
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase

from processors.dedup import content_key, url_key
from scripts.topic_backfill import extract_article


DRIVER = r"""
import json, os, sys
import requests
from pathlib import Path
from datetime import date
from types import SimpleNamespace
from scripts import topic_backfill as backfill

root, name, interrupt, checkpoint = Path(sys.argv[1]), sys.argv[2], sys.argv[3] == "1", sys.argv[4] == "1"
log = root / (name + ".requests")

def fetch(url, domains, **kwargs):
    with log.open("a", encoding="utf-8") as handle:
        print(url, file=handle)
    article = url.rsplit("/", 1)[-1]
    if article == "two" and (root / "limit").exists():
        response = requests.Response()
        response.status_code = 429
        response.headers["Retry-After"] = "120"
        raise requests.HTTPError(response=response)
    metadata = '<meta property="article:published_time" content="2025-01-06">' if article != "missing" else ""
    if article == "outside":
        metadata = '<meta property="article:published_time" content="2025-01-07">'
    title = "Kabar " + article
    subject = "guru" if article == "unrelated" else "sekolah"
    body = " ".join(f"Kegiatan {subject} {article} mencatat hasil agenda baru nomor {i}." for i in range(12))
    if article == "short":
        body = "Pendek."
    html = metadata + f"<h1>{title}</h1><article><p>{body}</p></article>"
    if interrupt and not checkpoint and article == "missing":
        os._exit(75)
    return SimpleNamespace(url=url, content=html.encode(), text=html)

backfill.fetch_page = fetch
if interrupt and checkpoint:
    committed = 0
    save = backfill.BackfillCheckpoint.save_result
    def save_then_cut(self, signature, status, row, evidence):
        global committed
        save(self, signature, status, row, evidence)
        if status == "accepted":
            committed += 1
            if committed == 2:
                os._exit(75)
    backfill.BackfillCheckpoint.save_result = save_then_cut

backfill.run_backfill(SimpleNamespace(
    topic=root / "topic.yaml", portal=["example.com"], start_date=date(2025, 1, 6), end_date=date(2025, 1, 6),
    no_archive=True, archive_pages=None, archive_query=[], query=[], search_results=root / "seeds.jsonl",
    wayback_only=False, workers=1, output=root / (name + ".jsonl"),
    audit_out=root / (name + ".audit.jsonl") if checkpoint else None, resume=checkpoint,
))
"""


def read_rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def fingerprint(rows):
    pairs = sorted((url_key(row["url"]), content_key(row["content"])) for row in rows)
    return hashlib.sha256(json.dumps(pairs).encode()).hexdigest()


class BackfillAuditTests(TestCase):
    def test_antara_regional_published_dateline_corrects_conflicting_metadata(self):
        day = date(2025, 1, 6)
        html = (
            '<meta itemprop="datePublished" content="2027-01-01T15:00:00+07:00">'
            '<div class="wrap__article-detail-info"><span>'
            '<time itemprop="dateModified">Selasa, 7 Januari 2025 09:34 WIB</time>'
            '<i class="fa fa-clock-o"></i>Senin, 6 Januari 2025 09:34 WIB</span></div>'
        )
        response = SimpleNamespace(content=html.encode(), text=html)
        for host, expected, source in (
            ("sumbar.antaranews.com", day.isoformat(), "antara_regional_dateline"),
            ("www.antaranews.com", "2027-01-01", None),
        ):
            with self.subTest(host=host):
                evidence = {}
                extract_article(response, f"https://{host}/berita/651178/demo", (), ("antaranews.com",), None,
                                day, day, "audit", split_date_status=True, evidence=evidence)
                self.assertEqual(evidence["publish_date"][:10], expected)
                self.assertEqual(evidence["publication_date_source"], source)

    def test_resume_after_process_exit_reuses_completed_pages_and_keeps_corpus(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "topic.yaml").write_text("topic:\n  id: study\n  name: Study\nkeywords: [sekolah]\n", encoding="utf-8")
            urls = [f"https://example.com/news/{name}" for name in ("one", "two", "missing", "outside", "short", "unrelated")]
            (root / "seeds.jsonl").write_text("".join(json.dumps({"url": url, "queries": ["fixture"]}) + "\n"
                                                    for url in urls), encoding="utf-8")

            def run(name, interrupt=False, checkpoint=False):
                completed = subprocess.run([sys.executable, "-c", DRIVER, str(root), name, str(int(interrupt)),
                                            str(int(checkpoint))], capture_output=True, text=True, timeout=40)
                self.assertEqual(completed.returncode, 75 if interrupt else 0, completed.stderr)

            run("clean")
            run("baseline_interrupted", interrupt=True)
            (root / "baseline_interrupted.requests").write_text("", encoding="utf-8")
            run("baseline_interrupted")
            baseline_requests = (root / "baseline_interrupted.requests").read_text(encoding="utf-8").splitlines()
            self.assertEqual(set(baseline_requests).intersection(urls[:2]), set(urls[:2]))
            baseline_report = json.loads((root / "baseline_interrupted.report.json").read_text(encoding="utf-8"))
            self.assertEqual(baseline_report["article_status"], {
                "accepted": 2, "date_missing_or_outside_range": 2, "unrelated_or_no_body": 2,
            })

            run("resumed", interrupt=True, checkpoint=True)
            self.assertFalse((root / "resumed.jsonl").exists())
            (root / "resumed.requests").write_text("", encoding="utf-8")
            run("resumed", checkpoint=True)
            resumed_requests = (root / "resumed.requests").read_text(encoding="utf-8").splitlines()
            self.assertEqual(set(resumed_requests), set(urls[2:]))
            self.assertEqual(fingerprint(read_rows(root / "clean.jsonl")), fingerprint(read_rows(root / "resumed.jsonl")))

            audit = read_rows(root / "resumed.audit.jsonl")
            self.assertEqual([row["status"] for row in audit], [
                "accepted", "accepted", "publication_date_missing", "publication_outside_window", "no_body", "topic_mismatch",
            ])
            self.assertEqual([row["reused"] for row in audit], [True, True, False, False, False, False])
            self.assertTrue(audit[-1]["extracted"])
            self.assertFalse(audit[-1]["in_corpus"])

            limited = root / "limit"
            limited.touch()
            run("rate_limited", checkpoint=True)
            blocked_audit = read_rows(root / "rate_limited.audit.jsonl")
            self.assertEqual(blocked_audit[1]["status"], "fetch_failed")
            self.assertEqual(blocked_audit[1]["attempts"][0]["http_status"], 429)
            limited.unlink()
            request_log = root / "rate_limited.requests"
            request_log.write_text("", encoding="utf-8")
            run("rate_limited", checkpoint=True)
            self.assertEqual(request_log.read_text(encoding="utf-8").splitlines(), [urls[1]])
            self.assertEqual(fingerprint(read_rows(root / "clean.jsonl")), fingerprint(read_rows(root / "rate_limited.jsonl")))
