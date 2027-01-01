"""Anti-bot escalation ladder, domain policy, session refresh, and doctor checks."""

import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import doctor
from doctor import check_anti_bot, format_doctor_report
from processors import session_store
from processors.crawl_frontier import CrawlFrontier, classify_failure
from processors.domain_policy import DomainCircuitBreaker, DomainPolicy, policy_for
from processors.fetch_pipeline import (
    EscalationBudget,
    domain_session,
    fetch_article,
    reset_domain_sessions,
)
from processors.worker_loop import run_async_worker

ARTICLE_TEXT = "Sepak bola Indonesia berkembang pesat di kancah regional dan internasional. " * 6
ARTICLE_HTML = "<html><body><article><p>" + ARTICLE_TEXT + "</p></article></body></html>"
CHALLENGE_HTML = "<html><head><title>Just a moment...</title></head><body>cf-chl-bypass</body></html>"


class FakeCurl:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    async def fetch_async(self, session, url, proxy=None, cookies=None, user_agent=None):
        self.calls.append({"proxy": proxy, "cookies": cookies, "user_agent": user_agent})
        return self.responses.pop(0)


class FakeChannel:
    def __init__(self, result):
        self.result = result
        self.configs = []

    def extract(self, url, config=None):
        self.configs.append(dict(config or {}))
        return self.result


class FakeHeadless:
    def __init__(self, result):
        self.result = result
        self.calls = 0

    def extract(self, url):
        self.calls += 1
        return self.result


class FakeJina:
    def __init__(self, result):
        self.result = result
        self.calls = 0

    def read_markdown(self, url):
        self.calls += 1
        return self.result


class TestEscalationLadder(unittest.TestCase):
    def _run(self, curl, channel, budget, headless=None, jina=None, breaker=None):
        return asyncio.run(fetch_article(
            session=object(),
            curl_backend=curl,
            channel=channel,
            url="https://news.example.com/a",
            min_content_length=150,
            budget=budget,
            headless_backend=headless,
            jina_backend=jina,
            breaker=breaker or DomainCircuitBreaker(),
        ))

    def test_blocked_response_escalates_to_headless_first(self):
        curl = FakeCurl([(403, "")])
        channel = FakeChannel({"status": "failed", "content": ""})
        headless = FakeHeadless({"status": "success", "content": ARTICLE_TEXT, "backend": "headless_browser"})
        jina = FakeJina({"status": "success", "content": ARTICLE_TEXT, "backend": "jina_reader"})
        budget = EscalationBudget(max_headless=2, max_jina=2)
        res = self._run(curl, channel, budget, headless=headless, jina=jina)
        self.assertEqual(res.backend, "headless_browser")
        self.assertEqual(headless.calls, 1)
        self.assertEqual(jina.calls, 0)
        self.assertEqual(channel.configs, [])
        self.assertEqual(budget.remaining("headless"), 1)
        self.assertEqual(budget.remaining("jina"), 2)

    def test_headless_failure_falls_to_jina(self):
        curl = FakeCurl([(403, "")])
        channel = FakeChannel({"status": "failed", "content": ""})
        headless = FakeHeadless({"status": "failed", "content": ""})
        jina = FakeJina({"status": "success", "content": ARTICLE_TEXT, "backend": "jina_reader"})
        budget = EscalationBudget(max_headless=1, max_jina=1)
        res = self._run(curl, channel, budget, headless=headless, jina=jina)
        self.assertEqual(res.backend, "jina_reader")
        self.assertEqual(headless.calls, 1)
        self.assertEqual(jina.calls, 1)

    def test_exhausted_budget_skips_expensive_rungs(self):
        curl = FakeCurl([(403, "")])
        channel = FakeChannel({"status": "success", "content": ARTICLE_TEXT, "backend": "direct_http"})
        headless = FakeHeadless({"status": "success", "content": ARTICLE_TEXT})
        jina = FakeJina({"status": "success", "content": ARTICLE_TEXT})
        res = self._run(curl, channel, EscalationBudget(0, 0), headless=headless, jina=jina)
        self.assertEqual(res.backend, "direct_http")
        self.assertEqual(headless.calls, 0)
        self.assertEqual(jina.calls, 0)
        self.assertEqual(channel.configs[0]["order"], ["direct_http"])

    def test_budget_cap_applies_across_calls(self):
        budget = EscalationBudget(max_headless=1, max_jina=0)
        headless = FakeHeadless({"status": "success", "content": ARTICLE_TEXT})
        first = self._run(
            FakeCurl([(403, "")]),
            FakeChannel({"status": "failed", "content": ""}),
            budget,
            headless=headless,
        )
        second = self._run(
            FakeCurl([(403, "")]),
            FakeChannel({"status": "success", "content": ARTICLE_TEXT, "backend": "direct_http"}),
            budget,
            headless=headless,
        )
        self.assertEqual(first.backend, "headless_browser")
        self.assertEqual(second.backend, "direct_http")
        self.assertEqual(headless.calls, 1)

    def test_headless_listing_page_is_rejected(self):
        listing_text = "\n".join(f"Headline pendek berita nomor {n}" for n in range(1, 10))
        listing_html = "<html><body>" + "".join(
            f"<div>Headline pendek berita nomor {n}</div>" for n in range(1, 10)
        ) + "</body></html>"
        curl = FakeCurl([(403, "")])
        channel = FakeChannel({"status": "failed", "content": ""})
        headless = FakeHeadless({
            "status": "success",
            "content": listing_text,
            "backend": "headless_browser",
            "html": listing_html,
        })
        res = self._run(curl, channel, EscalationBudget(2, 2), headless=headless)
        self.assertIsNone(res.content)
        self.assertEqual(res.label, "listing_page")

    def test_headless_normal_article_still_passes(self):
        html = "<html><body><p>" + ARTICLE_TEXT + "</p></body></html>"
        curl = FakeCurl([(403, "")])
        channel = FakeChannel({"status": "failed", "content": ""})
        headless = FakeHeadless({
            "status": "success",
            "content": ARTICLE_TEXT,
            "backend": "headless_browser",
            "html": html,
        })
        res = self._run(curl, channel, EscalationBudget(2, 2), headless=headless)
        self.assertIsNone(res.reason)
        self.assertEqual(res.backend, "headless_browser")

    def test_short_page_does_not_trigger_escalation(self):
        curl = FakeCurl([(200, "<html><body><p>pendek</p></body></html>")])
        channel = FakeChannel({"status": "success", "content": ARTICLE_TEXT, "backend": "direct_http"})
        headless = FakeHeadless({"status": "success", "content": ARTICLE_TEXT})
        jina = FakeJina({"status": "success", "content": ARTICLE_TEXT})
        res = self._run(curl, channel, EscalationBudget(5, 5), headless=headless, jina=jina)
        self.assertEqual(res.backend, "direct_http")
        self.assertEqual(headless.calls, 0)
        self.assertEqual(jina.calls, 0)
        self.assertNotIn("order", channel.configs[0])

    def test_blocked_failure_reports_status_reason(self):
        channel = FakeChannel({"status": "failed", "content": ""})
        res = self._run(FakeCurl([(403, "")]), channel, EscalationBudget(0, 0))
        self.assertEqual(res.reason, "HTTP 403 Blocked")
        res = self._run(FakeCurl([(0, "")]), FakeChannel({"status": "failed", "content": ""}), EscalationBudget(0, 0))
        self.assertEqual(res.reason, "HTTP 0 Timeout or network error")
        res = self._run(FakeCurl([(200, CHALLENGE_HTML)]), FakeChannel({"status": "failed", "content": ""}), EscalationBudget(0, 0))
        self.assertEqual(res.reason, "Anti-bot challenge (HTTP 200)")

    def test_fetch_article_records_blocked_and_success_in_breaker(self):
        breaker = DomainCircuitBreaker()
        for _ in range(3):
            res = self._run(
                FakeCurl([(403, "")]),
                FakeChannel({"status": "failed", "content": ""}),
                EscalationBudget(0, 0),
                breaker=breaker,
            )
            self.assertEqual(res.reason, "HTTP 403 Blocked")
        self.assertTrue(breaker.is_throttled("news.example.com"))
        res = self._run(FakeCurl([(200, ARTICLE_HTML)]), FakeChannel({"status": "failed", "content": ""}), None, breaker=breaker)
        self.assertIsNone(res.reason)
        self.assertFalse(breaker.is_throttled("news.example.com"))


class TestDomainPolicy(unittest.TestCase):
    def test_slow_domains_get_capped_policy(self):
        slow = policy_for("fajar.co.id")
        self.assertEqual(slow.concurrency, 2)
        self.assertEqual(slow.delay, 0.08)
        self.assertEqual(policy_for("sub.fajar.co.id").concurrency, 2)
        normal = policy_for("detik.com")
        self.assertEqual(normal.concurrency, 0)
        self.assertEqual(normal.delay, 0.0)

    def test_breaker_trips_after_threshold_and_backs_off(self):
        now = [100.0]
        breaker = DomainCircuitBreaker(clock=lambda: now[0])
        policy = DomainPolicy(cooldown=30.0, blocked_threshold=2)
        self.assertFalse(breaker.record_blocked("x.example.com", policy))
        self.assertFalse(breaker.is_throttled("x.example.com"))
        self.assertTrue(breaker.record_blocked("x.example.com", policy))
        self.assertTrue(breaker.is_throttled("x.example.com"))
        throttled = breaker.effective_policy("x.example.com")
        self.assertEqual(throttled.concurrency, 1)
        self.assertEqual(throttled.delay, 1.0)

        now[0] += 31
        self.assertFalse(breaker.is_throttled("x.example.com"))
        normal = breaker.effective_policy("x.example.com")
        self.assertEqual(normal.concurrency, 0)
        self.assertEqual(normal.delay, 0.0)

    def test_second_trip_doubles_backoff_and_success_resets(self):
        now = [100.0]
        breaker = DomainCircuitBreaker(clock=lambda: now[0])
        policy = DomainPolicy(cooldown=10.0, blocked_threshold=1)
        breaker.record_blocked("x.example.com", policy)
        self.assertEqual(breaker.effective_policy("x.example.com").delay, 1.0)
        now[0] += 11
        breaker.record_blocked("x.example.com", policy)
        self.assertEqual(breaker.effective_policy("x.example.com").delay, 2.0)
        breaker.record_success("x.example.com")
        self.assertFalse(breaker.is_throttled("x.example.com"))
        breaker.record_blocked("x.example.com", policy)
        self.assertEqual(breaker.effective_policy("x.example.com").delay, 1.0)

    def test_classify_failure_buckets(self):
        self.assertEqual(classify_failure("HTTP 403 Blocked"), "403")
        self.assertEqual(classify_failure("Anti-bot challenge (HTTP 403)"), "403")
        self.assertEqual(classify_failure("HTTP 0 Timeout or network error"), "timeout")
        self.assertEqual(classify_failure("Content length below minimum threshold"), "short")
        self.assertEqual(classify_failure("Content shape rejected"), "shape")
        self.assertEqual(classify_failure("Listing page URL"), "listing")
        self.assertEqual(classify_failure("HTTP 404 Not Found"), "404")
        self.assertEqual(classify_failure("Empty response body"), "empty")
        self.assertEqual(classify_failure("weird"), "other")
        self.assertEqual(classify_failure(""), "unknown")


class TestFrontierFailureReasons(unittest.TestCase):
    def test_summary_breaks_failures_down_per_portal(self):
        with tempfile.TemporaryDirectory() as tmp:
            frontier = CrawlFrontier(str(Path(tmp) / "frontier.db"))
            frontier.add_candidates(
                [{"url": f"https://detik.com/{i}"} for i in range(4)],
                portal="detik",
            )
            frontier.mark_failed("https://detik.com/0", "HTTP 403 Blocked")
            frontier.mark_failed("https://detik.com/1", "HTTP 0 Timeout or network error")
            frontier.mark_failed("https://detik.com/2", "Content length below minimum threshold")
            frontier.mark_failed("https://detik.com/3", "Content shape rejected")
            summary = frontier.get_frontier_summary()
        self.assertEqual(
            summary["failure_reasons"]["detik"],
            {"403": 1, "timeout": 1, "short": 1, "shape": 1},
        )
        self.assertEqual(summary["totals"]["failed"], 4)


class FakeFrontier:
    def __init__(self, items):
        self.pending = list(items)
        self.completed = []
        self.failed = []

    def claim_pending_batch(self, limit=50, portal=None):
        batch = self.pending[:limit]
        self.pending = self.pending[limit:]
        return batch

    def mark_completed(self, url, immediate=False):
        self.completed.append(url)

    def mark_failed(self, url, error="", immediate=False):
        self.failed.append((url, error))

    def flush(self):
        pass


class TestWorkerLoopPolicy(unittest.TestCase):
    def test_tripped_domain_runs_single_flight(self):
        with tempfile.TemporaryDirectory() as tmp:
            frontier = FakeFrontier([{"url": f"https://blocked.example.com/{i}"} for i in range(4)])
            breaker = DomainCircuitBreaker()
            breaker.record_blocked("blocked.example.com", DomainPolicy(cooldown=60.0, blocked_threshold=1))
            state = {"active": 0, "max": 0}

            async def process_item(item, sink):
                state["active"] += 1
                state["max"] = max(state["max"], state["active"])
                await asyncio.sleep(0.01)
                state["active"] -= 1

            asyncio.run(run_async_worker(
                worker_id=0,
                frontier=frontier,
                output_part_file=str(Path(tmp) / "part0.jsonl"),
                process_item=process_item,
                concurrency=4,
                limit_per_worker=10,
                label="[Core-0]",
                interleave=False,
                breaker=breaker,
            ))
        self.assertEqual(state["max"], 1)


class TestSessionRefresh(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = patch.object(session_store, "DEFAULT_SESSION_DIR", Path(self.tmp.name))
        patcher.start()
        self.addCleanup(patcher.stop)
        reset_domain_sessions()
        self.addCleanup(reset_domain_sessions)

    def test_domain_session_reloads_when_file_changes(self):
        session_store.save("news.example.com", {"cf_clearance": "old"}, user_agent="ua-old")
        self.assertEqual(domain_session("news.example.com"), ({"cf_clearance": "old"}, "ua-old"))

        session_store.save("news.example.com", {"cf_clearance": "new"}, user_agent="ua-new")
        path = session_store.session_path("news.example.com")
        bumped = path.stat().st_mtime_ns + 1_000_000_000
        os.utime(path, ns=(bumped, bumped))
        self.assertEqual(domain_session("news.example.com"), ({"cf_clearance": "new"}, "ua-new"))

    def test_unchanged_session_is_cached(self):
        session_store.save("cached.example.com", {"a": "b"})
        with patch.object(session_store, "load", wraps=session_store.load) as load:
            domain_session("cached.example.com")
            domain_session("cached.example.com")
        self.assertEqual(load.call_count, 1)

    def test_refresh_from_firefox_writes_store(self):
        found = {"www.example.com": {"cf_clearance": "tok", "session": "s"}}
        with patch("backends.firefox_cookies.extract_cookies", return_value=found):
            saved = session_store.refresh_from_firefox("example.com", user_agent="ua")
        self.assertEqual(saved, 2)
        self.assertEqual(session_store.load("example.com"), {"cf_clearance": "tok", "session": "s"})
        self.assertEqual(session_store.load_user_agent("example.com"), "ua")
        self.assertEqual(domain_session("example.com"), ({"cf_clearance": "tok", "session": "s"}, "ua"))

    def test_refresh_from_firefox_returns_zero_without_cookies(self):
        with patch("backends.firefox_cookies.extract_cookies", return_value={}):
            self.assertEqual(session_store.refresh_from_firefox("example.com"), 0)


class TestDoctorAntiBot(unittest.TestCase):
    def test_anti_bot_checks_report_available_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            proxies = Path(tmp) / "proxies.txt"
            proxies.write_text("# comment\nhttp://10.0.0.1:8080\n", encoding="utf-8")
            with patch.object(doctor.HeadlessBrowserBackend, "discover_browser", return_value=r"C:\Chrome\chrome.exe"), \
                 patch.object(doctor.JinaReaderBackend, "check", return_value=("ok", "Jina Reader operational")), \
                 patch.object(doctor.default_http_client, "get_active_proxy", return_value=None), \
                 patch.object(doctor, "DEFAULT_PROXIES_FILE", proxies):
                checks = check_anti_bot()
        self.assertEqual(checks["chrome_edge"]["status"], "ok")
        self.assertIn("chrome.exe", checks["chrome_edge"]["message"])
        self.assertEqual(checks["jina_reader"]["status"], "ok")
        self.assertEqual(checks["proxy"]["status"], "ok")
        self.assertIn("1 entries", checks["proxy"]["message"])

    def test_proxy_check_never_exposes_credentials(self):
        with patch.object(doctor.HeadlessBrowserBackend, "discover_browser", return_value=None), \
             patch.object(doctor.JinaReaderBackend, "check", return_value=("ok", "ok")), \
             patch.object(doctor.default_http_client, "get_active_proxy", return_value="http://user:secret@10.0.0.1:8080"):
            checks = check_anti_bot()
        self.assertEqual(checks["proxy"]["status"], "ok")
        self.assertNotIn("secret", checks["proxy"]["message"])
        self.assertNotIn("user", checks["proxy"]["message"])

    def test_missing_tools_are_reported_as_degraded(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing-proxies.txt"
            with patch.object(doctor.HeadlessBrowserBackend, "discover_browser", return_value=None), \
                 patch.object(doctor.JinaReaderBackend, "check", return_value=("warn", "Jina Reader unreachable")), \
                 patch.object(doctor.default_http_client, "get_active_proxy", return_value=None), \
                 patch.object(doctor, "DEFAULT_PROXIES_FILE", missing):
                checks = check_anti_bot()
        self.assertEqual(checks["chrome_edge"]["status"], "warn")
        self.assertEqual(checks["jina_reader"]["status"], "warn")
        self.assertEqual(checks["proxy"]["status"], "off")

    def test_run_doctor_includes_anti_bot_section(self):
        with patch.object(doctor, "get_all_channels", return_value=[]), \
             patch.object(doctor, "check_anti_bot", return_value={
                 "chrome_edge": {"status": "ok", "message": "Native Chromium ready (chrome.exe)"},
                 "jina_reader": {"status": "off", "message": "Jina off"},
                 "proxy": {"status": "warn", "message": "No proxy"},
             }):
            report = doctor.run_doctor()
            text = format_doctor_report(report)
        self.assertIn("anti_bot", report)
        self.assertIn("Anti-bot Backends:", text)
        self.assertIn("[OK] chrome_edge", text)
        self.assertIn("[OFF] jina_reader", text)


if __name__ == "__main__":
    unittest.main()
