import unittest
import tempfile
import shutil
from pathlib import Path
import yaml
from pydantic import ValidationError

from processors.topic_config import PortalEntry, TopicConfig, load_topic_config
from processors.portal_catalog import (
    PortalCatalogRegistry,
    resolve_topic_portals,
    CATALOG_PRESETS,
)
from scripts.topic_harvester import generate_topic_template, validate_topic


class TestTopicConfig(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_portal_entry_normalizes_domain(self):
        """Verifies the domain validator strips scheme, path, port, and casing."""
        entry = PortalEntry(domain=" HTTPS://WWW.Kompas.com:443/bola ")
        self.assertEqual(entry.domain, "www.kompas.com")

    def test_topic_config_minimal_valid(self):
        raw = {
            "topic": {
                "id": "sports_test",
                "name": "Indonesian Sports Intelligence",
            },
            "keywords": ["timnas indonesia", "shinne tae-yong", "pssi"],
        }
        cfg = TopicConfig.model_validate(raw)
        self.assertEqual(cfg.topic.id, "sports_test")
        self.assertEqual(len(cfg.get_keywords()), 3)
        self.assertIn("timnas indonesia", cfg.get_keywords())

    def test_topic_config_nested_taxonomy_flattening(self):
        raw = {
            "topic": {"id": "karhutla", "name": "Forest Fire Intelligence"},
            "keywords": {
                "events": ["kebakaran hutan", "titik api", "hotspot"],
                "operations": ["water bombing", "manggala agni"],
                "regions": ["riau", "jambi"],
            },
        }
        cfg = TopicConfig.model_validate(raw)
        keywords = cfg.get_keywords()
        self.assertEqual(len(keywords), 7)
        self.assertIn("water bombing", keywords)
        self.assertIn("manggala agni", keywords)
        self.assertIn("riau", keywords)

    def test_topic_config_missing_required_fields(self):
        raw = {"keywords": ["foo", "bar"]}
        with self.assertRaises(ValidationError):
            TopicConfig.model_validate(raw)

    def test_load_topic_config_from_file(self):
        file_path = self.tmp_dir / "test_topic.yaml"
        data = {
            "topic": {
                "id": "file_test",
                "name": "File Test Topic",
            },
            "keywords": ["term1", "term2"],
            "portals": {
                "presets": ["national_wire"],
                "include": ["custom.co.id"],
            },
        }
        with open(file_path, "w", encoding="utf-8") as f:
            yaml.dump(data, f)

        cfg = load_topic_config(str(file_path))
        self.assertEqual(cfg.topic.id, "file_test")
        self.assertIn("national_wire", cfg.portals.presets)


class TestPortalCatalogResolver(unittest.TestCase):
    def setUp(self):
        self.catalog = PortalCatalogRegistry()

    def test_catalog_presets_defined(self):
        self.assertIn("national_wire", CATALOG_PRESETS)
        self.assertIn("regional_epicenters", CATALOG_PRESETS)
        self.assertIn("investigative_environment", CATALOG_PRESETS)
        self.assertIn("all_66_catalog", CATALOG_PRESETS)
        self.assertGreater(len(CATALOG_PRESETS["all_66_catalog"]), 30)
        self.assertIn("expanded_catalog", CATALOG_PRESETS)
        self.assertEqual(len(CATALOG_PRESETS["expanded_catalog"]), 118)
        self.assertEqual(len(set(CATALOG_PRESETS["expanded_catalog"])), 118)

    def test_expanded_catalog_resolves_new_portals(self):
        raw = {
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["demo"],
            "portals": {"presets": ["expanded_catalog"]},
        }
        cfg = TopicConfig(**raw)
        portals = resolve_topic_portals(cfg, self.catalog)
        domains = {p.domain for p in portals}
        self.assertEqual(len(domains), 118)
        self.assertIn("bloombergtechnoz.com", domains)
        self.assertIn("nu.or.id", domains)
        self.assertIn("radarbali.jawapos.com", domains)

    def test_resolve_topic_portals_preset_and_exclude(self):
        raw = {
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["demo"],
            "portals": {
                "presets": ["national_wire"],
                "exclude": ["antaranews.com"],
            },
        }
        cfg = TopicConfig.model_validate(raw)
        resolved = resolve_topic_portals(cfg, catalog=self.catalog)

        domains = [p.domain for p in resolved]
        self.assertNotIn("antaranews.com", domains)
        self.assertTrue(any("kompas.com" in d or "detik.com" in d for d in domains))

    def test_resolve_topic_portals_fingerprint_auto_routing(self):
        raw = {
            "topic": {"id": "env", "name": "Environment"},
            "keywords": ["forest"],
            "portals": {
                "include": ["mongabay.co.id", "kaltengpos.co"],
            },
        }
        cfg = TopicConfig.model_validate(raw)
        resolved = resolve_topic_portals(cfg, catalog=self.catalog)

        by_domain = {p.domain: p for p in resolved}
        self.assertIn("mongabay.co.id", by_domain)
        # mongabay.co.id uses sitemap
        self.assertTrue(by_domain["mongabay.co.id"].sitemap_url is not None)


class TestTopicScaffolding(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_generate_topic_template(self):
        out_file = self.tmp_dir / "custom_test.yaml"
        generated_path = generate_topic_template("custom_test", str(out_file))
        self.assertTrue(generated_path.exists())

        cfg = load_topic_config(str(generated_path))
        self.assertEqual(cfg.topic.id, "custom_test")
        self.assertGreater(len(cfg.get_keywords()), 0)

    def test_validate_built_in_topics(self):
        for topic_id in ["ikn", "karhutla"]:
            diag = validate_topic(topic_id)
            self.assertTrue(diag["valid"], f"Topic {topic_id} failed validation: {diag.get('error')}")
            self.assertGreater(diag["total_keywords"], 0)
            self.assertGreater(diag["resolved_portals_count"], 0)


class TestDiscoveryConfig(unittest.TestCase):
    def test_defaults(self):
        cfg = TopicConfig.model_validate({"topic": {"id": "demo", "name": "Demo"}, "keywords": ["x"]})
        d = cfg.discovery
        self.assertEqual(d.max_sitemaps, 40)
        self.assertEqual(d.max_urls_per_portal, 5000)
        self.assertEqual(d.sources, ["sitemap", "wordpress_rest"])
        self.assertEqual(d.tag_slugs, [])

    def test_explicit_window_wins_over_days(self):
        from processors.topic_config import DiscoveryConfig
        d = DiscoveryConfig.model_validate({"days": 5, "window_start": "2025-12-26", "window_end": "2026-12-26"})
        self.assertEqual(d.resolve_window(365), ("2025-12-26", "2026-12-26"))

    def test_days_fallback_and_config_days(self):
        from processors.topic_config import DiscoveryConfig
        d = DiscoveryConfig.model_validate({"days": 10, "window_end": "2026-03-01"})
        self.assertEqual(d.resolve_window(365), ("2026-02-19", "2026-03-01"))
        d2 = DiscoveryConfig.model_validate({"window_end": "2026-03-01"})
        self.assertEqual(d2.resolve_window(30), ("2026-01-30", "2026-03-01"))

    def test_rejects_inverted_window_and_unknown_source(self):
        from processors.topic_config import DiscoveryConfig
        with self.assertRaises(ValidationError):
            DiscoveryConfig.model_validate({"window_start": "2026-02-01", "window_end": "2026-01-01"})
        with self.assertRaises(ValidationError):
            DiscoveryConfig.model_validate({"sources": ["sitemap", "magic"]})
        with self.assertRaises(ValidationError):
            DiscoveryConfig.model_validate({"sources": []})

    def test_discover_passes_budgets_and_window(self):
        from unittest.mock import patch
        from scripts import topic_harvester
        from processors.portal_catalog import ResolvedPortal

        cfg = TopicConfig.model_validate({
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "discovery": {
                "window_start": "2025-12-26",
                "window_end": "2026-12-26",
                "max_sitemaps": 7,
                "max_urls_per_portal": 123,
            },
        })
        portals = [
            ResolvedPortal(domain="sm.example.com", name="SM", adapter="sitemap", sitemap_url="https://sm.example.com/sitemap.xml"),
            ResolvedPortal(domain="wp.example.com", name="WP", adapter="wordpress_rest", wp_api_base="https://wp.example.com/wp-json/wp/v2"),
        ]

        class FakeFrontier:
            def __init__(self):
                self.items = []

            def add_candidates(self, items, portal):
                self.items.extend(items)
                return len(items)

        captured = {}

        def fake_sitemap(url, **kwargs):
            captured["sitemap"] = (url, kwargs)
            return []

        def fake_wp(**kwargs):
            captured["wp"] = kwargs
            return []

        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "probe_wp_rest", return_value=False), \
             patch.object(topic_harvester, "fetch_sitemap_urls", fake_sitemap), \
             patch.object(topic_harvester, "fetch_wordpress_rest_search", fake_wp):
            topic_harvester.discover_topic_articles(cfg, FakeFrontier(), days=365)
        self.assertEqual(captured["sitemap"][1]["max_sitemaps"], 7)
        self.assertEqual(captured["sitemap"][1]["max_urls"], 123)
        self.assertEqual(captured["sitemap"][1]["window_start"], "2025-12-26")
        self.assertEqual(captured["sitemap"][1]["window_end"], "2026-12-26")
        self.assertEqual(captured["wp"]["start_date"], "2025-12-26")
        self.assertEqual(captured["wp"]["end_date"], "2026-12-26")
        self.assertEqual(captured["wp"]["max_articles"], 123)
        self.assertEqual(captured["wp"]["search_terms"], ["amran"])

    def test_disabled_source_is_skipped(self):
        from unittest.mock import patch
        from scripts import topic_harvester
        from processors.portal_catalog import ResolvedPortal

        cfg = TopicConfig.model_validate({
            "topic": {"id": "demo", "name": "Demo"},
            "keywords": ["amran"],
            "discovery": {"sources": ["sitemap"]},
        })
        portals = [ResolvedPortal(domain="wp.example.com", name="WP", adapter="wordpress_rest")]

        class FakeFrontier:
            def add_candidates(self, items, portal):
                return len(items)

        with patch.object(topic_harvester, "resolve_topic_portals", return_value=portals), \
             patch.object(topic_harvester, "fetch_sitemap_urls", return_value=[]), \
             patch.object(topic_harvester, "fetch_wordpress_rest_search", side_effect=AssertionError("should be skipped")):
            queued = topic_harvester.discover_topic_articles(cfg, FakeFrontier(), days=30)
        self.assertEqual(queued, 0)


class TestHarvestWorkerWiring(unittest.TestCase):
    def test_domain_policy_reaches_worker_loop(self):
        import asyncio
        from unittest.mock import patch
        from processors.domain_policy import DomainCircuitBreaker, policy_for
        from scripts import topic_harvester

        captured = {}

        async def fake_worker(**kwargs):
            captured.update(kwargs)
            return 0

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "run_async_worker", fake_worker):
                asyncio.run(topic_harvester._async_crawl_worker_loop(
                    worker_id=0,
                    topic_id="demo",
                    output_part_file=str(Path(tmp) / "part0.jsonl"),
                    db_path=str(Path(tmp) / "frontier.db"),
                    concurrency=2,
                    limit_per_worker=5,
                ))
        self.assertIsInstance(captured.get("breaker"), DomainCircuitBreaker)
        self.assertEqual(policy_for("fajar.co.id").concurrency, 2)
        self.assertEqual(policy_for("fajar.co.id").delay, 0.08)

    def test_resume_resets_in_progress_before_workers_start(self):
        import asyncio
        from unittest.mock import patch
        from scripts import topic_harvester

        class FakeFrontier:
            def __init__(self, db_path):
                self.db_path = db_path
                self.reset_calls = 0
                self.closed = False

            def reset_in_progress(self):
                self.reset_calls += 1
                return 7

            def flush(self):
                pass

            def close(self):
                self.closed = True

        created = {}

        def make_frontier(db_path):
            created["frontier"] = FakeFrontier(db_path)
            return created["frontier"]

        async def fake_loop(**kwargs):
            created["loop_kwargs"] = kwargs
            return 0

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(topic_harvester, "CrawlFrontier", make_frontier), \
                 patch.object(topic_harvester, "_async_crawl_worker_loop", fake_loop):
                topic_harvester.harvest_topic(
                    topic_name="ikn", days=30, cores=1, concurrency=2,
                    resume=True, output_override=str(Path(tmp) / "out.jsonl"),
                )
        self.assertEqual(created["frontier"].reset_calls, 1)
        self.assertTrue(created["frontier"].closed)
        self.assertTrue(created["loop_kwargs"].get("window_start"))
        self.assertTrue(created["loop_kwargs"].get("window_end"))

    def test_topic_harvest_has_no_dead_workers_parameter(self):
        import inspect
        from scripts import topic_harvester
        self.assertNotIn("workers", inspect.signature(topic_harvester.harvest_topic).parameters)


if __name__ == "__main__":
    unittest.main()
