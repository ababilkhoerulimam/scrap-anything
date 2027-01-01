"""Tests for catalog discovery script date arguments and desk scrape client."""

import inspect
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import discover_catalog_portals as dcp


class TestCatalogDiscoveryScript(unittest.TestCase):
    def test_run_catalog_discovery_accepts_date_range_defaults(self):
        sig = inspect.signature(dcp.run_catalog_discovery)
        self.assertEqual(sig.parameters["start_date"].default, "2025-10-19")
        self.assertEqual(sig.parameters["end_date"].default, "2026-10-19")

    def test_cli_parses_date_overrides_and_defaults(self):
        captured = {}

        def fake_run(**kwargs):
            captured.update(kwargs)
            return {"total_discovered": 0, "total_new_queued": 0}

        with patch.object(dcp, "run_catalog_discovery", side_effect=fake_run):
            dcp.main([])
        self.assertEqual(captured["start_date"], "2025-10-19")
        self.assertEqual(captured["end_date"], "2026-10-19")

        captured.clear()
        with patch.object(dcp, "run_catalog_discovery", side_effect=fake_run):
            dcp.main(["--start-date", "2026-01-01", "--end-date", "2026-02-01"])
        self.assertEqual(captured["start_date"], "2026-01-01")
        self.assertEqual(captured["end_date"], "2026-02-01")

    def test_desk_scrape_uses_imported_http_client(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            catalog = root / "catalog.json"
            catalog.write_text(
                json.dumps({
                    "portals": [{
                        "domain": "desk.example",
                        "name": "Desk",
                        "sports_url": "https://desk.example",
                        "has_sports_desk": True,
                    }]
                }),
                encoding="utf-8",
            )

            class UnavailableCurl:
                def is_available(self):
                    return False

            calls = []

            def fake_fetch(url, timeout=10.0):
                calls.append(url)
                return 200, b"<html></html>", {}

            with patch.object(dcp, "configure_proxy", return_value=(0, "")), \
                 patch.object(dcp, "fetch_sitemap_urls", return_value=[]), \
                 patch.object(dcp, "CurlImpersonateBackend", return_value=UnavailableCurl()), \
                 patch.object(dcp.default_http_client, "fetch", side_effect=fake_fetch):
                result = dcp.run_catalog_discovery(
                    catalog_file=str(catalog),
                    fingerprints_file=str(root / "missing_fp.json"),
                    frontier_db=str(root / "frontier.db"),
                    start_date="2026-01-01",
                    end_date="2026-02-01",
                )
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["portal_stats"]["desk"]["failures"], [])
        self.assertEqual(calls, ["https://desk.example"])

    def test_wp_rest_receives_date_arguments(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            catalog = root / "catalog.json"
            catalog.write_text(
                json.dumps({"portals": [{"domain": "wp.example", "name": "WP"}]}),
                encoding="utf-8",
            )
            fingerprints = root / "fingerprints.json"
            fingerprints.write_text(
                json.dumps([{
                    "domain": "wp.example",
                    "has_wp_json": True,
                    "wp_json_endpoint": "https://wp.example/wp-json/wp/v2",
                }]),
                encoding="utf-8",
            )
            captured = {}

            def fake_wp(**kwargs):
                captured.update(kwargs)
                return []

            with patch.object(dcp, "configure_proxy", return_value=(0, "")), \
                 patch.object(dcp, "fetch_sitemap_urls", return_value=[]), \
                 patch.object(dcp, "fetch_wordpress_rest_articles", side_effect=fake_wp):
                dcp.run_catalog_discovery(
                    catalog_file=str(catalog),
                    fingerprints_file=str(fingerprints),
                    frontier_db=str(root / "frontier.db"),
                    start_date="2026-01-01",
                    end_date="2026-02-01",
                )
        self.assertEqual(captured["start_date"], "2026-01-01")
        self.assertEqual(captured["end_date"], "2026-02-01")


if __name__ == "__main__":
    unittest.main()
