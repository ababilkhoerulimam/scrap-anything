"""
Doctor Diagnostic Module for scrap-anything.
Mirrors Agent-Reach doctor pattern for zero-side-effect environment health checking.
"""

import importlib
from pathlib import Path
from typing import Dict, Any

from backends.headless_browser import HeadlessBrowserBackend
from backends.jina_reader import JinaReaderBackend
from channels import get_all_channels
from processors.http_client import DEFAULT_PROXIES_FILE, default_http_client

CORE_PACKAGES = [
    ("requests", "requests"),
    ("beautifulsoup4", "bs4"),
    ("pyyaml", "yaml"),
    ("lxml", "lxml"),
]

OPTIONAL_PACKAGES = [
    ("pandas", "pandas"),
    ("pydantic", "pydantic"),
    ("duckdb", "duckdb"),
    ("pyarrow", "pyarrow"),
    ("trafilatura", "trafilatura"),
    ("curl_cffi", "curl_cffi"),
]


def check_packages() -> Dict[str, Any]:
    """Inspects installed Python libraries."""
    res = {}
    for pkg_name, import_name in CORE_PACKAGES:
        try:
            importlib.import_module(import_name)
            res[pkg_name] = {"status": "ok", "message": "Installed"}
        except ImportError:
            res[pkg_name] = {"status": "warn", "message": f"Missing (pip install {pkg_name})"}

    for pkg_name, import_name in OPTIONAL_PACKAGES:
        try:
            importlib.import_module(import_name)
            res[pkg_name] = {"status": "ok", "message": "Installed"}
        except ImportError:
            res[pkg_name] = {"status": "off", "message": f"Optional missing ({pkg_name})"}

    return res


def _proxy_status() -> Dict[str, str]:
    if default_http_client.get_active_proxy():
        return {"status": "ok", "message": "Proxy configured (single or pooled)"}
    try:
        entries = sum(
            1 for line in DEFAULT_PROXIES_FILE.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        )
    except OSError:
        entries = 0
    if entries:
        return {"status": "ok", "message": f"Proxy list present with {entries} entries (loaded by harvest/backfill)"}
    return {"status": "off", "message": "No proxy configured; direct egress"}


def check_anti_bot() -> Dict[str, Any]:
    """Checks the anti-bot escalation backends and proxy availability."""
    browser = HeadlessBrowserBackend.discover_browser()
    if browser:
        chrome = {"status": "ok", "message": f"Native Chromium ready ({Path(browser).name})"}
    else:
        chrome = {
            "status": "warn",
            "message": "No native Chrome/Edge binary detected; JS-only portals depend on Jina Reader",
        }
    jina_status, jina_message = JinaReaderBackend().check()
    return {
        "chrome_edge": chrome,
        "jina_reader": {"status": jina_status, "message": jina_message},
        "proxy": _proxy_status(),
    }


def run_doctor() -> Dict[str, Any]:
    """Runs complete diagnostic check on all channels and dependencies."""
    channel_results = {}
    for ch in get_all_channels():
        try:
            status, message = ch.check()
            channel_results[ch.name] = {
                "name": ch.description,
                "status": status,
                "message": message,
                "active_backend": ch.active_backend,
                "backends": ch.backends,
                "tier": ch.tier,
            }
        except Exception as e:
            channel_results[ch.name] = {
                "name": ch.description,
                "status": "error",
                "message": f"Check failed: {e}",
                "active_backend": None,
                "backends": ch.backends,
                "tier": ch.tier,
            }

    pkg_results = check_packages()

    return {
        "status": "ok",
        "channels": channel_results,
        "packages": pkg_results,
        "anti_bot": check_anti_bot(),
    }


def format_doctor_report(doc: Dict[str, Any]) -> str:
    """Formats diagnostic report as clean text."""
    lines = [
        "scrap-anything - Health Report",
        "Channel Availability:",
    ]
    for ch_name, info in doc.get("channels", {}).items():
        status_sym = "[OK]" if info["status"] == "ok" else "[WARN]"
        lines.append(f"  {status_sym} {info['name']} (Active: {info['active_backend']})")
        lines.append(f"       Details: {info['message']}")

    lines.append("\nDependencies:")
    for pkg, info in doc.get("packages", {}).items():
        status_sym = "[OK]" if info["status"] == "ok" else "[!]"
        lines.append(f"  {status_sym} {pkg}: {info['message']}")

    lines.append("\nAnti-bot Backends:")
    for name, info in doc.get("anti_bot", {}).items():
        status_sym = {"ok": "[OK]", "warn": "[WARN]", "off": "[OFF]"}.get(info.get("status"), "[!]")
        lines.append(f"  {status_sym} {name}: {info.get('message', '')}")

    return "\n".join(lines)


if __name__ == "__main__":
    rep = run_doctor()
    print(format_doctor_report(rep))
