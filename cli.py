"""
Command Line Interface for scrap-anything.
Usage:
    python cli.py doctor
    python cli.py search --query "Dewa United" --sport football --limit 5
    python cli.py extract --url "https://www.antaranews.com/..."
"""

import argparse
from datetime import date
import json
from pathlib import Path
import sys

from doctor import run_doctor, format_doctor_report
from channels import get_channel
from processors.google_news import DEFAULT_RSS_CACHE


LEGACY_COMMANDS = {
    "harvest": "topic harvest --topic sports",
    "export": "topic export --topic <topic_id>",
    "dapt-corpus": "topic dapt --topic <topic_id>",
    "backfill": None,
}


def warn_legacy(command: str) -> None:
    """Announces that a pre-topic-engine subcommand is on the removal path."""
    if command not in LEGACY_COMMANDS:
        return
    replacement = LEGACY_COMMANDS[command]
    if replacement:
        print(f"[!] '{command}' is deprecated and will be removed. Use '{replacement}' instead.")
    else:
        print(f"[!] '{command}' is deprecated and will be removed; the topic engine does not cover it yet.")


def main():
    parser = argparse.ArgumentParser(description="scrap-anything: topic-agnostic news and social discourse harvester")
    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    doc_parser = subparsers.add_parser("doctor", help="Run health check on channels & dependencies")
    doc_parser.add_argument("--json", action="store_true", help="Output machine-readable JSON")

    search_parser = subparsers.add_parser("search", help="Search sports articles across channels")
    search_parser.add_argument("--query", "-q", required=True, help="Search keyword")
    search_parser.add_argument("--sport", "-s", default="football", choices=["football", "basketball", "badminton", "volleyball"])
    search_parser.add_argument("--limit", "-l", type=int, default=10, help="Max results")
    search_parser.add_argument("--channel", "-c", default="portal_news", help="Channel identifier")

    extract_parser = subparsers.add_parser("extract", help="Extract cleaned content from URL")
    extract_parser.add_argument("--url", "-u", required=True, help="Target article URL")
    extract_parser.add_argument("--channel", "-c", default="portal_news", help="Channel identifier")

    subparsers.add_parser("sync-firefox-twitter", help="Auto-extract Twitter session from local Firefox profile")

    domain_session_parser = subparsers.add_parser(
        "sync-firefox-session",
        help="Capture browser cookies for any domain into config/sessions",
    )
    domain_session_parser.add_argument(
        "--domain", "-d", nargs="+", required=True, help="Domain(s) to capture, e.g. youtube.com"
    )
    domain_session_parser.add_argument(
        "--names", "-n", nargs="+", default=None, help="Restrict to these cookie names"
    )
    domain_session_parser.add_argument(
        "--user-agent",
        default=None,
        help="User-Agent to store with the cookies (default: Chrome 124, matching curl_cffi)",
    )

    session_parser = subparsers.add_parser("set-twitter-session", help="Manually save Twitter auth_token and ct0 tokens")
    session_parser.add_argument("--auth-token", required=True, help="Twitter auth_token cookie")
    session_parser.add_argument("--ct0", required=True, help="Twitter ct0 CSRF cookie")

    harvest_parser = subparsers.add_parser("harvest", help="Run local sports harvest cycle across all channels")
    harvest_parser.add_argument("--limit", "-l", type=int, default=5, help="Items per target/keyword")
    harvest_parser.add_argument("--workers", "-w", type=int, default=5, help="Concurrent worker threads (default: 5)")
    harvest_parser.add_argument("--no-news", action="store_true", help="Skip news portal harvesting")
    harvest_parser.add_argument("--no-youtube", action="store_true", help="Skip YouTube harvesting")
    harvest_parser.add_argument("--no-twitter", action="store_true", help="Skip Twitter/X harvesting")
    harvest_parser.add_argument("--proxy", default=None, help="Direct HTTP proxy endpoint (e.g. http://user:pass@ip:port)")
    harvest_parser.add_argument("--proxies-file", default=None, help="Path to text file containing rotating proxy list")

    export_parser = subparsers.add_parser("export", help="Export raw JSONL data into high-performance SQLite, DuckDB, or Parquet datasets")
    export_parser.add_argument("--format", "-f", default="sqlite", choices=["sqlite", "duckdb", "parquet"], help="Analytical output format (default: sqlite)")
    export_parser.add_argument("--output", "-o", default=None, help="Output file/directory path")
    export_parser.add_argument("--raw-dir", default="data/raw", help="Base raw data directory (default: data/raw)")
    export_parser.add_argument("--channels", "-c", nargs="+", choices=["news", "youtube", "twitter"], default=None, help="Channels to export (default: all)")

    backup_parser = subparsers.add_parser("backup", help="Create gzip compressed archive of datasets and sync to cloud storage")
    backup_parser.add_argument("--output-dir", "-o", default="data/backups", help="Destination backup directory (default: data/backups)")
    backup_parser.add_argument("--upload-url", "-u", default=None, help="Presigned S3/R2 PUT URL for automated cloud cold-storage sync")

    backfill_parser = subparsers.add_parser("backfill", help="Harvest historical football articles via XML sitemaps and archives")
    backfill_parser.add_argument(
        "--portal", "-p",
        choices=[
            "detik", "kompas", "sindonews", "okezone", "suara", "republika", "antara",
            "bolasport", "bolanet", "tribun", "jawapos", "skor",
            "beritajatim", "balipost", "fajar", "bantennews", "niaga_asia", "all"
        ],
        default=None,
        help="Target portal (default: all configured portals)"
    )
    backfill_parser.add_argument("--sitemap", "-s", default=None, help="Direct XML sitemap URL to parse")
    backfill_parser.add_argument("--days", "-d", type=int, default=None, help="Past days to crawl (e.g. 365 for 1 year, 7 for weekly)")
    backfill_parser.add_argument("--start-date", default=None, help="Archive start date (YYYY-MM-DD)")
    backfill_parser.add_argument("--end-date", default=None, help="Archive end date (YYYY-MM-DD)")
    backfill_parser.add_argument("--mode", "-m", choices=["sitemap", "archive", "both"], default="both", help="Harvesting mode (default: both)")
    backfill_parser.add_argument("--resume", "-r", action="store_true", help="Resume pending crawl queue from frontier database")
    backfill_parser.add_argument("--stats", action="store_true", help="Display crawl frontier progress statistics")
    backfill_parser.add_argument("--limit", "-l", type=int, default=100, help="Maximum articles to harvest")
    backfill_parser.add_argument("--workers", "-w", type=int, default=5, help="Concurrent extraction threads (default: 5)")
    backfill_parser.add_argument("--cores", "-c", type=int, default=2, help="CPU cores allocated for parallel process execution (default: 2)")
    backfill_parser.add_argument("--output", "-o", default="data/raw/news/football.jsonl", help="Output JSONL file (default: data/raw/news/football.jsonl)")
    backfill_parser.add_argument("--proxy", default=None, help="Direct HTTP proxy endpoint (e.g. http://user:pass@ip:port)")
    backfill_parser.add_argument("--proxies-file", default=None, help="Path to text file containing rotating proxy list")

    dapt_parser = subparsers.add_parser("dapt-corpus", help="Prepare clean text corpus from raw articles for NusaBERT DAPT MLM")
    dapt_parser.add_argument("--input", "-i", default="data/raw/news/football.jsonl", help="Input raw JSONL file")
    dapt_parser.add_argument("--output", "-o", default="data/processed/nusabert_football_dapt.txt", help="Output corpus .txt path")
    dapt_parser.add_argument("--min-words", "-w", type=int, default=50, help="Minimum words per article (default: 50)")
    dapt_parser.add_argument("--format", "-f", choices=["line", "document"], default="line", help="Layout format: 'line' or 'document' (default: line)")

    topic_parser = subparsers.add_parser("topic", help="scrap-anything topic operations")
    topic_subparsers = topic_parser.add_subparsers(dest="topic_action", help="Topic actions")

    t_init = topic_subparsers.add_parser("init", help="Generate starter topic configuration template")
    t_init.add_argument("topic", help="Topic ID slug (e.g. karhutla, ikn, pemilu)")
    t_init.add_argument("--output", "-o", default=None, help="Target YAML file path")

    t_val = topic_subparsers.add_parser("validate", help="Validate topic configuration syntax and portal surface")
    t_val.add_argument("topic", help="Topic ID or YAML file path")

    topic_subparsers.add_parser("list", help="List all configured intelligence topics")

    t_harv = topic_subparsers.add_parser("harvest", help="Run discovery and extraction for topic")
    t_harv.add_argument("--topic", "-t", required=True, help="Topic ID (e.g. karhutla)")
    t_harv.add_argument("--days", "-d", type=int, default=365, help="Past days to crawl (default: 365)")
    t_harv.add_argument("--cores", "-c", type=int, default=2, help="CPU cores allocated (default: 2)")
    t_harv.add_argument("--concurrency", type=int, default=25, help="Concurrent async sockets per core (default: 25)")
    t_harv.add_argument("--limit", "-l", type=int, default=100000, help="Article harvest limit")
    t_harv.add_argument("--resume", "-r", action="store_true", help="Resume pending frontier queue")
    t_harv.add_argument("--retry-failed", action="store_true", help="Requeue terminal failed URLs for another attempt")
    t_harv.add_argument("--stats", action="store_true", help="Display topic frontier stats")
    t_harv.add_argument("--output", "-o", default=None, help="Output JSONL file path")

    t_backfill = topic_subparsers.add_parser("backfill", help="Harvest dated news archives and portal search results")
    t_backfill.add_argument("--topic", "-t", required=True, help="Topic ID or YAML path")
    t_backfill.add_argument("--start-date", required=True, type=date.fromisoformat)
    t_backfill.add_argument("--end-date", required=True, type=date.fromisoformat)
    t_backfill.add_argument("--portal", action="append", help="Portal domain. Repeat to select several.")
    t_backfill.add_argument("--archive-pages", type=int, default=None, help="Max archive index pages per portal-day (default: registry max_pages)")
    t_backfill.add_argument("--archive-query", action="append", default=[], help="Additional archive headline term. Repeat to add more.")
    t_backfill.add_argument("--archive-include-unmatched", action="store_true", help="Check all indexed headlines, then apply topic keywords to the article")
    t_backfill.add_argument("--prefilter-candidates", action="store_true", help="Keep only wordpress/sitemap candidates whose title or URL matches topic keywords before fetching")
    t_backfill.add_argument("--no-archive", action="store_true", help="Skip automatic registry discovery; keep explicit queries and imports")
    t_backfill.add_argument("--query", action="append", default=[], help="Google News RSS search term. Repeat to add more.")
    t_backfill.add_argument("--query-period", default="quarter", choices=["month", "quarter", "year", "all"], help="Shard Google News queries to avoid the 100-hit cap (default: quarter)")
    t_backfill.add_argument("--rss-cache-dir", type=Path, default=DEFAULT_RSS_CACHE, help="Persist RSS feeds, resolved URLs and cooldowns here")
    t_backfill.add_argument("--search-results", type=Path, help="Import candidate JSONL with url and queries fields")
    t_backfill.add_argument("--wayback-only", action="store_true", help="Read Wayback captures from --search-results instead of contacting live publishers")
    t_backfill.add_argument("--resume", action="store_true", help="Checkpoint article results and reuse completed URLs on reruns")
    t_backfill.add_argument("--ignore-robots", action="store_true", help="Skip robots.txt checks during backfill discovery and fetching")
    t_backfill.add_argument("--audit-out", type=Path, help="Write per-URL acquisition, date and extraction outcomes as JSONL")
    t_backfill.add_argument("--workers", type=int, default=6)
    t_backfill.add_argument("--output", "-o", type=Path)

    t_exp = topic_subparsers.add_parser("export", help="Export harvested JSONL to Parquet/SQLite/DuckDB")
    t_exp.add_argument("--topic", "-t", required=True, help="Topic ID")
    t_exp.add_argument("--format", "-f", default="parquet", choices=["parquet", "sqlite", "duckdb"])
    t_exp.add_argument("--output", "-o", default=None, help="Target export path")

    t_dapt = topic_subparsers.add_parser("dapt", help="Compile text corpus for NusaBERT DAPT MLM")
    t_dapt.add_argument("--topic", "-t", required=True, help="Topic ID")
    t_dapt.add_argument("--min-words", "-w", type=int, default=50, help="Minimum word count")
    t_dapt.add_argument("--output", "-o", default=None, help="Target .txt corpus file")

    t_merge = topic_subparsers.add_parser("merge", help="Merge topic JSONL datasets with URL and content dedup")
    t_merge.add_argument("inputs", nargs="+", type=Path, help="Input JSONL files")
    t_merge.add_argument("--output", "-o", required=True, type=Path, help="Merged output JSONL path")

    t_social = topic_subparsers.add_parser("social", help="Harvest YouTube and Twitter discussion for a topic")
    t_social.add_argument("--topic", "-t", required=True, help="Topic ID")
    t_social.add_argument("--platform", "-p", default="both", choices=["youtube", "twitter", "both"])
    t_social.add_argument("--limit", "-l", type=int, default=None, help="Cap on items per target")
    t_social.add_argument("--resume", "-r", action="store_true", help="Resume pending social frontier items")
    t_social.add_argument("--max-runtime", type=int, default=None, help="Wall-clock budget in seconds for this run")

    archive_parser = subparsers.add_parser("archive", help="Archive discovery helpers")
    archive_subparsers = archive_parser.add_subparsers(dest="archive_action", help="Archive actions")

    discover = archive_subparsers.add_parser("discover", help="Discover and sample historical news URLs")
    domains = discover.add_mutually_exclusive_group(required=True)
    domains.add_argument("--portal", action="append", help="Publisher domain. Repeat for multiple domains.")
    domains.add_argument("--all", dest="all_portals", action="store_true", help="Use the full publisher catalog")
    discover.add_argument("--start-date", required=True, type=date.fromisoformat)
    discover.add_argument("--end-date", required=True, type=date.fromisoformat)
    discover.add_argument("--out", "-o", type=Path, required=True, help="Candidate JSONL for topic backfill")
    discover.add_argument("--seeds", type=Path, action="append", default=[], help="Import candidate JSONL. Repeat as needed.")
    discover.add_argument("--max-sitemaps", type=int, default=8, help="Max sitemap requests per portal")
    discover.add_argument("--candidate-limit", type=int, default=500, help="Max candidates per portal for each of sitemap and WordPress")
    discover.add_argument("--wordpress", action="store_true", help="Check public WordPress REST and sample posts by year")
    discover.add_argument("--full", action="store_true", help="Enumerate all candidates instead of sampling to --candidate-limit")
    discover.add_argument("--index-step", type=int, default=0, help="Days between dated index probes. 0 disables, 1 checks each day.")
    discover.add_argument("--index-pages", type=int, default=2, help="Max pages per sampled index day")
    discover.add_argument("--query", action="append", default=[], help="Optional Google News RSS term. Repeat for more terms.")
    discover.add_argument("--search-period", choices=["month", "quarter", "year"], default="year")
    discover.add_argument("--rss-cache-dir", type=Path, default=DEFAULT_RSS_CACHE, help="Persist RSS feeds, resolved URLs and cooldowns here")
    discover.add_argument("--wayback-limit", type=int, default=0, help="Max exact-URL CDX lookups per portal")
    discover.add_argument("--capture-start", type=date.fromisoformat, help="CDX start date (defaults to publication start)")
    discover.add_argument("--capture-end", type=date.fromisoformat, help="CDX end date (defaults to today)")
    discover.add_argument("--verify", type=int, default=0, help="Max candidate pages to verify per portal")
    discover.add_argument("--related", type=int, default=0, help="Max related URLs retained per verified page")
    discover.add_argument("--edition-page", action="append", default=[], help="Public catalog URL for a separate PDF links manifest. Repeat as needed.")
    discover.add_argument("--workers", type=int, default=6, help="Number of portal workers")
    discover.add_argument("--resume", action="store_true", help="Reuse completed portal checkpoints for matching options")

    verify = archive_subparsers.add_parser("verify", help="Verify publication dates and article text in historical manifests")
    verify.add_argument("--manifest", type=Path, action="append", required=True, help="Candidate JSONL. Repeat to combine inputs.")
    verify.add_argument("--start-date", type=date.fromisoformat, required=True)
    verify.add_argument("--end-date", type=date.fromisoformat, required=True)
    verify.add_argument("--out", "-o", type=Path, required=True, help="Per-URL verification JSONL")
    verify.add_argument("--workers", type=int, default=8, help="Number of publisher workers")
    verify.add_argument("--retry-failed", action="store_true", help="Retry previously logged transient failures")
    verify.add_argument("--recheck-missing", action="store_true", help="Recheck URLs previously missing publication dates")
    verify.add_argument("--skip-outside-hints", action="store_true", help="Skip an out-of-range URL date without a capture or prior verified publication date")
    verify.add_argument("--head-probe", action="store_true", help="Stop a live download once the HTML head proves the date is outside the window")

    editions = archive_subparsers.add_parser("kompas-editions", help="Discover articles under archived legacy Kompas edition paths")
    editions.add_argument("--edition-date", type=date.fromisoformat, action="append", default=[], help="Repeat to select more dates")
    editions.add_argument("--edition-start", type=date.fromisoformat)
    editions.add_argument("--edition-end", type=date.fromisoformat)
    editions.add_argument("--step", type=int, default=1, help="Days between probes in the edition range")
    editions.add_argument("--resume", action="store_true", help="Reuse completed edition requests")
    editions.add_argument("--retry-failed", action="store_true", help="Retry failed edition requests")
    editions.add_argument("--capture-start", type=date.fromisoformat)
    editions.add_argument("--capture-end", type=date.fromisoformat)
    editions.add_argument("--limit", type=int, default=200, help="Maximum CDX rows per edition")
    editions.add_argument("--delay", type=float, default=1.0)
    editions.add_argument("--timeout", type=float, default=25.0)
    editions.add_argument("--out", "-o", type=Path, required=True)

    solopos = archive_subparsers.add_parser("solopos-years", help="Discover dated candidates from public Solopos Pusat Data catalogs")
    solopos.add_argument("--year", type=int, action="append", required=True)
    solopos.add_argument("--pages", type=int, default=2, help="Maximum public catalog pages per year")
    solopos.add_argument("--out", "-o", type=Path, required=True)

    pdf = archive_subparsers.add_parser("pdf-edition", help="Extract and segment candidate articles from a local newspaper PDF")
    pdf.add_argument("--pdf", type=Path, required=True)
    pdf.add_argument("--page", type=int, action="append", default=[], help="Page to process. Repeat or omit for all pages.")
    pdf.add_argument("--publisher", required=True)
    pdf.add_argument("--source-url")
    pdf.add_argument("--issue-start", type=date.fromisoformat)
    pdf.add_argument("--issue-end", type=date.fromisoformat)
    pdf.add_argument("--ocr", choices=["auto", "force", "off"], default="auto")
    pdf.add_argument("--dpi", type=int, default=200)
    pdf.add_argument("--out", "-o", type=Path, required=True)

    coverage = archive_subparsers.add_parser("edition-coverage", help="Distinguish unscanned dates from empty, failed and verified edition probes")
    coverage.add_argument("--evidence", type=Path, action="append", required=True, help="Edition discovery report JSON")
    coverage.add_argument("--verified", type=Path, action="append", default=[], help="Per-URL archive verification JSONL")
    coverage.add_argument("--portal", action="append", default=[], help="Restrict the report to these publisher domains")
    coverage.add_argument("--start-date", type=date.fromisoformat, required=True)
    coverage.add_argument("--end-date", type=date.fromisoformat, required=True)
    coverage.add_argument("--out", "-o", type=Path, required=True)

    a_coverage = archive_subparsers.add_parser("coverage", help="Per-portal and per-year archive coverage summary")
    a_coverage.add_argument("--manifest", type=Path, action="append", required=True,
                            help="Verification JSONL. Repeat to combine inputs.")
    a_coverage.add_argument("--start-date", required=True, type=date.fromisoformat)
    a_coverage.add_argument("--end-date", required=True, type=date.fromisoformat)
    a_coverage.add_argument("--out", "-o", type=Path, default=None, help="Write the coverage JSON report here")

    a_wayback = archive_subparsers.add_parser("wayback", help="Discover archived article URLs via Wayback CDX")
    a_wayback.add_argument("--portal", action="append", help="Portal domain. Repeat to select several.")
    a_wayback.add_argument("--urls-file", type=Path, default=None, help="Text file of article URLs (one per line) for exact-URL CDX lookup (fallback when domain wildcard queries fail)")
    a_wayback.add_argument("--start-date", required=True, type=date.fromisoformat)
    a_wayback.add_argument("--end-date", required=True, type=date.fromisoformat)
    a_wayback.add_argument("--regex", default=None, help="Article URL path regex (default: portal_archives.json)")
    a_wayback.add_argument("--limit", type=int, default=2000, help="Max CDX rows per query (default: 2000)")
    a_wayback.add_argument("--delay", type=float, default=1.0, help="Seconds between portal CDX requests")
    a_wayback.add_argument("--out", "-o", type=Path, required=True, help="Candidate JSONL for topic backfill --search-results")

    args = parser.parse_args()
    warn_legacy(args.command)

    if args.command == "doctor":
        res = run_doctor()
        if args.json:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        else:
            print(format_doctor_report(res))

    elif args.command == "search":
        ch = get_channel(args.channel)
        if not ch:
            print(f"[!] Error: Channel '{args.channel}' not found.")
            sys.exit(1)

        results = ch.search(query=args.query, sport=args.sport, limit=args.limit)
        print(f"[*] Found {len(results)} articles for '{args.query}' ({args.sport}):\n")
        for i, item in enumerate(results, 1):
            print(f"{i}. [{item.get('source')}] {item.get('title')}")
            print(f"   Date: {item.get('published_date')}")
            print(f"   URL:  {item.get('url')}\n")

    elif args.command == "extract":
        ch = get_channel(args.channel)
        if not ch:
            print(f"[!] Error: Channel '{args.channel}' not found.")
            sys.exit(1)

        result = ch.extract(args.url)
        if result.get("status") == "success":
            print(f"[*] Successfully extracted via {result.get('backend')}:\n")
            print(result.get("content")[:1000])
            if len(result.get("content", "")) > 1000:
                print("\n... [truncated] ...")
        else:
            print(f"[!] Extraction failed: {result.get('error', 'Unknown error')}")

    elif args.command == "sync-firefox-twitter":
        from backends.firefox_cookies import extract_firefox_twitter_tokens, save_twitter_session
        print("[*] Scanning Firefox profiles for active Twitter session...")
        tokens = extract_firefox_twitter_tokens()
        if tokens:
            save_twitter_session(tokens)
            print(f"[+] Extracted active session from Firefox profile '{tokens.get('profile')}'.")
            print("[+] Saved to config/twitter_session.json. GraphQL backend is now active!")
        else:
            print("[!] No active Twitter session found in Firefox cookies.")
            print("    Make sure you have logged into x.com in Firefox.")

    elif args.command == "sync-firefox-session":
        from processors import session_store

        for domain in args.domain:
            saved = session_store.refresh_from_firefox(domain, names=args.names, user_agent=args.user_agent)
            if saved:
                print(f"[+] {saved} cookies saved for {domain} -> {session_store.session_path(domain)}")
            else:
                print(f"[!] No matching cookies for {domain} in Firefox profiles.")

    elif args.command == "set-twitter-session":
        from backends.firefox_cookies import save_twitter_session
        tokens = {
            "auth_token": args.auth_token,
            "ct0": args.ct0,
            "profile": "manual_input"
        }
        save_twitter_session(tokens)
        print("[+] Manually saved Twitter session to config/twitter_session.json.")

    elif args.command == "harvest":
        from processors.cli_support import configure_proxy
        loaded_cnt, proxy_source = configure_proxy(getattr(args, "proxy", None), getattr(args, "proxies_file", None))
        if loaded_cnt:
            print(f"[*] Loaded {loaded_cnt} rotating proxies from '{proxy_source}'")

        from scripts.topic_harvester import harvest_topic
        print("[*] Notice: Legacy 'harvest' redirected to the topic harvest engine for topic 'sports'.")
        harvest_topic(
            topic_name="sports",
            limit=args.limit * 50,
            cores=2,
            concurrency=25,
        )

    elif args.command == "export":
        from processors.exporter import run_export
        print(f"[*] Exporting raw JSONL to analytical format '{args.format}'...")
        res = run_export(
            format_type=args.format,
            raw_data_dir=args.raw_dir,
            output_path=args.output,
            channels=args.channels
        )
        if res.get("status") == "success":
            print(f"[+] Export succeeded! Target: {res.get('target')}")
            counts = res.get("counts", {})
            for table, cnt in counts.items():
                print(f"    - {table}: {cnt:,} records")
        else:
            print(f"[!] Export failed: {res.get('message')}")
            sys.exit(1)

    elif args.command == "backup":
        from processors.backup import run_backup
        print("[*] Creating compressed archive of raw datasets and analytics...")
        res = run_backup(output_dir=args.output_dir, upload_url=args.upload_url)
        if res.get("status") == "success":
            print(f"[+] Backup completed successfully!")
            print(f"    - Archive: {res.get('archive_path')}")
            print(f"    - Size:    {res.get('size_mb')} MB ({res.get('size_bytes'):,} bytes)")
            if res.get("cloud_uploaded"):
                print("    - Cloud Sync: Presigned PUT upload succeeded.")
        else:
            print(f"[!] Backup failed: {res.get('message')}")
            sys.exit(1)

    elif args.command == "backfill":
        from processors.cli_support import configure_proxy
        loaded_cnt, proxy_source = configure_proxy(getattr(args, "proxy", None), getattr(args, "proxies_file", None))
        if loaded_cnt:
            print(f"[*] Loaded {loaded_cnt} rotating proxies from '{proxy_source}'")

        if args.stats:
            from processors.crawl_frontier import CrawlFrontier
            frontier = CrawlFrontier()
            summary = frontier.get_frontier_summary()
            print("\n=== Indonesian Sports Scraper - Crawl Frontier Stats ===")
            totals = summary.get("totals", {})
            print(f"Total Discovered: {totals.get('total', 0):,}")
            print(f"  - Completed:    {totals.get('completed', 0):,}")
            print(f"  - Pending:      {totals.get('pending', 0):,}")
            print(f"  - In Progress:  {totals.get('in_progress', 0):,}")
            print(f"  - Failed:       {totals.get('failed', 0):,}")
            print("\nBreakdown by Portal:")
            for p, p_data in summary.get("portals", {}).items():
                print(f"  * {p}: {p_data.get('total', 0):,} total ({p_data.get('completed', 0):,} done, {p_data.get('pending', 0):,} pending, {p_data.get('failed', 0):,} failed)")
        else:
            from scripts.sitemap_backfill import run_sitemap_backfill
            mode_desc = f"mode: {args.mode}"
            if args.days:
                mode_desc += f", days: {args.days}"
            elif args.start_date and args.end_date:
                mode_desc += f", range: {args.start_date} to {args.end_date}"
            if args.resume:
                mode_desc += ", resume: active"

            print(f"[*] Starting historical backfill ({mode_desc}, limit: {args.limit} articles)...")
            res = run_sitemap_backfill(
                portal=args.portal,
                sitemap_url=args.sitemap,
                start_date=args.start_date,
                end_date=args.end_date,
                days=args.days,
                mode=args.mode,
                resume=args.resume,
                output_file=args.output,
                max_articles=args.limit,
                max_workers=args.workers,
                cores=args.cores,
            )
            if res.get("status") == "success":
                print(f"[+] Backfill batch completed!")
                print(f"    - Articles Collected (This Batch): {res.get('collected', 0):,}")
                print(f"    - New Candidates Discovered:      {res.get('new_candidates_added', 0):,}")
                print(f"    - Destination:                     {res.get('output_file')}")
                totals = res.get("frontier_summary", {}).get("totals", {})
                print(f"    - Frontier Total Completed:        {totals.get('completed', 0):,}")
                print(f"    - Frontier Pending Remaining:      {totals.get('pending', 0):,}")
            else:
                print(f"[!] Backfill failed: {res.get('message')}")
                sys.exit(1)

    elif args.command == "dapt-corpus":
        from scripts.topic_harvester import generate_topic_dapt_corpus
        print("[*] Notice: Legacy 'dapt-corpus' redirected to the topic DAPT engine for topic 'sports'.")
        res = generate_topic_dapt_corpus(
            topic_name="sports",
            min_words=args.min_words,
            out_path=args.output
        )
        print(json.dumps(res, indent=2))

    elif args.command == "topic":
        from scripts.topic_harvester import (
            generate_topic_template,
            validate_topic,
            list_available_topics,
            harvest_topic,
            export_topic_dataset,
            generate_topic_dapt_corpus,
        )
        if args.topic_action == "init":
            path = generate_topic_template(args.topic, output_path=args.output)
            print(f"[+] Created starter topic template: {path}")

        elif args.topic_action == "validate":
            try:
                rep = validate_topic(args.topic)
                print(f"\n=== Topic Diagnostic: {rep['name']} [{rep['id']}] ===")
                print(f"Description:     {rep['description']}")
                print(f"Total Keywords:  {rep['total_keywords']}")
                print(f"Sample Keywords: {', '.join(rep['sample_keywords'])}")
                print(f"Target Portals:  {rep['total_resolved_portals']} portals resolved")
                for p in rep["portals"][:8]:
                    print(f"  * {p['name']} ({p['domain']}) -> {p['adapter']}")
                if len(rep["portals"]) > 8:
                    print(f"  ... and {len(rep['portals']) - 8} more portals")
                print(f"Default Output:  {rep['output_path']}")
            except Exception as e:
                print(f"[!] Validation failed: {e}")
                sys.exit(1)

        elif args.topic_action == "list":
            t_list = list_available_topics()
            print(f"\n=== Configured Intelligence Topics ({len(t_list)}) ===")
            for t in t_list:
                print(f"  * [{t['id']}] {t['name']}")
                if t['description']:
                    print(f"      {t['description']}")

        elif args.topic_action == "harvest":
            harvest_topic(
                topic_name=args.topic,
                days=args.days,
                cores=args.cores,
                concurrency=args.concurrency,
                limit=args.limit,
                resume=args.resume,
                stats_only=args.stats,
                output_override=args.output,
                retry_failed=args.retry_failed,
            )

        elif args.topic_action == "backfill":
            from requests import RequestException
            from scripts.topic_backfill import run_backfill

            try:
                print(json.dumps(run_backfill(args), indent=2))
            except (ValueError, OSError, RequestException) as exc:
                parser.exit(1, f"Backfill failed: {exc}\n")

        elif args.topic_action == "export":
            res = export_topic_dataset(args.topic, format_type=args.format, out_path=args.output)
            print(json.dumps(res, indent=2))

        elif args.topic_action == "dapt":
            res = generate_topic_dapt_corpus(args.topic, min_words=args.min_words, out_path=args.output)
            print(json.dumps(res, indent=2))

        elif args.topic_action == "merge":
            from processors.dedup import merge_jsonl_files
            from processors.report import write_report

            res = merge_jsonl_files(args.inputs, args.output)
            write_report(args.output)
            res["report"] = str(args.output.with_suffix(".report.json"))
            print(json.dumps(res, indent=2))

        elif args.topic_action == "social":
            from scripts.social_harvester import run_social_harvest
            res = run_social_harvest(
                args.topic,
                platform=args.platform,
                resume=args.resume,
                limit=args.limit,
                max_runtime=args.max_runtime,
            )
            print(json.dumps(res, indent=2))

        else:
            topic_parser.print_help()

    elif args.command == "archive":
        from requests import RequestException
        from processors.wayback import run_wayback_discovery

        archive_errors = (ValueError, OSError, RequestException)
        if args.archive_action == "wayback":
            run_archive = run_wayback_discovery
            failure = "Wayback discovery failed"
        elif args.archive_action == "discover":
            from scripts.historical_discovery import run_discovery as run_archive

            failure = "Historical archive discovery failed"
        elif args.archive_action == "verify":
            from scripts.historical_verification import run_verification as run_archive

            failure = "Historical archive verification failed"
        elif args.archive_action == "kompas-editions":
            from scripts.kompas_editions import run_kompas_editions as run_archive

            failure = "Kompas edition discovery failed"
        elif args.archive_action == "edition-coverage":
            from scripts.edition_coverage import run_edition_coverage as run_archive

            failure = "Edition coverage failed"
            archive_errors += (KeyError,)
        elif args.archive_action == "coverage":
            from scripts.archive_coverage import run_coverage as run_archive

            failure = "Archive coverage failed"
            archive_errors += (KeyError,)
        elif args.archive_action == "solopos-years":
            from scripts.solopos_archive import run_solopos_archive as run_archive

            failure = "Solopos catalog discovery failed"
        elif args.archive_action == "pdf-edition":
            from scripts.pdf_editions import run_pdf_edition as run_archive

            failure = "PDF edition extraction failed"
            archive_errors = (ValueError, OSError, RuntimeError)
        else:
            archive_parser.print_help()
            return

        try:
            print(json.dumps(run_archive(args), indent=2))
        except archive_errors as exc:
            parser.exit(1, f"{failure}: {exc}\n")

    else:
        parser.print_help()


if __name__ == "__main__":
    main()
