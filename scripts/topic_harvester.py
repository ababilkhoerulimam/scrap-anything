"""
Topic-agnostic harvesting engine for scrap-anything.
Declarative crawling engine for Indonesian national intelligence topics.
Leverages Pydantic v2 validation, catalog preset auto-routing,
curl_cffi TLS JA4 impersonation, Inertia.js unpacking, and SQLite WAL frontier.
"""

from __future__ import annotations
import argparse
import asyncio
import json
import logging
from multiprocessing import Process
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse
from pathlib import Path
from typing import Dict, Any, List, Optional

# Ensure repository root is on sys.path
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from backends.curl_impersonate import CurlImpersonateBackend
from channels.portal_news import PortalNewsChannel, normalize_portal_url
from processors.cleaner import clean_news_text
from processors.dapt import sanitize_dapt_text
from processors.content_policy import MIN_BODY_CHARS, warn_deprecated_quality_threshold
from processors.crawl_frontier import CrawlFrontier
from processors.cli_support import configure_proxy
from processors.fetch_pipeline import EscalationBudget, REASON_NOT_FOUND, fetch_article
from processors.record_writer import MIN_QUALITY_CHARS, build_topic_record
from processors.url_filters import strip_single_page_params
from processors.topic_config import TopicConfig, load_topic_config
from processors.archive_registry import load_archive_registry
from processors.discovery import (
    derive_tag_slugs,
    discover_archive_pages,
    discover_tag_pages,
    fetch_wordpress_rest_search,
)
from processors.domain_policy import DomainCircuitBreaker
from processors.dedup import content_key, merge_jsonl_files
from processors.portal_catalog import probe_wp_rest, resolve_topic_portals, wp_api_base_for
from processors.report import write_report
from processors.worker_loop import run_async_worker
from scripts.sitemap_backfill import fetch_sitemap_urls

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("topic_harvester")


def generate_topic_template(topic_id: str, output_path: Optional[str] = None) -> Path:
    """Generates a clean, well-documented starter topic configuration YAML."""
    clean_id = topic_id.strip().lower().replace(" ", "_")
    target_path = Path(output_path) if output_path else Path("config/topics") / f"{clean_id}.yaml"
    target_path.parent.mkdir(parents=True, exist_ok=True)

    template_content = f"""# ==============================================================================
# Topic Configuration: {clean_id.upper()}
# scrap-anything topic definition

topic:
  id: "{clean_id}"
  name: "{clean_id.replace('_', ' ').title()}"
  description: "Intelligence monitoring and discourse analysis for {clean_id.replace('_', ' ')}"
  default_output: "data/raw/news/{clean_id}.jsonl"
  default_dapt_output: "data/processed/nusabert_{clean_id}_dapt.txt"

# Keywords Taxonomy (Flat list or nested category dictionary)
keywords:
  # Core events and phenomena
  events:
    - "{clean_id.replace('_', ' ')}"
    - "{clean_id.replace('_', '-')}"

  # Governance, regulatory, and policy actions
  policy:
    - "kebijakan"
    - "pemerintah"
    - "kementerian"

  # Geographic locations / focal regions
  focal_regions:
    - "indonesia"
    - "jakarta"

# Target Portals Configuration
# Built-in presets available:
#   * national_wire: 15 Tier-1 mainstream national media (Detik, Kompas, Antara, CNN, Tempo, etc.)
#   * regional_epicenters: Regional newspapers (Kalteng Pos, Riau Pos, Sumeks, BeritaJatim, etc.)
#   * investigative_environment: Investigative desks (Mongabay, Betahita, Forest Digest, Multatuli)
#   * all_66_catalog: Original 66 fingerprinted national and regional news portals
#   * expanded_catalog: Expanded 118-portal catalog with regional, economy, and community outlets
portals:
  presets:
    - "national_wire"
    - "regional_epicenters"

  # Optional: Explicit additional portals to include
  include: []

  # Optional: Domains to blacklist from crawling
  exclude: []

# Output & Analytics Configuration
output:
  format: "jsonl"              # Options: jsonl, parquet, sqlite, duckdb
  min_word_count: 50           # Filter threshold for DAPT language modeling
"""
    with open(target_path, "w", encoding="utf-8") as f:
        f.write(template_content)

    logger.info(f"[+] Generated starter topic template at '{target_path}'")
    return target_path


def validate_topic(topic_name: str) -> Dict[str, Any]:
    """Inspects and validates a topic configuration, reporting stats and resolved surface."""
    cfg = load_topic_config(topic_name)
    keywords = cfg.get_keywords()
    resolved_portals = resolve_topic_portals(cfg)

    report = {
        "valid": True,
        "id": cfg.topic.id,
        "name": cfg.topic.name,
        "description": cfg.topic.description,
        "total_keywords": len(keywords),
        "sample_keywords": keywords[:10],
        "total_resolved_portals": len(resolved_portals),
        "resolved_portals_count": len(resolved_portals),
        "portals": [
            {
                "domain": p.domain,
                "name": p.name,
                "adapter": p.adapter,
                "endpoint": p.wp_api_base if p.adapter == "wordpress_rest" else p.sitemap_url,
                "region": p.region,
            }
            for p in resolved_portals
        ],
        "output_path": str(cfg.get_output_path()),
        "dapt_path": str(cfg.get_dapt_output_path()),
    }
    return report


def discover_topic_articles(
    cfg: TopicConfig,
    frontier: CrawlFrontier,
    days: int = 365,
    limit_per_portal: int = 5000,
) -> int:
    """
    Discovers candidate articles matching topic keywords across targeted portals.
    Queues discovered URLs into the topic's frontier database.
    """
    topic_id = cfg.topic.id
    keywords = cfg.get_keywords()
    resolved_portals = resolve_topic_portals(cfg)

    logger.info(f"[*] Discovering candidates for topic '{topic_id}' across {len(resolved_portals)} portals ({len(keywords)} keywords)")

    start_date_str, end_date_str = cfg.discovery.resolve_window(days)
    max_urls = min(limit_per_portal, cfg.discovery.max_urls_per_portal)
    enabled_sources = set(cfg.discovery.sources)
    tag_slugs = derive_tag_slugs(keywords, cfg.discovery.tag_slugs, topic_name=cfg.topic.name)
    archive_registry = load_archive_registry() if "archive" in enabled_sources else {}
    total_discovered = 0

    for p in resolved_portals:
        portal_id = p.portal_id
        logger.info(f"[*] Probing portal: {p.name} ({p.domain}) via {p.adapter}")
        by_url: Dict[str, Dict[str, Any]] = {}

        def add(items: List[Dict[str, Any]], source: str) -> None:
            for item in items:
                url = item.get("url")
                if not url or url in by_url:
                    continue
                entry = dict(item)
                entry["discovery_source"] = source
                by_url[url] = entry

        wp_items: List[Dict[str, Any]] = []
        if "wordpress_rest" in enabled_sources:
            wp_base = p.wp_api_base or f"https://{p.domain}/wp-json/wp/v2"
            wp_ok = p.adapter == "wordpress_rest" or probe_wp_rest(p.domain, wp_base)
            if wp_ok:
                try:
                    wp_items = fetch_wordpress_rest_search(
                        portal=portal_id,
                        base_api_url=wp_base,
                        start_date=start_date_str,
                        end_date=end_date_str,
                        search_terms=keywords,
                        max_articles=max_urls,
                        domain=p.domain,
                    )
                    add(wp_items, "wordpress_rest")
                except Exception as e:
                    logger.warning(f"[-] WP-REST search failed for {p.domain}: {e}")

        if "sitemap" in enabled_sources and not wp_items:
            sitemap_url = p.sitemap_url or f"https://{p.domain}/sitemap.xml"
            try:
                sm_items = fetch_sitemap_urls(
                    sitemap_url,
                    filter_keywords=keywords,
                    max_urls=max_urls,
                    max_sitemaps=cfg.discovery.max_sitemaps,
                    window_start=start_date_str,
                    window_end=end_date_str,
                )
                add(sm_items, "sitemap")
            except Exception as e:
                logger.warning(f"[-] Sitemap failed for {p.domain}: {e}")

        if "tag" in enabled_sources and tag_slugs:
            try:
                tag_items = discover_tag_pages(
                    domain=p.domain,
                    slugs=tag_slugs,
                    start_date=start_date_str,
                    end_date=end_date_str,
                    keywords=keywords,
                    max_pages=cfg.discovery.max_tag_pages,
                    max_urls=max_urls,
                )
                add(tag_items, "tag")
            except Exception as e:
                logger.warning(f"[-] Tag pages failed for {p.domain}: {e}")

        if "archive" in enabled_sources:
            spec = archive_registry.get(p.domain)
            if spec is not None:
                try:
                    archive_items = discover_archive_pages(
                        domain=p.domain,
                        spec=spec,
                        start_date=start_date_str,
                        end_date=end_date_str,
                        keywords=keywords,
                        max_urls=max_urls,
                    )
                    add(archive_items, "archive")
                except Exception as e:
                    logger.warning(f"[-] Archive pages failed for {p.domain}: {e}")

        portal_items = list(by_url.values())
        if portal_items:
            queued = frontier.add_candidates(portal_items, portal=portal_id)
            total_discovered += queued
            logger.info(f"[+] {portal_id}: discovered {len(portal_items)} items ({queued} new queued)")
        else:
            logger.info(f"[-] {portal_id}: 0 items found")

    return total_discovered


async def _async_crawl_worker_loop(
    worker_id: int,
    topic_id: str,
    output_part_file: str,
    db_path: str,
    concurrency: int = 25,
    limit_per_worker: int = 50000,
    window_start: str = "",
    window_end: str = "",
):
    """Event loop for one CPU core process, streaming requests via AsyncQueue (direct-first)."""
    curl_backend = CurlImpersonateBackend()
    channel = PortalNewsChannel()
    frontier = CrawlFrontier(db_path=db_path, batch_size=50)
    session = curl_backend.create_async_session()
    breaker = DomainCircuitBreaker()
    budget = EscalationBudget()

    async def _process_item(item: Dict[str, Any], sink) -> None:
        source_url = item["url"]
        norm_url = normalize_portal_url(source_url)
        portal = item.get("portal", "unknown")

        async def fetch(target_url: str):
            return await fetch_article(
                session,
                curl_backend,
                channel,
                target_url,
                min_content_length=MIN_BODY_CHARS,
                fallback_min_content_length=MIN_BODY_CHARS,
                wp_api_base=wp_api_base_for(urlparse(target_url).netloc.replace("www.", "")),
                budget=budget,
                breaker=breaker,
            )

        result = await fetch(norm_url)
        if result.content is None and result.reason == REASON_NOT_FOUND:
            bare_url = strip_single_page_params(norm_url)
            if bare_url != norm_url:
                retry = await fetch(bare_url)
                if retry.content is not None:
                    norm_url, result = bare_url, retry
        if result.content is None:
            await sink.fail(source_url, result.reason)
            return
        await sink.emit(build_topic_record(
            url=norm_url,
            title=result.title or item.get("title", ""),
            content=result.content,
            topic_id=topic_id,
            portal=portal,
            publish_date=item.get("published_date") or result.published_date or "",
            quality=result.quality,
            content_chars=result.content_chars,
            backend=result.backend or "",
            discovery_source=item.get("discovery_source", ""),
            window_start=window_start,
            window_end=window_end,
            archive_date=item.get("archive_date", ""),
        ), frontier_url=source_url)

    try:
        await run_async_worker(
            worker_id=worker_id,
            frontier=frontier,
            output_part_file=output_part_file,
            process_item=_process_item,
            concurrency=concurrency,
            limit_per_worker=limit_per_worker,
            label=f"[Core-{worker_id}]",
            interleave=True,
            breaker=breaker,
        )
    finally:
        frontier.flush()
        frontier.close()
        if session is not None:
            try:
                await session.close()
            except Exception:
                pass

def _worker_process_entrypoint(
    worker_id: int,
    topic_id: str,
    output_part_file: str,
    db_path: str,
    concurrency: int = 25,
    limit_per_worker: int = 50000,
    window_start: str = "",
    window_end: str = "",
):
    """Top-level process entrypoint for multiprocessing spawn."""
    asyncio.run(
        _async_crawl_worker_loop(
            worker_id=worker_id,
            topic_id=topic_id,
            output_part_file=output_part_file,
            db_path=db_path,
            concurrency=concurrency,
            limit_per_worker=limit_per_worker,
            window_start=window_start,
            window_end=window_end,
        )
    )


def _split_limit(limit: int, cores: int) -> List[int]:
    """Distributes a harvest limit across cores, remainder to the leading cores."""
    base, extra = divmod(max(0, limit), cores)
    return [base + (1 if i < extra else 0) for i in range(cores)]


def harvest_topic(
    topic_name: str,
    days: int = 365,
    cores: int = 2,
    concurrency: int = 25,
    limit: int = 100000,
    resume: bool = False,
    stats_only: bool = False,
    output_override: Optional[str] = None,
    retry_failed: bool = False,
):
    """
    Orchestrates topic discovery and 2-Core Multi-Process Async extraction.
    Pins work to exact CPU cores, eliminating OS context-switch latency.
    """
    cfg = load_topic_config(topic_name)
    topic_id = cfg.topic.id
    window_start, window_end = cfg.discovery.resolve_window(days)
    output_file = output_override or str(cfg.get_output_path())
    db_path = f"data/state/crawl_{topic_id}_frontier.db"
    if cfg.output and cfg.output.min_quality_chars != MIN_QUALITY_CHARS:
        warn_deprecated_quality_threshold(cfg.output.min_quality_chars, "topic_config.output")

    frontier = CrawlFrontier(db_path=db_path)

    loaded, proxy_source = configure_proxy()
    if loaded:
        logger.info(f"[*] Auto-loaded {loaded} proxies from '{proxy_source}'")

    if stats_only:
        summary = frontier.get_frontier_summary()
        totals = summary["totals"]
        print(f"\n=== Crawl Frontier Stats: Topic [{topic_id}] ===")
        print(f"Total Discovered: {totals['total']:,}")
        print(f"  - Completed:    {totals['completed']:,}")
        print(f"  - Pending:      {totals['pending']:,}")
        print(f"  - In Progress:  {totals['in_progress']:,}")
        print(f"  - Failed:       {totals['failed']:,}")
        print("\nBreakdown by Portal:")
        for portal, pstats in summary["portals"].items():
            print(f"  * {portal}: {pstats['total']} total ({pstats['completed']} done, {pstats['pending']} pending, {pstats['failed']} failed)")
        frontier.close()
        return

    if resume:
        reset_count = frontier.reset_in_progress()
        logger.info("[*] Resume active: reset %s previously in_progress URLs to pending", reset_count)
    if retry_failed:
        deadline = (datetime.now(timezone.utc) + timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        requeued = frontier.requeue_dead(deadline)
        logger.info("retry_failed requeued=%s", requeued)

    if not resume:
        logger.info(f"[*] Starting discovery phase for topic '{topic_id}' (past {days} days)...")
        discover_topic_articles(cfg, frontier, days=days)

    out_path = Path(output_file)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    actual_cores = max(1, cores)
    limits_per_core = _split_limit(limit, actual_cores)
    logger.info(
        f"[*] Starting 2-Core Async Harvester: {actual_cores} CPU cores x {concurrency} async sockets "
        f"({actual_cores * concurrency} total concurrency) -> '{out_path}'"
    )

    if actual_cores == 1:
        # Single core direct async run
        asyncio.run(
            _async_crawl_worker_loop(
                worker_id=0,
                topic_id=topic_id,
                output_part_file=str(out_path),
                db_path=db_path,
                concurrency=concurrency,
                limit_per_worker=limit,
                window_start=window_start,
                window_end=window_end,
            )
        )
    else:
        # Multi-process allocation across physical cores
        processes: List[Process] = []
        part_files: List[Path] = []
        for i in range(actual_cores):
            p_file = Path(f"{output_file}.part{i}")
            part_files.append(p_file)
            p = Process(
                target=_worker_process_entrypoint,
                args=(i, topic_id, str(p_file), db_path, concurrency, limits_per_core[i], window_start, window_end),
            )
            processes.append(p)
            p.start()

        for p in processes:
            p.join()

        failed_workers = [(i, p.exitcode) for i, p in enumerate(processes) if p.exitcode]
        for worker_index, exitcode in failed_workers:
            logger.error("worker_exit_nonzero worker=%s exitcode=%s", worker_index, exitcode)
        if failed_workers:
            reset_count = frontier.reset_in_progress()
            logger.warning("reset_in_progress_after_worker_failure count=%s", reset_count)

        # Merge partition files into the primary output file, deduplicated
        merge_stats = merge_jsonl_files([out_path] + part_files, out_path)
        for p_file in part_files:
            try:
                if p_file.exists():
                    p_file.unlink()
            except Exception:
                pass
        logger.info(
            f"[+] Consolidated {merge_stats['articles']} articles across {actual_cores} cores into '{out_path.name}' "
            f"(url_dupes={merge_stats['url_dupes']}, content_dupes={merge_stats['content_dupes']})"
        )

    frontier.flush()
    frontier.close()
    if out_path.exists():
        report = write_report(out_path, window_start, window_end)
        logger.info(
            f"[+] Report: {out_path.with_suffix('.report.json')} "
            f"(articles={report['articles']}, content_dupes={report['content_dupes']})"
        )
    logger.info(f"[*] Topic '{topic_id}' harvest session finished.")


def export_topic_dataset(
    topic_name: str,
    format_type: str = "parquet",
    out_path: Optional[str] = None
) -> Dict[str, Any]:
    """Exports a topic JSONL through the shared analytical exporter."""
    cfg = load_topic_config(topic_name)
    input_file = cfg.get_output_path()
    if not input_file.exists():
        return {"status": "error", "message": f"Input file not found: {input_file}"}
    from processors.exporter import export_topic_dataset as export_topic_file
    return export_topic_file(
        input_file, format_type=format_type, output_path=out_path, topic_id=cfg.topic.id
    )


def generate_topic_dapt_corpus(
    topic_name: str,
    min_words: int = 50,
    out_path: Optional[str] = None
) -> Dict[str, Any]:
    """Compiles clean, normalized text corpus for NusaBERT/IndoBERT domain pretraining."""
    cfg = load_topic_config(topic_name)
    input_file = cfg.get_output_path()
    target_file = Path(out_path) if out_path else cfg.get_dapt_output_path()
    target_file.parent.mkdir(parents=True, exist_ok=True)

    if not input_file.exists():
        return {"status": "error", "message": f"Input file not found: {input_file}"}

    written = 0
    total_words = 0
    seen_hashes = set()

    with open(input_file, "r", encoding="utf-8", errors="replace") as in_f, \
         open(target_file, "w", encoding="utf-8") as out_f:
        for line in in_f:
            if not line.strip():
                continue
            try:
                doc = json.loads(line)
                content = sanitize_dapt_text(clean_news_text(doc.get("content", "")))
                words = content.split()
                if len(words) < min_words:
                    continue

                h = content_key(content)
                if h in seen_hashes:
                    continue
                seen_hashes.add(h)

                out_f.write(content + "\n\n")
                written += 1
                total_words += len(words)
            except Exception:
                continue

    return {
        "status": "success",
        "documents": written,
        "total_words": total_words,
        "target": str(target_file),
    }


def list_available_topics() -> List[Dict[str, str]]:
    """Discovers and parses all topic YAML definitions in config/topics/."""
    topics_dir = Path("config/topics")
    if not topics_dir.exists():
        return []

    found = []
    for f in sorted(topics_dir.glob("*.yaml")):
        try:
            cfg = load_topic_config(f)
            found.append({
                "id": cfg.topic.id,
                "name": cfg.topic.name,
                "description": cfg.topic.description or "",
                "path": str(f),
            })
        except Exception:
            found.append({
                "id": f.stem,
                "name": f.stem,
                "description": "(Error parsing configuration)",
                "path": str(f),
            })
    return found


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="scrap-anything topic engine")
    subparsers = parser.add_subparsers(dest="action", help="Topic commands")

    init_parser = subparsers.add_parser("init", help="Generate starter topic configuration template")
    init_parser.add_argument("topic", help="Topic ID slug (e.g. karhutla, ikn, pemilu)")
    init_parser.add_argument("--output", "-o", default=None, help="Target YAML file path")

    val_parser = subparsers.add_parser("validate", help="Validate topic configuration syntax and surface")
    val_parser.add_argument("topic", help="Topic ID or YAML file path")

    subparsers.add_parser("list", help="List all configured intelligence topics")

    harv_parser = subparsers.add_parser("harvest", help="Run discovery and extraction for topic")
    harv_parser.add_argument("--topic", "-t", required=True, help="Topic ID (e.g. karhutla)")
    harv_parser.add_argument("--days", "-d", type=int, default=365, help="Past days to crawl (default: 365)")
    harv_parser.add_argument("--limit", "-l", type=int, default=100000, help="Article harvest limit")
    harv_parser.add_argument("--resume", "-r", action="store_true", help="Resume pending frontier queue")
    harv_parser.add_argument("--stats", action="store_true", help="Display topic frontier stats")
    harv_parser.add_argument("--output", "-o", default=None, help="Output JSONL file path")

    exp_parser = subparsers.add_parser("export", help="Export harvested JSONL to Parquet/SQLite/DuckDB")
    exp_parser.add_argument("--topic", "-t", required=True, help="Topic ID")
    exp_parser.add_argument("--format", "-f", default="parquet", choices=["parquet", "sqlite", "duckdb"])
    exp_parser.add_argument("--output", "-o", default=None, help="Target export path")

    dapt_parser = subparsers.add_parser("dapt", help="Compile text corpus for NusaBERT DAPT MLM")
    dapt_parser.add_argument("--topic", "-t", required=True, help="Topic ID")
    dapt_parser.add_argument("--min-words", "-w", type=int, default=50, help="Minimum word count")
    dapt_parser.add_argument("--output", "-o", default=None, help="Target .txt corpus file")

    args = parser.parse_args()

    if args.action == "init":
        path = generate_topic_template(args.topic, output_path=args.output)
        print(f"Created topic template: {path}")

    elif args.action == "validate":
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

    elif args.action == "list":
        t_list = list_available_topics()
        print(f"\n=== Configured Intelligence Topics ({len(t_list)}) ===")
        for t in t_list:
            print(f"  * [{t['id']}] {t['name']}")
            if t['description']:
                print(f"      {t['description']}")

    elif args.action == "harvest":
        harvest_topic(
            topic_name=args.topic,
            days=args.days,
            limit=args.limit,
            resume=args.resume,
            stats_only=args.stats,
            output_override=args.output,
        )

    elif args.action == "export":
        res = export_topic_dataset(args.topic, format_type=args.format, out_path=args.output)
        print(json.dumps(res, indent=2))

    elif args.action == "dapt":
        res = generate_topic_dapt_corpus(args.topic, min_words=args.min_words, out_path=args.output)
        print(json.dumps(res, indent=2))

    else:
        parser.print_help()
