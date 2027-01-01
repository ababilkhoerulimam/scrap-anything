# scrap-anything - Developer & Agent Guide

## Core Architecture
scrap-anything (formerly Horus News Harvester / NNIH) is a topic-agnostic, declarative news and social discourse crawler. Topic presets route to a catalog of 118 Indonesian national and regional media portals (`config/portals_catalog.json`); 93 of them carry sitemap and WP-REST fingerprints (`config/portal_fingerprints.json`).

### Golden Rules for Agents:
1. **Never use or resurrect legacy scripts**:
   - `scripts/local_harvester.py` (DELETED)
   - `scripts/scheduler.py` (DELETED)
   - `scripts/prepare_dapt_corpus.py` (DELETED)
   - `scripts/analyze_dewa_sites.py` (DELETED)
   - The top-level `harvest`, `export`, `dapt-corpus`, and `backfill` commands in `cli.py` are deprecated and print a warning; do not build on them.
2. **Always use the declarative topic engine (`horus` / `nnih` or `python cli.py topic ...`)**:
   - Configuration files live in `config/topics/<topic_id>.yaml` (`amran.yaml`, `ikn.yaml`, `karhutla.yaml`, `mbg.yaml`, `prabowo.yaml`, `sports.yaml`).
   - Every topic is strictly validated via Pydantic v2 (`processors/topic_config.py`).
3. **Execution Engine**:
   - `scripts/topic_harvester.py` runs one `multiprocessing.Process` per allocated core (`--cores`, default 2), each with `--concurrency` async sockets (default 25).
   - Each URL goes through `processors/fetch_pipeline.py`: WP-REST fast path, direct fetch, one proxy retry, replay of a captured browser session on WAF challenges, then channel fallback.
   - State and queue live in SQLite WAL (`data/state/crawl_{topic}_frontier.db`) with in-memory batch commit buffers (50 items).
4. **Quality comes from shape, not length**:
   - `processors/content_shape.py` classifies each body (article, reader envelope, chrome, error page, ad-interleaved, caption); `processors/content_policy.py` maps that to `quality`.
   - Rejected shapes never reach a record; they are written to the frontier as terminal failures.
5. **Run everything from the repository root**: `config/` and `data/` paths are resolved relative to the working directory.

## CLI Reference
```bash
# 1. Topic management
python cli.py topic list
python cli.py topic init <topic_id>
python cli.py topic validate <topic_id>

# 2. Harvesting (default: 2 cores, 25 async sockets/core)
python cli.py topic harvest --topic <topic_id> [--days N] [--limit N] [--cores N] [--concurrency N] [--resume] [--stats]

# 3. Multi-format analytical export
python cli.py topic export --topic <topic_id> --format parquet|sqlite|duckdb

# 4. Social harvesting (YouTube videos + comment threads, Twitter/X tweets)
python cli.py topic social --topic <topic_id> [--platform youtube|twitter|both] [--limit N] [--resume] [--max-runtime SECONDS]

# 5. NusaBERT DAPT MLM corpus generation
python cli.py topic dapt --topic <topic_id> --min-words 50
```

`topic social` reads the `social:` block in the topic YAML. YouTube harvests every discovered
video plus its full reply threads; Twitter harvests keyword queries and handle timelines through
the GraphQL backend. Both write JSONL to `data/raw/{youtube,twitter}/<topic_id>.jsonl` and
deduplicate through `data/state/social_<topic>_<platform>_frontier.db`. The command prints a
per-target coverage report (discovered, new, failed) so silent zero-yield runs are visible.

## Tests
```bash
python -m unittest discover tests
```
All tests must pass before committing.

## Directory Responsibilities
- `config/topics/`: Declarative YAML topic definitions.
- `config/portals_catalog.json`: 118-portal registry behind the presets.
- `config/portal_fingerprints.json`: Sitemaps and WP-REST endpoints for 93 fingerprinted outlets.
- `config/extraction_rules.json`: Per-domain XPath and `__NEXT_DATA__` extraction rules.
- `processors/`:
  - `topic_config.py`: Pydantic schema validation.
  - `portal_catalog.py`: Preset auto-routing (`national_wire`, `regional_epicenters`, `investigative_environment`, `all_66_catalog`, `expanded_catalog`).
  - `fetch_pipeline.py`: Shared extraction ladder used by the harvesters.
  - `extraction_rules.py`: Applies `config/extraction_rules.json`.
  - `content_shape.py` / `content_policy.py`: Body classification and the quality mapping.
  - `worker_loop.py`: Batch dispatch loop with per-domain throttling for slow portals.
  - `record_writer.py`: Canonical record shapes and the JSONL sink.
  - `crawl_frontier.py`: Resumable SQLite WAL queue with in-memory batch commit buffer.
  - `session_store.py`: Per-domain cookie sessions in `config/sessions/` (gitignored; never log the values).
  - `cleaner.py`: Text sanitization, article normalization, and timestamp parsing.
  - `dapt.py`: NLP corpus formatting.
  - `metrics.py`: `parse_count` for Indonesian/English abbreviated counts ("1,2 rb", "1.2K").
  - `youtube_normalizer.py` / `tweet_normalizer.py`: single mapping per platform to the harvest record.
- `backends/curl_impersonate.py`: Chrome 124 TLS JA4 impersonation with HTTP/2 keep-alive and `AsyncSession`.
- `backends/wordpress_rest.py`: WP-REST single-post body reader.
- `channels/portal_news.py`: Multi-page normalization and Inertia.js fast unpacking.
- `channels/social_youtube.py` / `channels/innertube.py`: YouTube harvesting over InnerTube.
- `scripts/topic_harvester.py`: Central multi-process harvesting orchestrator.
- `scripts/social_harvester.py`: Social harvesting orchestrator behind `topic social`.
