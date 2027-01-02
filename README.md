<div align="center">
  <img src="scrap-anything-logo-v2.png" alt="Scrap Anything orange clipping mascot" width="128" height="128">

  <h1>scrap-anything</h1>
  <p><strong>Topic-Agnostic News Intelligence, Social Discourse, and Multi-Modal Corpus Harvester</strong></p>

  <p align="center">
    <img src="https://img.shields.io/badge/Language-Python_3.9+-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python">
    <img src="https://img.shields.io/badge/Package-v0.3.0-009688?style=flat-square" alt="Version">
    <img src="https://img.shields.io/badge/Architecture-Declarative_YAML-F05033?style=flat-square&logo=yaml&logoColor=white" alt="YAML">
    <img src="https://img.shields.io/badge/Anti--Bot-TLS_JA4_Chrome124-blue?style=flat-square" alt="TLS">
    <img src="https://img.shields.io/badge/Frontier-SQLite_WAL-4479A1?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite">
    <img src="https://img.shields.io/badge/License-MIT-success?style=flat-square" alt="MIT">
  </p>

  <p align="center">
    A production-grade intelligence harvesting and data engineering platform (formerly <em>Horus News Harvester</em>) built for NLP researchers, social network analysts, and computational journalists. <strong>scrap-anything</strong> automates multi-portal news discovery across 118 cataloged Indonesian outlets, extracts clean long-form bodies via domain-specific rule matching and WordPress REST APIs, mines social discourse on YouTube and Twitter/X, enforces crash-proof SQLite WAL frontier queues, and exports downstream corpora to Parquet, DuckDB, SQLite, and NusaBERT DAPT formats.
  </p>
</div>

## Tech Stack

![Python](https://img.shields.io/badge/python-3670A0?style=for-the-badge&logo=python&logoColor=ffdd54)
![Git](https://img.shields.io/badge/git-%23F05033.svg?style=for-the-badge&logo=git&logoColor=white)
![Markdown](https://img.shields.io/badge/markdown-%23000000.svg?style=for-the-badge&logo=markdown&logoColor=white)
![Pandas](https://img.shields.io/badge/pandas-%23150458.svg?style=for-the-badge&logo=pandas&logoColor=white)

## Core Capabilities

### 1. Declarative Topic Taxonomy
Define custom multi-axis monitoring configurations in YAML under `config/topics/<id>.yaml`. Topics specify keyword hierarchies, geographic boundaries, output destinations, and automated portal routing presets validated strictly through Pydantic v2.

### 2. Cataloged 118-Portal Auto-Routing
Topic presets resolve against the 118-outlet registry in `config/portals_catalog.json`. For the 93 outlets fingerprinted in `config/portal_fingerprints.json`, the crawler goes straight to known XML sitemaps (including `.xml.gz` decompression) and WordPress REST API endpoints (`/wp-json/wp/v2/posts`):
* `national_wire`: Primary national news hubs including Antara, Detik, Kompas, CNN Indonesia, Tempo, Republika, Jawa Pos, and Tribunnews.
* `regional_epicenters`: Regional newspapers and provincial leaders including Kalteng Pos, Riau Pos, Pontianak Post, Jambi Ekspres, Sumeks, BeritaJatim, Bali Post, and Niaga Asia.
* `investigative_environment`: Specialized environmental investigative desks including Mongabay Indonesia, Betahita, Forest Digest, and Project Multatuli.
* `all_66_catalog`: Legacy preset of the original 66 Indonesian media outlets.
* `expanded_catalog`: The full 118-portal catalog (original 66 plus regional, economy, and community additions).

### 3. Rule-Based Extraction and Unpacking
Generic HTML scrapers frequently lose article bodies when encountering complex JavaScript layouts. `scrap-anything` resolves this via two strategies configured in `config/extraction_rules.json`:
* Next.js Data Unpacking: Extracts raw JSON payloads directly from `__NEXT_DATA__` script blocks (such as Jawa Pos article state) with zero browser overhead.
* Domain-Specific XPath Rules: Targeted DOM containers for high-traffic portals like Detik (`//article`) and Kompas (`//div[contains(@class,'read__content')]`), preventing fragment truncation and capturing full multi-thousand-character narratives.
* WordPress REST Fast Path: Reads structured posts directly from REST endpoints, reducing payload size by over 80 percent compared to full HTML DOM rendering.

### 4. Multi-Channel Social Discourse Harvesting
Beyond static news websites, `scrap-anything` ingests related public discourse from social platforms:
* YouTube InnerTube Transport: Discovers topic-relevant videos and extracts deep nested comment threads and replies using authenticated InnerTube calls, SAPISIDHASH signing, configurable video concurrency, and request pacing.
* Twitter / X GraphQL Gateway: Performs keyword search and handle timeline extraction through Twitter Web GraphQL APIs with automated session token extraction from local Firefox browser profiles.

### 5. Resilient Concurrency and Quality Control
* Per-Domain Throttling: Domains listed in `SLOW_PORTAL_DOMAINS` (self-hosted WordPress and low-resource VPS portals) get a fixed per-domain semaphore of 2 concurrent requests with a short delay after each, while CDN-backed portals run at the full socket concurrency.
* Shape-Based Quality Tagging: Classifies each extracted body as an article, a reader envelope, a chrome-only page, a CDN error page, an ad-interleaved body, or a photo caption, and tags `quality` from that shape instead of its length. Rejected shapes (envelope, chrome, error page) never reach a record; they land on the frontier as `Content shape rejected` and are marked terminal.
* Crash-Resilient SQLite WAL Frontier: Tracks pending, in-progress, completed, and failed URLs in dedicated SQLite databases with 60-second busy timeouts and batch commit buffering. Terminal failures (HTTP 404, rejected shape) are written once with `retry_count = 3` and are not handed out again.

### 6. Downstream Analytical Export
Convert raw line-delimited JSONL feeds into optimized analytical storage formats:
* SQLite Analytical Store: Relational schema indexed for rapid multi-channel joins.
* Apache Parquet: Compressed columnar files partitioned by sport or topic.
* DuckDB: High-performance analytical database for ad-hoc SQL aggregation.
* NusaBERT DAPT Corpus: Sanitized sentence-segmented text corpus for Domain-Adaptive Pretraining with masked language modeling.

## Installation

### Prerequisites
* Python 3.9 or higher
* Git

```bash
git clone https://github.com/ababilkhoerulimam/scrap-anything.git
cd scrap-anything
pip install -e ".[all]"
```

The install also registers `horus` and `nnih` as aliases for `python cli.py`. Run every command from the repository root: configuration (`config/`) and output (`data/`) paths are resolved relative to the working directory.

## CLI Usage Reference

### Topic Management

List all configured intelligence topics:

```bash
python cli.py topic list
```

Initialize a new topic configuration:

```bash
python cli.py topic init food_estate
```

Validate topic syntax and verify portal endpoint connectivity:

```bash
python cli.py topic validate food_estate
```

### News Harvesting

Run historical backfill and active topic harvesting:

```bash
# Harvest topic using multi-process engine
python cli.py topic harvest --topic karhutla --cores 2 --concurrency 25

# Harvest with date range constraints
python cli.py topic harvest --topic ikn --days 90 --resume

# Requeue dead frontier rows before starting workers
python cli.py topic harvest --topic ikn --resume --retry-failed

# Inspect crawl queue and portal breakdown statistics
python cli.py topic harvest --topic sports --stats
```

### Historical news backfill

Use the topic backfill for Indonesian news published in an inclusive date
range (WIB). Archive adapters come from `config/portal_archives.json`; each
portal entry lists its dated index template, article pattern, and pagination
cap (detik, liputan6, kompas, cnnindonesia, okezone, republika). Index pages
paginate until a page adds no new links or the portal cap is reached. The
topic configuration supplies the article keywords and default portal
selection. Use repeatable portal flags to narrow the run.

```bash
python cli.py topic backfill --topic prabowo --start-date 2024-10-20 --end-date 2026-12-25 --portal detik.com --portal liputan6.com --archive-query demo --archive-query "unjuk rasa"
```

Archive query terms discover extra headlines, for example protest headlines
that omit a person's name. The extracted article still needs a topic keyword.

Use `--archive-include-unmatched` to fetch every eligible article link from
dated index pages and match the topic against the extracted title and body.
This can increase the number of article requests substantially.

Use `--resume` on the first run and subsequent runs with the same output and
topic settings to checkpoint completed discovery and article work in
`<dataset stem>.state/`. Completed discovery portals, archive index jobs, and
imported sources are skipped on resume, while failed fetches remain eligible
for another attempt. Each run writes `<dataset stem>.heartbeat.json` and logs
`backfill stage=` progress lines.
When a URL carrying `page=all` or `single=1` yields no content, backfill
retries the bare URL without those parameters; harvest does the same when the
fetch returns 404. `--ignore-robots` skips the robots.txt permission check but
keeps portal rate-limit pacing. `--prefilter-candidates` drops `wordpress` and
`sitemap` candidates whose title or URL slug does not match the topic/archive
keywords before fetching articles; dropped candidates are counted in
`candidates_filtered` in the report.
Use `--audit-out audit.jsonl` to record each candidate's discovery sources,
fetch attempts, extraction outcome, reuse, and final corpus membership.

Add repeatable `--query` flags to search Google News RSS per portal and term
over the date range; no API key is needed. Use `--no-archive` to run only web
search. You can also import candidate URLs from another search tool using
`--search-results`. Each JSONL line needs a `url` and a `queries` array of
provenance strings.

```bash
python cli.py topic backfill --topic prabowo --start-date 2024-10-20 --end-date 2024-12-31 --no-archive --portal antaranews.com --query "Prabowo" --query "demo mahasiswa Prabowo"
```

The date-specific JSONL stores `discovery_queries` with each article. The
harvester checks the publisher's publication date and deduplicates normalized
URLs and identical bodies. A rerun merges records into the same output. When
discovery has no date, the fetch step reads page metadata (meta tags and
JSON-LD) and each record carries `date_status` (`ok`, `outside_window`, or
`missing`). Every run writes `<dataset>.report.json` beside the dataset with
`by_month`, `by_domain`, `quality`, `date_status`, `date_accuracy`,
`fetch_success_rate`, `archive_coverage`, `archive_days_skipped`,
`content_dupes`, `date_range`, and `content_chars`.

Each registry entry may set `earliest_year`, the oldest year its dated index
still lists. Days before that year are skipped instead of fetched and counted
in `archive_days_skipped`.

Registry entries also declare a `discovery_mode`:
`index` (dated index template, default), `wayback` (CDX CLI candidates),
`wordpress` (full public WP REST enumeration), `sitemap` (sitemap archive
crawl), `google_news` (sharded Google News RSS fallback), or `manual`
(documented gap; `enabled: false` skips all automated discovery). For
`wordpress` and `sitemap` entries, `topic backfill` runs the discovery source
inline before fetching articles. For `google_news` entries it searches using
the topic keywords by default. An explicit `--query` searches the selected
enabled portals with the supplied terms. `--no-archive` disables registry-driven
discovery. Optional registry fields include `wp_api_base`, `sitemap_url`,
`rate_limit_rps`, and `enabled`. `--query-period
month|quarter|year|all` (default `quarter`) shards Google News searches so
portals do not hit the ~100-result cap per query; `--rss-cache-dir <dir>`
caches validated RSS responses per query/window and saves successful publisher
URL resolutions in the same directory (default: `data/state/google_news`).
Feed cache entries for date windows ending in the last two days expire after
15 minutes.
An HTTP 429 pauses Google News requests across windows and reruns until
`Retry-After` expires, or for 60 seconds if Google sends no usable deadline.
The backfill report's `discovery_sources.google_news.by_portal` includes feed
counts, resolved and deferred links, cache hits, and remaining cooldown seconds.
Each source also lists the verification outcomes of the candidates it supplied.
An article discovered by multiple sources contributes to each source's counts.
Other discovery sources can continue while Google News is paused.
Feed items whose title does not match a query term (or at least two words of a
multi-word term) are filtered before publisher URL resolution. Links still
unresolved at the end of a run are persisted as deferred and retried on later
runs; a rate-limited RSS discovery is not marked complete in the backfill
checkpoint.

### Archive coverage audit and Wayback candidates

Run historical URL discovery independently of a topic:

```bash
python cli.py archive discover --all --start-date 1995-01-01 --end-date 2019-12-31 --max-sitemaps 3 --candidate-limit 40 --verify 2 --out data/reports/historical_discovery.jsonl
python cli.py archive discover --portal kompas.com --portal detik.com --start-date 1998-01-01 --end-date 2019-12-31 --index-step 365 --wordpress --verify 8 --related 3 --out data/reports/historical_pilot.jsonl
```

The command reads publisher-declared and common sitemap URLs, including
nested and compressed sitemaps. `--wordpress` samples public post endpoints
by year. Use `--index-step 1` to scan every date supported by its publisher
registry entry, or a larger step for spot checks. `--query` adds date-sharded
Google News RSS searches, and `--seeds` merges candidate JSONL from a prior
run or an external search. Use `--wayback-limit` to look up a bounded number
of exact candidate URLs per portal with an optional independent capture window.
`--related` expands verified publisher pages by one hop. Registry entries with
`discovery_mode: wordpress` or `sitemap` are also queried automatically (use
`--full` to remove the candidate limit while keeping the sitemap and
publisher page limits). `--search-period month|quarter|year` controls the
Google News RSS window size (default `year`); `--rss-cache-dir <dir>` reuses
cached RSS responses and successful resolutions. Per-portal discovery reports
include RSS failures and cooldowns. `--resume` revisits partial RSS results.

Output candidates carry the discovery source and any available date hint.
Verification checks sampled article pages for a publication date and readable
text. URL dates, index dates, and sitemap `lastmod` are insufficient to
verify publication. The sidecar report gives counts and sample results per
portal. Pass the JSONL to `topic backfill --search-results` with the
matching portals and a topic configuration when you need article content.
Rerun the discovery command with the same arguments plus `--resume` to reuse
completed portal checkpoints. `--edition-page` collects public same-portal
PDF links in a separate edition manifest for later processing.

Verify all URLs in one or more manifests without selecting a topic:

```bash
python cli.py archive verify --manifest data/reports/historical_discovery.jsonl --start-date 1995-01-01 --end-date 2019-12-31 --out data/reports/historical_verified.jsonl
```

The command checks publisher dates and extractable article text, using a
Wayback capture from the manifest if needed. SQLite records each completed URL.
Rerun the same command to resume, or add `--retry-failed` to retry transient
network failures. Use `--recheck-missing` after adding a publisher's dateline
format to check URLs that previously lacked a publication date. The output includes per-URL reasons, a summary, an
`.accepted.jsonl` manifest ready for topic backfill, and a `.coverage.csv`
by publisher and year. `no_candidate_evidence` means the
input contained no assignable candidate for that year. An unverified URL date
only contributes to the candidate count.

Summarize per-portal and per-year coverage (including manual/disabled gaps from
the registry) with one command:

```bash
python cli.py archive coverage --manifest data/reports/historical_verified.jsonl --start-date 2025-01-01 --end-date 2026-12-31 --out data/reports/archive_coverage.json
```

Coverage uses inclusive dates. Candidates with no usable date are reported
as `undated_candidates` per portal. Use a different path for `--out` than
any input manifest.

Verification prioritizes in-range date hints. Add `--head-probe` to stop
reading a live page when its complete HTML head declares a publication date
outside the requested window. `--skip-outside-hints` is a separate opt-in
that skips clear out-of-range URL dates when there is no earlier verified
date or known capture. URL dates alone can be misleading, so this shortcut
is disabled by default.

To discover Kompas articles by edition date without a list of individual URLs:

```bash
python cli.py archive kompas-editions --edition-date 1999-03-06 --edition-date 1999-05-03 --capture-end 2002-12-31 --out data/reports/kompas_editions_1999.jsonl
python cli.py archive verify --manifest data/reports/kompas_editions_1999.jsonl --start-date 1999-01-01 --end-date 1999-12-31 --out data/reports/kompas_editions_1999_verified.jsonl
```

Each CDX request is scoped to one legacy edition directory. The report records
any failed queries and editions where the CDX row limit was reached. The
edition date inferred from the URL becomes verified only when it agrees with
the archived publication metadata or the original printed dateline.

Use `--edition-start`, `--edition-end`, and `--step` for a scheduled
sample of dates. Add `--resume --retry-failed` to reuse successful probes and
retry failed ones. Public Solopos catalogs and the day-level coverage report
have their own commands:

```bash
python cli.py archive solopos-years --year 1999 --year 2002 --pages 2 --out data/reports/solopos_catalog.jsonl
python cli.py archive edition-coverage --evidence data/reports/kompas_editions_1999.report.json --evidence data/reports/solopos_catalog.report.json --verified data/reports/kompas_editions_1999_verified.jsonl --start-date 1999-01-01 --end-date 2002-12-31 --out data/reports/edition_coverage.csv
```

The coverage report distinguishes unscanned dates, failed requests, completed
probes, limited samples, and verified articles. Solopos yearly catalog probes
remain year-level evidence, and member-only article bodies require access from
the publisher.

For an accessible local newspaper PDF, install `.[pdf]` for embedded text
or `.[pdf-ocr]` for scans:

```bash
python cli.py archive pdf-edition --pdf issue.pdf --page 3 --publisher Aktual --issue-start 2014-02-01 --issue-end 2014-02-15 --out data/reports/issue_articles.jsonl
```

The default OCR mode uses the embedded text when available and falls back to
OCR for pages with little text. Output includes proposed headlines, body
regions, OCR/embedded-text provenance, and the supplied issue date range.
The `.pages.jsonl` sidecar keeps the original detected text lines and coordinates
for layout review.
Article boundaries and reading order require review, especially on pages
with multiple stories or stories continued on another page.

Audit which portals still serve dated indexes and how far back they reach:

```bash
python scripts/probe_archive_audit.py --tier 1 --out data/reports/archive_audit_t1.json
```

For portals without a registry entry, the probe also tries generic dated-index
templates (`/indeks?date=...`, `/indeks/YYYY/MM/DD`, `/search/YYYY-MM-DD`) and
reports a `suggested_config` when article links match the probed date and the
index does not ignore its date parameter. Disable this with
`--no-template-discovery`.

For portals whose dated index no longer reaches the target years, discover
archived article URLs through the Wayback Machine CDX API and feed the
candidate JSONL into the backfill:

```bash
python cli.py archive wayback --portal kompas.com --start-date 2007-01-01 --end-date 2007-12-31 --out data/raw/wayback_kompas_2007.jsonl
python cli.py topic backfill --topic prabowo --start-date 2007-01-01 --end-date 2007-12-31 --no-archive --search-results data/raw/wayback_kompas_2007.jsonl
```

`archive wayback` uses the portal's `article_regex` from
`config/portal_archives.json`; entries with `discovery_mode: "wayback"` carry
only `article_regex` and are skipped by the dated-index path. Entries marked
`enabled: false` (for example `discovery_mode: "manual"` WAF/paywall portals)
are skipped by every automated discovery path. Pass `--regex`
for portals not in the registry. It sends one CDX request per portal with
`--limit` rows (default 2000) and waits `--delay` seconds between portals.

When the CDX wildcard endpoint is slow or returns 503, look up captures for a
known URL list instead (one URL per line; earliest capture in the range wins):

```bash
python cli.py archive wayback --urls-file data/raw/kompas_candidates.txt --start-date 2007-01-01 --end-date 2007-12-31 --out data/raw/wayback_kompas_2007.jsonl
```

For older news, set the **capture window** in `archive wayback` independently
of the **publication window** in `topic backfill`. A page published in 1998,
for example, may first have been captured several years later. Use known
article URLs from public catalogs or indexes, or use a portal and an
`--regex` matching its historical article paths. Kompas already includes
its legacy `/kompas-cetak/` article pattern:

```bash
python cli.py archive wayback --urls-file data/raw/historical_article_urls.txt --start-date 1998-01-01 --end-date 2005-12-31 --out data/raw/wayback_historical.jsonl
python cli.py topic backfill --topic prabowo --portal kompas.com --start-date 1998-01-01 --end-date 2003-12-31 --wayback-only --workers 1 --search-results data/raw/wayback_historical.jsonl --output data/raw/news/prabowo-historical.jsonl
```

Backfill tries the snapshot if the live article cannot be fetched or fails
article validation. With `--wayback-only` it reads captures directly. Regenerate
older candidate files to include the full timestamp required for replay.
Results retain the publisher URL and add `archive_snapshot_url` and
`archive_captured_at` for rows extracted from a snapshot. The publication
date must come from the page's own metadata, including explicit
`datePublished` or `DC.date.issued` fields, or from a legacy Kompas
`/kompas-cetak/YYMM/DD/…` dateline that agrees with the edition URL. Pages that only have a known
capture date are excluded from the publication window. This path handles
public HTML; scanned newspapers, PDFs, and subscriber-only collections
require separate sources and extraction.

### Social Media Harvesting

Mine public discussions across YouTube and Twitter:

```bash
# Harvest both YouTube videos and Twitter timelines for a topic
python cli.py topic social --topic sports --platform both --limit 50

# Mine YouTube comments with reply nesting
python cli.py topic social --topic karhutla --platform youtube --limit 20
```

### Quality Reporting and Reharvesting

Audit extracted content length distributions and reharvest short fragments:

```bash
# Generate offline yield report across harvested portals
python scripts/report_yield.py --channel news --top 15

# Reharvest low-quality records for a specific domain
python scripts/reharvest_low_quality.py --path data/raw/news/football.jsonl --domain detik.com --merge
```

### Analytical Export and NLP Corpus Generation

Export raw JSONL feeds into analytical stores or pretraining corpora:

```bash
# Export to DuckDB database
python cli.py topic export --topic sports --format duckdb

# Export to partitioned Apache Parquet
python cli.py topic export --topic karhutla --format parquet

# Merge topic JSONL files with URL and content dedup, then write a report
python cli.py topic merge data/raw/news/a.jsonl data/raw/news/b.jsonl -o data/raw/news/merged.jsonl

# Build pre-tokenized corpus for NusaBERT Domain-Adaptive Pretraining
python cli.py topic dapt --topic sports --min-words 50
```

All three export formats share the same 14-column `articles` schema
(`url`, `title`, `content`, `topic`, `portal`, `publish_date`, `archive_date`,
`backend`, `quality`, `content_chars`, `harvested_at`, `discovery_source`,
`date_status`, `schema_version`). Duplicate URLs keep the longer body.

## Repository Structure

```
scrap-anything/
├── backends/
│   ├── curl_impersonate.py      Chrome 124 TLS JA4 impersonation with HTTP/2 keep-alive
│   ├── firefox_cookies.py       Cross-platform Firefox browser profile cookie extractor
│   ├── headless_browser.py      Isolated zero-temp Chromium automation gateway
│   ├── jina_reader.py           Zero-config Markdown extraction through r.jina.ai
│   ├── rss_parser.py            RSS feed parser backend for news channels
│   ├── twitter_graphql.py       Authenticated Twitter Web GraphQL client
│   └── wordpress_rest.py        Native WordPress REST API post content reader
├── channels/
│   ├── __init__.py              Channel registry (get_channel, get_all_channels)
│   ├── base.py                  Channel contract and backend routing semantics
│   ├── innertube.py             InnerTube client transport and request signing
│   ├── portal_news.py           Web news parser and Inertia.js fast-path unpacker
│   ├── social_twitter.py        Twitter timeline and search channel adapter
│   └── social_youtube.py        YouTube video and nested reply harvester
├── config/
│   ├── extraction_rules.json    Verified domain XPath and Next.js extraction rules
│   ├── portal_archives.json     Dated archive index registry per portal
│   ├── portal_fingerprints.json Sitemaps and REST endpoint fingerprints for 93 outlets
│   ├── portals_catalog.json     Comprehensive 118-portal metadata registry
│   ├── sports_targets.yaml      Legacy sports target list (no runtime reader)
│   └── topics/                  Declarative topic YAML definitions (amran, ikn, karhutla, mbg, prabowo, sports)
├── data/
│   ├── analytics/               Analytical export stores (SQLite, Parquet, DuckDB)
│   ├── raw/                     Standardized line-delimited JSONL feeds
│   ├── reports/                 Local discovery, audit, and coverage reports (gitignored)
│   └── state/                   SQLite WAL crawl frontiers and tracking cursors
├── processors/
│   ├── ad_filter.py             Ad and tracker domain filter for news portals
│   ├── archive_registry.py      Data-driven registry of dated archive index pages
│   ├── backfill_checkpoint.py   SQLite resume checkpoint for topic backfills
│   ├── backup.py                Cold storage backup and cloud archive sync
│   ├── cleaner.py               Zero-width stripper, timestamp normalizer, and deduplicator
│   ├── cli_support.py           Shared CLI proxy bootstrap helpers
│   ├── content_policy.py        Shape-to-quality mapping and minimum body length gate
│   ├── content_shape.py         Structural classifier for fetched bodies (article, envelope, chrome, error)
│   ├── crawl_frontier.py        Resumable SQLite WAL queue with in-memory commit buffer
│   ├── dapt.py                  NLP pretraining corpus formatter and text sanitizer
│   ├── date_meta.py             Publication date extraction from meta tags and JSON-LD
│   ├── dedup.py                 Canonical URL/content keys and JSONL merge
│   ├── discovery.py             WordPress REST and tag-page topic discovery sources
│   ├── discovery_sources.py     WordPress REST and sitemap archive candidate discovery
│   ├── domain_policy.py         Per-domain traffic policy and anti-bot circuit breaker
│   ├── exporter.py              Analytical streaming exporter for SQLite, Parquet, and DuckDB
│   ├── extraction_rules.py      Rule-based extraction engine with XPath and Next.js support
│   ├── fetch_pipeline.py        Hierarchical extraction ladder and proxy retry pipeline
│   ├── google_news.py           Google News RSS search and publisher URL resolution
│   ├── http_client.py           Resilient HTTP client with proxy pooling and backoff
│   ├── metrics.py               Multilingual counter parser for view, like, and reply metrics
│   ├── portal_catalog.py        Domain preset resolver and auto-routing engine
│   ├── portal_pacing.py         Slow-portal domain pacing registry
│   ├── record_writer.py         Canonical JSONL record sink with quality thresholding
│   ├── report.py                Dataset report written next to every JSONL output
│   ├── session_store.py         Per-domain cookie session storage
│   ├── sqlite_util.py           Shared SQLite WAL connection utilities
│   ├── topic_config.py          Pydantic v2 declarative topic validation schema
│   ├── tweet_normalizer.py      Twitter payload mapping to canonical harvest records
│   ├── url_filters.py           Article versus listing page URL classifier
│   ├── wayback.py               Wayback Machine CDX discovery for historical backfills
│   ├── worker_loop.py           Multi-core async queue dispatch loop with domain semaphores
│   └── youtube_normalizer.py    YouTube payload mapping to video and comment records
├── scripts/
│   ├── archive_coverage.py      Per-portal and per-year archive coverage summary
│   ├── backfill_titles.py       Backfill missing article titles from stored reader envelopes
│   ├── bench_social.py          Throughput benchmark for the YouTube harvest path
│   ├── bench_videos.py          Video-level concurrency benchmark for the YouTube harvester
│   ├── discover_catalog_portals.py Catalog endpoint discovery and health auditor
│   ├── edition_coverage.py      Edition query and verified-article coverage report
│   ├── fingerprint_portals.py   Fingerprint generator for Indonesian media outlets
│   ├── historical_discovery.py  Reusable historical URL discovery and date sampling
│   ├── historical_verification.py Historical candidate manifest verification journal
│   ├── kompas_editions.py       Wayback enumeration of Kompas legacy edition paths
│   ├── normalize_corpus.py      Re-apply current cleaning and shape rules across saved JSONL corpora
│   ├── pdf_editions.py          Article candidate extraction from local newspaper PDFs
│   ├── probe_archive_audit.py   Lightweight archive audit probe for news portals
│   ├── probe_extraction.py      Live extraction probe for one domain's recent URLs
│   ├── reharvest_low_quality.py Targeted reharvesting engine for truncated articles
│   ├── report_yield.py          Harvest yield and content length analytical reporter
│   ├── sitemap_backfill.py      Multi-process historical sitemap and date archive harvester
│   ├── social_harvester.py      Social harvesting orchestrator for YouTube and Twitter
│   ├── solopos_archive.py       Solopos Pusat Data listing discovery
│   ├── topic_backfill.py        Historical discovery and backfill for any topic
│   └── topic_harvester.py       Topic-agnostic 2-core and 4-core multi-process harvester
├── tests/                       Comprehensive test suite (736 unit and integration tests)
├── cli.py                       Unified command line interface
├── CLAUDE.md                    Developer guidance and architectural invariants
├── doctor.py                    Dependency and channel health diagnostics
├── logo.png                     scrap-anything visual emblem
└── pyproject.toml               PEP 621 package specification and entrypoint definitions
```

## Running Tests

Execute the complete test suite:

```bash
python -m unittest discover tests
```

All 736 unit and integration tests must pass before committing changes.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
