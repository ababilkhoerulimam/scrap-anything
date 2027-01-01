# Rencana Implementasi Discovery untuk 112 Portal Sisa

Dokumen perencanaan fitur discovery arsip bertingkat untuk portal di katalog
`config/portals_catalog.json` yang belum punya adapter indeks tanggal.

## Latar Belakang

- Katalog berisi **118 portal**.
- Baru **6 portal** yang punya adapter indeks tanggal otomatis di
  `config/portal_archives.json`: detik.com, liputan6.com, kompas.com,
  cnnindonesia.com, okezone.com, republika.co.id.
- **5 portal** punya entri `discovery_mode: wayback` (tvonenews.com,
  tribunnews.com, jawapos.com, suara.com, sindonews.com), tapi butuh feed
  `--search-results` dan CDX wildcard sedang 503.
- **112 portal sisanya** belum punya jalur discovery arsip otomatis.
- Fingerprint (`config/portal_fingerprints.json`, 93 portal):
  - 53 `sitemap_only`, 13 `archive_query`, 12 `wordpress_rest`,
    10 `generic_html`, 3 `monthly_sitemap`, 2 `heavy_waf`
  - 76 portal punya sitemap aktif.
- Target rentang acuan: **2025-01-06 s.d. 2026-12-31** (bisa dipakai untuk
  rentang lain).

## Tujuan & Metrik Keberhasilan

- Semua 118 portal punya `discovery_mode` eksplisit di config.
- ≥ 80% portal non-API menghasilkan minimal 1 kandidat terverifikasi pada
  rentang target.
- Akurasi tanggal (`date_status=ok`) ≥ 95% pada hasil backfill.
- 0 pelanggaran robots.txt; rate limit wajar per domain.

## Arsitektur

Alur: **klasifikasi → discovery per mode → verifikasi → backfill → laporan**.

1. **Klasifikasi**: hasil probe (`scripts/probe_archive_audit.py`) +
   fingerprint menentukan `discovery_mode` tiap portal.
2. **Discovery**: setiap mode menghasilkan candidate JSONL dengan format
   `{"url": ..., "queries": [...], "date_hint": "YYYY-MM-DD"}` (kompatibel
   `topic backfill --search-results`).
3. **Verifikasi**: `archive verify` (`scripts/historical_verification.py`)
   mengecek tanggal terbit asli dari meta/JSON-LD dan isi artikel.
4. **Backfill**: `topic backfill --search-results <accepted.jsonl>` mengambil
   isi artikel + filter keyword topik.
5. **Laporan**: report per portal/tahun + ringkasan coverage.

### Perluasan config

`config/portal_archives.json` (atau registry baru `config/portal_discovery.json`)
per domain:

```json
{
  "example.com": {
    "discovery_mode": "wordpress | sitemap | index | google_news | wayback | manual",
    "earliest_year": 2025,
    "article_regex": "/berita/[0-9]+/",
    "template_url": "https://example.com/indeks/{day:%Y/%m/%d}?page={page}",
    "wp_api_base": "https://example.com/wp-json/",
    "sitemap_url": "https://example.com/sitemap_index.xml",
    "rate_limit_rps": 1.0,
    "max_pages": 10,
    "enabled": true,
    "note": "alasan bila manual/disabled"
  }
}
```

Perubahan kode yang dibutuhkan di `processors/archive_registry.py`:
- `ArchiveSpec` (`processors/archive_registry.py:42`) ditambah field
  `wp_api_base`, `sitemap_url`, `rate_limit_rps`, `enabled`.
- `load_archive_registry` (`:78`) menerima `discovery_mode` baru selain
  `index`/`wayback` (sekarang dibatasi di sekitar baris 97).

---

## 1. WP REST Full Enumeration

**Masalah sekarang**
- `scripts/historical_discovery.py:217` `wordpress_candidates()` cuma ambil
  **1 halaman × 30 post per tahun** (sampling), bukan enumerasi penuh.
- Hanya 12 portal ter-fingerprint `wordpress_rest`, tapi portal WordPress lain
  bisa dideteksi saat runtime.

**Desain**
- Fungsi baru `discover_wordpress(domain, start, end, base_url=None, per_page=100, max_pages=None, fetcher=None)`
  di modul baru `processors/discovery_sources.py`:
  - cek `GET {base}/wp-json/` → pastikan route `/wp/v2/posts` ada.
  - pecah rentang per bulan (`after=YYYY-MM-01T00:00:00`, `before=...`),
    `orderby=date&order=asc&per_page=100&_fields=link,date,id`.
  - loop `page=1..N` sampai hasil < `per_page` atau HTTP 400 (`rest_post_invalid_page_number`).
  - hormati `robots.txt` dan `rate_limit_rps`; timeout dan retry terbatas.
  - keluarkan `{url, queries: ["wordpress:<base>"], date_hint: date}`.
- CLI: `python cli.py archive discover --portal X --wordpress-full` (opsi baru)
  atau otomatis saat `discovery_mode: wordpress`.
- Integrasi `topic backfill`: bila portal punya `discovery_mode: wordpress`,
  jalankan discovery inline sebelum fetch artikel (mirip `archive_jobs` di
  `scripts/topic_backfill.py:74`).

**Tes**
- Mock 2 halaman JSON + halaman terakhir < `per_page`.
- Mock HTTP 400 di page berikutnya → berhenti normal.
- Portal tanpa `/wp/v2/posts` → 0 kandidat tanpa error.
- Unit test `date` parsing dan dedup URL.

**Kriteria selesai**
- Semua portal `wordpress_rest` (≥12) menghasilkan kandidat 2025–2026 lengkap
  (bukan sampel 30/tahun), terverifikasi lewat `archive verify`.

---

## 2. Sitemap Archive Crawler

**Masalah sekarang**
- `sitemap_candidates()` (`scripts/historical_discovery.py:164`) sudah membaca
  robots.txt, sitemap index, dan gzip, tapi:
  - default `--max-sitemaps 8` dan `--candidate-limit 500` → sampling.
  - belum memprioritaskan child sitemap berdasarkan tahun/bulan target secara
    ketat.
  - `lastmod` sitemap bisa tanggal update, bukan tanggal terbit.

**Desain**
- Fungsi `discover_sitemap(domain, start, end, max_sitemaps=..., sitemap_url=None)`
  di `processors/discovery_sources.py`:
  - mulai dari `sitemap_url` di config atau `Sitemap:` di robots.txt +
    kandidat umum (`/sitemap.xml`, `/sitemap_index.xml`, `/wp-sitemap.xml`,
    `/news-sitemap.xml`).
  - telusuri `sitemapindex` rekursif (batas depth 2), prioritas child yang
    path-nya memuat tahun/bulan target atau `lastmod` di rentang.
  - `urlset`: ambil `loc`, `news:publication_date`, `lastmod`; filter host,
    `article_regex`, dan buang listing URL (`is_listing_url`).
  - `date_hint` dari `publication_date` atau pola tanggal di URL.
- Mode registry `discovery_mode: sitemap`; dukung override `sitemap_url`.
- Wajib lanjut ke `archive verify` sebelum backfill karena `lastmod` tidak bisa
  dipercaya sebagai tanggal terbit.

**Tes**
- Fixture sitemap index + child bulanan + gzip.
- Filter rentang tanggal dan prioritas child.
- Dedup lintas child sitemap.

**Kriteria selesai**
- ≥ 50 dari 76 portal bersitemap aktif menghasilkan kandidat terverifikasi
  untuk 2025–2026.

---

## 3. Dated Index Adapters

**Masalah sekarang**
- `config/portal_archives.json` hanya berisi 6 adapter `index`; 13 portal
  ter-fingerprint `archive_query` belum terdaftar.
- `probe_archive_audit.py` hanya menguji template yang sudah ada di registry.

**Desain**
- Perluas `scripts/probe_archive_audit.py` agar bisa mencoba kandidat template
  umum untuk portal tanpa spec:
  - `/indeks?date={YYYY-MM-DD}`, `/indeks/{YYYY}/{MM}/{DD}`, `?date=MM/DD/YYYY`
  - validasi link artikel harus cocok tanggal (sudah ada anti-false-positive).
- Hasil probe → tambahkan entry ke `config/portal_archives.json` dengan
  `discovery_mode: index`, `template_url`, `article_regex`, `earliest_year`,
  `max_pages`, `date_in_url`, `method`/`form_template`.
- Setelah terdaftar, `topic backfill` otomatis memakainya lewat
  `archive_jobs` (`scripts/topic_backfill.py:74`) dan `discover_archive_pages`
  (`processors/discovery.py:341`).

**Tes**
- Loader registry menolak entry invalid, menerima `earliest_year`.
- `archive_jobs` skip hari sebelum `earliest_year`.
- Probe mendeteksi index yang mengabaikan parameter tanggal (false positive).

**Kriteria selesai**
- Semua portal `archive_query` yang indeksnya masih hidup punya entry adapter
  terverifikasi dan tercakup `topic backfill` otomatis.

---

## 4. Google News RSS Sharding (Fallback)

**Masalah sekarang**
- `processors/google_news.py` query `site:<domain> <term> after:... before:...`
  dengan batas ~100 hasil per query.
- `topic backfill --query` memakai satu rentang penuh → hasil lama hilang
  (terbukti antaranews.com: 98 hasil semuanya Des 2026 untuk rentang 2 tahun).
- Query RSS dijalankan sekuensial per domain × term.

**Desain**
- Tambah opsi periode di `search_google_news` / `topic backfill`:
  `--query-period month|quarter|year` (default `quarter`), memecah rentang
  menjadi window dan menjalankan query per window.
- Optimasi:
  - cache respons RSS per (query, window) agar rerun murah.
  - batasi `resolve_workers` dan hormati backoff saat 429.
  - dedup URL lintas window sebelum resolve.
- Mode registry `discovery_mode: google_news` untuk portal tanpa WP/sitemap/index.
- Pertahankan hasil saat ini (`mbg_rest_parts`) sebagai baseline; rerun
  bulanan hanya untuk portal yang kena cap 100 hasil per kuartal.

**Tes**
- `build_rss_query` batas tanggal inklusif/eksklusif.
- Sharding window bulan/kuartal menghasilkan query berbeda.
- Dedup dan perilaku error 429.

**Kriteria selesai**
- Tidak ada portal yang kehilangan hasil 2025 karena cap 100 (minimal
  diverifikasi dengan sampel antaranews/tribunnews per kuartal vs per bulan).

---

## 5. WAF / Paywall / API Resmi & Pelaporan

**Masalah sekarang**
- Audit awal: 20 portal "Tidak direkomendasikan / butuh API resmi"
  (kebanyakan WAF/403, tanpa sitemap).
- Belum ada penanda eksplisit di config untuk portal yang sengaja dilewati.

**Desain**
- Untuk portal `heavy_waf`/paywall: isi entry dengan
  `discovery_mode: manual`, `enabled: false`, `note` alasan + alternatif
  (RSS resmi/API berbayar). Jangan ada upaya bypass WAF/CAPTCHA/paywall.
- Tambah ringkasan coverage di report:
  - per portal: jumlah kandidat, terverifikasi, gagal, alasan.
  - per tahun/bulan: cakupan dari `archive discover` + `archive verify`.
- CLI ringkasan: `python cli.py archive coverage --manifest ... --start-date ... --end-date ...`
  (atau perluas `edition-coverage` yang sudah ada).

**Tes**
- Portal `enabled: false` dilewati semua jalur discovery.
- Report coverage menghitung portal manual/API terpisah.

**Kriteria selesai**
- 118/118 portal punya status jelas (mode + enabled + catatan); laporan
  coverage bisa diregenerasi satu perintah.

---

## Urutan Pengerjaan

1. Perluasan skema config + `discovery_mode` (fondasi, kecil).
2. WP REST full enumeration (ROI tertinggi, paling deterministik).
3. Sitemap archive crawler.
4. Dated index adapter + perluasan probe.
5. Google News RSS sharding + integrasi fallback.
6. Pelaporan coverage + penandaan portal manual/API.

## Risiko & Mitigasi

- **Rate limit / 429** (Google News, publisher): delay per domain, retry
  backoff, worker dibatasi, checkpoint resume.
- **Tanggal tidak akurat** (`lastmod`, URL): wajib `archive verify` sebelum
  masuk dataset.
- **Duplikasi subdomain** (mis. regional.kompas.com): normalisasi domain
  `removeprefix("www.")` dan dedup `url_key` (sudah ada).
- **Sitemap besar / tak terbatas**: batas `max_sitemaps`, depth, dan ukuran
  respons (8 MB, sudah ada di `PublicPages`).

## File yang Disentuh

- `processors/archive_registry.py` — field & mode baru
- `processors/discovery_sources.py` (baru) — `discover_wordpress`, `discover_sitemap`
- `processors/google_news.py` — sharding window
- `scripts/historical_discovery.py` — pakai sumber baru + mode full
- `scripts/probe_archive_audit.py` — kandidat template indeks
- `scripts/topic_backfill.py` — integrasi discovery mode per portal
- `config/portal_archives.json` — entry 112 portal
- `tests/test_archive_expansion.py`, `tests/test_historical_discovery.py`,
  `tests/test_wayback.py` — tes baru
- `README.md` — dokumentasi mode & perintah
