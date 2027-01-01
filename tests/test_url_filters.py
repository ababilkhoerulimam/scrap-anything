"""URL classification and the listing-page gate in discovery and fetch."""

import asyncio
import unittest

from processors.fetch_pipeline import fetch_article
from processors.url_filters import (
    ARTICLE,
    LISTING,
    REASON_LISTING_PAGE,
    UNKNOWN,
    classify_url,
    is_listing_url,
    strip_single_page_params,
)


class ClassifyUrlTests(unittest.TestCase):
    def test_tag_pages_are_listing(self):
        self.assertEqual(classify_url("https://www.tvonenews.com/tag/amran-sulaiman"), LISTING)
        self.assertEqual(classify_url("https://www.tvonenews.com/tag/andi-amran-sulaiman"), LISTING)

    def test_index_category_search_are_listing(self):
        for url in (
            "https://news.detik.com/indeks?date=12/26/2025",
            "https://www.liputan6.com/indeks/2026/01/02",
            "https://www.kompas.com/kategori/berita",
            "https://x.example.com/category/politik",
            "https://x.example.com/search?q=amran",
            "https://x.example.com/page/2",
            "https://x.example.com/",
            "https://x.example.com",
        ):
            self.assertEqual(classify_url(url), LISTING, url)

    def test_listing_query_parameters_are_listing(self):
        for url in (
            "https://x.example.com/politik?page=2",
            "https://x.example.com/berita?paged=3",
            "https://x.example.com/daftar?search=amran",
            "https://x.example.com/?s=amran",
            "https://x.example.com/topik-utama?q=amran",
            "https://x.example.com/topik-utama?page=2",
        ):
            self.assertEqual(classify_url(url), LISTING, url)

    def test_article_query_parameters_do_not_trigger_listing(self):
        for url in (
            "https://bola.kompas.com/read/2026/10/19/120000/timnas-menang?page=all",
            "https://www.tribunnews.com/superskor/2026/10/19/jadwal-liga-1?page=all",
            "https://news.detik.com/berita/d-8278833/judul?utm_source=x&fbclid=abc",
            "https://x.example.com/2026/01/02/judul?utm_medium=social",
        ):
            self.assertEqual(classify_url(url), ARTICLE, url)

    def test_article_pages_are_article(self):
        for url in (
            "https://news.detik.com/berita/d-8278833/bambang-soesatyo-apresiasi-terobosan-mentan-amran-tahun-2025",
            "https://www.liputan6.com/news/read/123456/amran-sulaiman",
            "https://www.kompas.com/tren/read/2026/01/02/123456789/amran",
            "https://fajar.co.id/2026/10/22/judul-artikel/",
            "https://www.balipost.com/news/2026/10/20/590529/Jadwal-Liga.html",
        ):
            self.assertEqual(classify_url(url), ARTICLE, url)

    def test_malformed_urls_are_unknown(self):
        for url in ("", "not a url", "ftp://x.example.com/a", "/relative/path"):
            self.assertEqual(classify_url(url), UNKNOWN, url)
        self.assertFalse(is_listing_url("https://x.example.com/2026/01/02/judul"))


class ListingGateTests(unittest.TestCase):
    def test_fetch_article_rejects_listing_without_touching_backend(self):
        class ExplodingBackend:
            async def fetch_async(self, *args, **kwargs):
                raise AssertionError("listing page must not be fetched")

        class ExplodingChannel:
            def extract(self, *args, **kwargs):
                raise AssertionError("listing page must not be extracted")

        result = asyncio.run(
            fetch_article(
                object(),
                ExplodingBackend(),
                ExplodingChannel(),
                "https://www.tvonenews.com/tag/amran-sulaiman",
                min_content_length=120,
            )
        )
        self.assertIsNone(result.content)
        self.assertEqual(result.reason, REASON_LISTING_PAGE)


class StripSinglePageParamsTests(unittest.TestCase):
    def test_removes_single_page_params_and_keeps_other_query(self):
        self.assertEqual(
            strip_single_page_params("https://www.liputan6.com/news/read/123/a?page=all&utm_source=x"),
            "https://www.liputan6.com/news/read/123/a?utm_source=x",
        )
        self.assertEqual(
            strip_single_page_params("https://news.detik.com/berita/d-1/a?single=1"),
            "https://news.detik.com/berita/d-1/a",
        )

    def test_leaves_other_urls_unchanged(self):
        for url in (
            "https://news.detik.com/berita/d-1/a",
            "https://news.detik.com/berita/d-1/a?page=2",
            "https://news.detik.com/berita/d-1/a?single=2",
        ):
            self.assertEqual(strip_single_page_params(url), url)


if __name__ == "__main__":
    unittest.main()
