"""Tests for the headline extractor, ordered by the sources it prefers."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from channels.portal_news import extract_title  # noqa: E402

HEADLINE = "Profil Uilliam Barros Pereira, Striker Brasil Andalan Persib Bandung"

OKEZONE_PAGE = f"""<html><head>
<script type="application/ld+json">{{"@type":"NewsArticle","headline":"{HEADLINE}"}}</script>
<meta property="og:title" content="Profil Uilliam Barros Pereira - PAGE ALL : Okezone Bola">
<title>Profil Uilliam Barros Pereira - PAGE ALL : Okezone Bola</title>
</head><body><h1>{HEADLINE}</h1><p>Badan berita.</p></body></html>"""


class ExtractTitleTests(unittest.TestCase):
    def test_jsonld_headline_wins_over_the_tailed_sources(self):
        self.assertEqual(extract_title(OKEZONE_PAGE, "https://bola.okezone.com/a"), HEADLINE)

    def test_h1_is_used_when_the_page_has_no_jsonld(self):
        html = f"<html><body><h1>{HEADLINE}</h1></body></html>"

        self.assertEqual(extract_title(html, "https://bola.okezone.com/a"), HEADLINE)

    def test_og_title_drops_the_page_all_tail(self):
        html = (
            '<html><head><meta property="og:title" '
            'content="Profil Uilliam Barros Pereira - PAGE ALL : Okezone Bola">'
            "</head></html>"
        )

        self.assertEqual(extract_title(html, "https://bola.okezone.com/a"), "Profil Uilliam Barros Pereira")

    def test_og_title_is_read_when_content_comes_first(self):
        html = (
            '<html><head><meta content="Persib Menang Lagi | detikSport" '
            'property="og:title"></head></html>'
        )

        self.assertEqual(extract_title(html, "https://sport.detik.com/a"), "Persib Menang Lagi")

    def test_title_tag_drops_the_site_name(self):
        html = "<html><head><title>Persib Menang Lagi | jawapos.com</title></head></html>"

        self.assertEqual(extract_title(html, "https://www.jawapos.com/a"), "Persib Menang Lagi")

    def test_a_score_separated_by_a_dash_survives(self):
        html = "<html><head><title>Persib vs Persija - 2-1 | jawapos.com</title></head></html>"

        self.assertEqual(extract_title(html, "https://www.jawapos.com/a"), "Persib vs Persija - 2-1")

    def test_a_tail_that_is_not_the_site_is_kept(self):
        html = "<html><head><title>Persib vs Persija - 2-1</title></head></html>"

        self.assertEqual(extract_title(html, "https://www.jawapos.com/a"), "Persib vs Persija - 2-1")

    def test_jsonld_graph_is_searched(self):
        html = (
            '<html><head><script type="application/ld+json">'
            '{"@context":"https://schema.org","@graph":['
            '{"@type":"WebSite","name":"Portal"},'
            '{"@type":"NewsArticle","headline":"Judul dari graph"}]}'
            "</script></head></html>"
        )

        self.assertEqual(extract_title(html, "https://example.com/a"), "Judul dari graph")

    def test_malformed_jsonld_falls_through_to_the_next_source(self):
        html = (
            '<html><head><script type="application/ld+json">{not json}</script>'
            f"</head><body><h1>{HEADLINE}</h1></body></html>"
        )

        self.assertEqual(extract_title(html, "https://example.com/a"), HEADLINE)

    def test_entities_and_inner_tags_are_flattened(self):
        html = "<html><head><title>Persib &amp; Persija <b>Seri</b></title></head></html>"

        self.assertEqual(extract_title(html), "Persib & Persija Seri")

    def test_empty_html_returns_empty(self):
        self.assertEqual(extract_title(""), "")

    def test_the_title_is_not_the_body(self):
        body = "Kalimat pertama badan berita yang panjang dan tidak sama dengan judul."

        self.assertNotEqual(extract_title(OKEZONE_PAGE, "https://bola.okezone.com/a"), body)


if __name__ == "__main__":
    unittest.main()
