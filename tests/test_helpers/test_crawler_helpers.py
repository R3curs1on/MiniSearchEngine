import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from bs4 import BeautifulSoup


crawler_path = Path(__file__).resolve().parents[2] / "scripts" / "python" / "crawler.py"
sys.path.insert(0, str(crawler_path.parent))
crawler_spec = importlib.util.spec_from_file_location("crawler", crawler_path)
if crawler_spec is None or crawler_spec.loader is None:
    raise RuntimeError(f"Could not load crawler module from {crawler_path}")
crawler = importlib.util.module_from_spec(crawler_spec)
sys.modules["crawler"] = crawler
crawler_spec.loader.exec_module(crawler)

allowed_domain_links = crawler.allowed_domain_links
can_fetch = crawler.can_fetch
crawl = crawler.crawl
extract_text = crawler.extract_text
normalize_url = crawler.normalize_url
wikipedia_article_url = crawler.wikipedia_article_url


class CrawlerHelperTests(unittest.TestCase):
    def test_wikipedia_article_url_filters_namespaces(self):
        self.assertEqual(
            wikipedia_article_url("https://en.wikipedia.org/wiki/Search_engine"),
            "https://en.wikipedia.org/wiki/Search_engine",
        )
        self.assertIsNone(wikipedia_article_url("https://en.wikipedia.org/wiki/Category:Search_engines"))

    def test_wikipedia_links_only_keep_article_paths(self):
        html = """
        <html><body>
            <a href="/wiki/Information_retrieval">good</a>
            <a href="/wiki/File:Example.jpg">bad</a>
            <a href="/w/index.php?title=Search">bad</a>
        </body></html>
        """
        soup = BeautifulSoup(html, "lxml")

        links = allowed_domain_links(
            "https://en.wikipedia.org/wiki/Main_Page",
            soup,
            {"wikipedia.org"},
        )

        self.assertEqual(links, ["https://en.wikipedia.org/wiki/Information_retrieval"])

    def test_links_include_allowed_domains_and_reject_unlisted_hosts(self):
        html = """
        <html><body>
            <a href="https://news.example.org/story#top">allowed subdomain</a>
            <a href="https://example.org.evil.test/story">unlisted host</a>
            <a href="https://outside.test/story">unlisted domain</a>
        </body></html>
        """
        soup = BeautifulSoup(html, "lxml")

        links = allowed_domain_links(
            "https://example.org/",
            soup,
            {"example.org"},
        )

        self.assertEqual(links, ["https://news.example.org/story"])

    def test_normalize_url_removes_fragments_and_rejects_non_web_urls(self):
        self.assertEqual(
            normalize_url("HTTPS://Example.org/page#section"),
            "https://example.org/page",
        )
        self.assertEqual(
            normalize_url("https://example.org:443/page"),
            "https://example.org/page",
        )
        self.assertIsNone(normalize_url("mailto:hello@example.org"))
        self.assertIsNone(normalize_url("https://[::1"))

    def test_normalize_url_removes_tracking_parameters_only(self):
        self.assertEqual(
            normalize_url(
                "https://Example.org/search?q=red%20fox&utm_source=mail"
                "&page=2&FBCLID=click-id&gclid=ad-id#results"
            ),
            "https://example.org/search?q=red%20fox&page=2",
        )

    def test_robots_http_statuses_map_to_expected_access_rules(self):
        for status, expected in ((403, False), (404, True)):
            with self.subTest(status=status):
                response = Mock(status_code=status, text="")
                url = f"https://robots-{status}.example.test/page"
                with patch("crawler.requests.get", return_value=response):
                    self.assertEqual(can_fetch(url, "TestBot"), expected)

    def test_crawl_starts_from_multiple_seeds_and_follows_allowed_domains(self):
        page_text = "Useful searchable page content. " * 8
        pages = {
            "https://example.org/": (
                f'<html><title>First</title><body>{page_text}'
                '<a href="https://another.test/page">allowed</a>'
                '<a href="https://outside.test/page">not allowed</a>'
                "</body></html>"
            ),
            "https://another.test/": (
                f"<html><title>Second</title><body>{page_text}</body></html>"
            ),
            "https://another.test/page": (
                f"<html><title>Third</title><body>{page_text}</body></html>"
            ),
        }
        requested_urls = []

        def response_for(url, **_kwargs):
            requested_urls.append(url)
            return Mock(
                status_code=200,
                headers={"Content-Type": "text/html"},
                content=pages[url].encode(),
                apparent_encoding="utf-8",
                encoding="utf-8",
                is_redirect=False,
                is_permanent_redirect=False,
            )

        connection = Mock()
        connection.cursor.return_value.lastrowid = 1

        with (
            patch("crawler.get_db", return_value=connection),
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.requests.get", side_effect=response_for),
        ):
            crawl(
                seed_urls=["https://example.org/", "https://another.test/"],
                allowed_domains={"example.org", "another.test"},
                max_pages=3,
            )

        self.assertEqual(
            requested_urls,
            [
                "https://example.org/",
                "https://another.test/",
                "https://another.test/page",
            ],
        )

    def test_crawl_does_not_follow_redirect_outside_allowlist(self):
        connection = Mock()
        redirect_response = Mock(
            status_code=302,
            headers={"Location": "https://outside.test/page"},
            is_redirect=True,
            is_permanent_redirect=False,
        )

        with (
            patch("crawler.get_db", return_value=connection),
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.requests.get", return_value=redirect_response) as get,
        ):
            crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=1,
            )

        get.assert_called_once()

    def test_wikipedia_text_prefers_main_content(self):
        html = """
        <html>
          <body>
            <nav>navigation noise</nav>
            <div id="mw-content-text">
              <p>Relevant article text.</p>
              <div class="navbox">footer clutter</div>
            </div>
          </body>
        </html>
        """
        soup = BeautifulSoup(html, "lxml")

        text = extract_text(soup, "https://en.wikipedia.org/wiki/Information_retrieval")

        self.assertIn("Relevant article text.", text)
        self.assertNotIn("navigation noise", text)
        self.assertNotIn("footer clutter", text)


if __name__ == "__main__":
    unittest.main()
