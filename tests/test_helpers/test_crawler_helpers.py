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
fetch_response = crawler.fetch_response
normalize_url = crawler.normalize_url
read_response_body = crawler.read_response_body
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

    def test_read_response_body_stops_at_the_size_limit(self):
        remaining_chunks = []

        def chunks():
            yield b"1234"
            yield b"56"
            remaining_chunks.append("read")
            yield b"more"

        response = Mock()
        response.iter_content.return_value = chunks()

        body = read_response_body(response, max_bytes=5)

        self.assertIsNone(body)
        self.assertEqual(remaining_chunks, [])

    def test_fetch_response_retries_network_errors_and_server_errors(self):
        response = Mock(
            status_code=200,
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
        )
        response.iter_content.return_value = [b"page"]
        timestamps = {}

        with (
            patch(
                "crawler.requests.get",
                side_effect=[
                    crawler.requests.exceptions.Timeout("timed out"),
                    Mock(status_code=503),
                    response,
                ],
            ) as get,
            patch("crawler.time.sleep") as sleep,
        ):
            result, body = fetch_response(
                "https://example.org/page",
                retries=2,
                politeness_delay=0,
                timeout=2.5,
                domain_timestamps=timestamps,
                max_response_bytes=10,
            )

        self.assertIs(result, response)
        self.assertEqual(body, b"page")
        self.assertEqual(get.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(get.call_args.kwargs["timeout"], 2.5)
        self.assertTrue(get.call_args.kwargs["stream"])

    def test_fetch_response_does_not_retry_permanent_http_failures(self):
        response = Mock(status_code=404)
        with (
            patch("crawler.requests.get", return_value=response) as get,
            patch("crawler.time.sleep") as sleep,
        ):
            result, body = fetch_response(
                "https://example.org/missing",
                retries=3,
                politeness_delay=0,
                domain_timestamps={},
                max_response_bytes=100,
            )

        self.assertIs(result, response)
        self.assertIsNone(body)
        get.assert_called_once()
        sleep.assert_not_called()

    def test_host_delay_waits_only_for_the_remaining_interval(self):
        with (
            patch("crawler.time.monotonic", return_value=5.0),
            patch("crawler.time.sleep") as sleep,
        ):
            crawler.wait_for_host("example.org", {"example.org": 4.0}, delay=3.0)

        sleep.assert_called_once_with(2.0)

    def test_crawl_does_not_follow_links_beyond_max_depth(self):
        page = Mock(
            status_code=200,
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
        )
        page.iter_content.return_value = [
            (
                "<html><title>Root</title><body>"
                + "Useful searchable page content. " * 8
                + '<a href="/child">child</a></body></html>'
            ).encode()
        ]

        with (
            patch("crawler.get_db", return_value=Mock()),
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.requests.get", return_value=page) as get,
        ):
            crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=2,
                max_depth=0,
                politeness_delay=0,
            )

        get.assert_called_once()

    def test_robots_http_statuses_map_to_expected_access_rules(self):
        for status, expected in ((403, False), (404, True)):
            with self.subTest(status=status):
                response = Mock(status_code=status, text="")
                url = f"https://robots-{status}.example.test/page"
                with patch("crawler.requests.get", return_value=response) as get:
                    self.assertEqual(can_fetch(url, "TestBot"), expected)
                    get.assert_called_once()

    def test_oversized_robots_file_fails_closed(self):
        response = Mock(
            status_code=200,
            headers={"Content-Type": "text/plain"},
            encoding="utf-8",
        )
        response.iter_content.return_value = [b"robots file is too large"]

        with patch("crawler.requests.get", return_value=response) as get:
            allowed = can_fetch(
                "https://robots-large.example.test/page",
                "TestBot",
                politeness_delay=0,
                max_response_bytes=4,
            )

        self.assertFalse(allowed)
        self.assertTrue(get.call_args.kwargs["stream"])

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
            response = Mock(
                status_code=200,
                headers={"Content-Type": "text/html"},
                encoding="utf-8",
                is_redirect=False,
                is_permanent_redirect=False,
            )
            response.iter_content.return_value = [pages[url].encode()]
            return response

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
                politeness_delay=0,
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
