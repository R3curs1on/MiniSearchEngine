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

    def test_normalize_url_rejects_urls_too_long_for_mysql_storage(self):
        long_url = "https://example.org/" + "a" * crawler.MAX_URL_LENGTH

        self.assertIsNone(normalize_url(long_url))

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
                request_headers={"If-None-Match": '"etag-1"'},
            )

        self.assertIs(result, response)
        self.assertEqual(body, b"page")
        self.assertEqual(get.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(get.call_args.kwargs["timeout"], 2.5)
        self.assertTrue(get.call_args.kwargs["stream"])
        self.assertEqual(
            get.call_args.kwargs["headers"]["If-None-Match"],
            '"etag-1"',
        )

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
        frontier_item = {
            "id": 1,
            "url_hash": "root",
            "url": "https://example.org/",
            "depth": 0,
            "attempt_count": 1,
            "lease_token": "lease",
        }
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
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=Mock()),
            patch("crawler.enqueue_frontier_urls") as enqueue,
            patch("crawler.claim_next_url", side_effect=[frontier_item, None]),
            patch("crawler.finish_frontier_url"),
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
        self.assertEqual(enqueue.call_count, 1)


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
        frontier_items = [
            {
                "id": index,
                "url_hash": url,
                "url": url,
                "depth": 0 if url.endswith("/") else 1,
                "attempt_count": 1,
                "lease_token": str(index),
            }
            for index, url in enumerate(
                [
                    "https://example.org/",
                    "https://another.test/",
                    "https://another.test/page",
                ],
                1,
            )
        ]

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
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls") as enqueue,
            patch("crawler.claim_next_url", side_effect=frontier_items + [None]),
            patch("crawler.finish_frontier_url"),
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
        self.assertEqual(enqueue.call_count, 4)
        self.assertEqual(
            enqueue.call_args_list[0].args[1],
            ["https://example.org/", "https://another.test/"],
        )
        discovered_urls = enqueue.call_args_list[1].args[1]
        self.assertEqual(discovered_urls, ["https://another.test/page"])

    def test_crawl_does_not_follow_redirect_outside_allowlist(self):
        connection = Mock()
        frontier_item = {
            "id": 1,
            "url_hash": "root",
            "url": "https://example.org/",
            "depth": 0,
            "attempt_count": 1,
            "lease_token": "lease",
        }
        redirect_response = Mock(
            status_code=302,
            headers={"Location": "https://outside.test/page"},
            is_redirect=True,
            is_permanent_redirect=False,
        )

        with (
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls") as enqueue,
            patch("crawler.claim_next_url", side_effect=[frontier_item, None]),
            patch("crawler.finish_frontier_url"),
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.requests.get", return_value=redirect_response) as get,
        ):
            crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=1,
            )

        get.assert_called_once()
        enqueue.assert_called_once_with(connection, ["https://example.org/"])

    def test_claim_next_url_returns_none_when_no_frontier_row_is_due(self):
        connection = Mock()
        cursor = connection.cursor.return_value
        cursor.rowcount = 0

        result = crawler.claim_next_url(connection)

        self.assertIsNone(result)
        connection.commit.assert_called_once()
        cursor.execute.assert_called_once()
        self.assertIn("lease_expires_at <= CURRENT_TIMESTAMP", cursor.execute.call_args.args[0])
        self.assertIn("'done', 'failed', 'blocked', 'skipped'", cursor.execute.call_args.args[0])

    def test_enqueue_frontier_urls_normalizes_urls_and_records_discovery(self):
        connection = Mock()

        crawler.enqueue_frontier_urls(
            connection,
            ["HTTPS://Example.org/page#section?ignored=fragment"],
            discovered_from="https://example.org/",
            depth=2,
        )

        rows = connection.cursor.return_value.executemany.call_args.args[1]
        self.assertEqual(
            rows,
            [(
                crawler.url_hash("https://example.org/page"),
                "https://example.org/page",
                "example.org",
                2,
                "https://example.org/",
            )],
        )
        connection.commit.assert_called_once()

    def test_claim_next_url_returns_the_row_owned_by_its_lease_token(self):
        connection = Mock()
        cursor = connection.cursor.return_value
        cursor.rowcount = 1
        item = {"id": 7, "url": "https://example.org/", "lease_token": "token"}
        cursor.fetchone.return_value = item

        with patch("crawler.uuid.uuid4") as uuid4:
            uuid4.return_value.hex = "token"
            result = crawler.claim_next_url(connection, lease_seconds=45)

        self.assertIs(result, item)
        self.assertTrue(connection.cursor.call_args.kwargs["dictionary"])
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertEqual(cursor.execute.call_args_list[0].args[1], ("token", 45))
        self.assertEqual(cursor.execute.call_args_list[1].args[1], ("token",))
        connection.commit.assert_called_once()

    def test_finish_frontier_url_requires_the_current_lease_owner(self):
        connection = Mock()
        item = {
            "id": 7,
            "url": "https://example.org/",
            "lease_token": "token",
            "attempt_count": 1,
        }
        cursor = connection.cursor.return_value
        cursor.rowcount = 1

        crawler.finish_frontier_url(connection, item, "done")

        self.assertEqual(
            cursor.execute.call_args.args[1],
            (
                "done",
                None,
                None,
                None,
                None,
                crawler.SUCCESS_RECRAWL_SECONDS,
                7,
                "token",
            ),
        )
        connection.commit.assert_called_once()

    def test_recrawl_delay_distinguishes_success_transient_and_permanent_results(self):
        self.assertEqual(
            crawler.recrawl_delay("done", 1),
            crawler.SUCCESS_RECRAWL_SECONDS,
        )
        self.assertEqual(crawler.recrawl_delay("failed", 1, 503), 60)
        self.assertEqual(crawler.recrawl_delay("failed", 2, 503), 120)
        self.assertEqual(
            crawler.recrawl_delay("failed", 20, 503),
            crawler.TRANSIENT_RETRY_MAX_SECONDS,
        )
        self.assertEqual(crawler.recrawl_delay("failed", 1, 429), 60)
        self.assertEqual(
            crawler.recrawl_delay("failed", 1, 404),
            crawler.PERMANENT_RECRAWL_SECONDS,
        )
        self.assertEqual(
            crawler.recrawl_delay("blocked", 1, 403),
            crawler.PERMANENT_RECRAWL_SECONDS,
        )

    def test_crawl_uses_conditional_get_and_skips_a_304_response(self):
        connection = Mock()
        item = {
            "id": 1,
            "url_hash": "root",
            "url": "https://example.org/",
            "depth": 0,
            "attempt_count": 2,
            "lease_token": "lease",
            "etag": '"etag-1"',
            "last_modified": "Wed, 21 Oct 2015 07:28:00 GMT",
            "content_hash": "known-hash",
        }
        response = Mock(
            status_code=304,
            headers={"ETag": '"etag-1"'},
            is_redirect=False,
            is_permanent_redirect=False,
        )

        with (
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls"),
            patch("crawler.claim_next_url", side_effect=[item, None]),
            patch("crawler.finish_frontier_url") as finish,
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.fetch_response", return_value=(response, None)) as fetch,
            patch("crawler.BeautifulSoup") as parse,
            patch("crawler.save_page") as save_page,
        ):
            changed_pages = crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=1,
                politeness_delay=0,
            )

        self.assertEqual(changed_pages, 0)
        self.assertEqual(
            fetch.call_args.kwargs["request_headers"],
            {
                "If-None-Match": '"etag-1"',
                "If-Modified-Since": "Wed, 21 Oct 2015 07:28:00 GMT",
            },
        )
        parse.assert_not_called()
        save_page.assert_not_called()
        self.assertEqual(finish.call_args.args[2], "done")
        self.assertEqual(finish.call_args.kwargs["last_status"], 304)

    def test_crawl_hashes_before_extraction_and_skips_unchanged_html(self):
        connection = Mock()
        body = b"<html>same response bytes</html>"
        item = {
            "id": 1,
            "url_hash": "root",
            "url": "https://example.org/",
            "depth": 0,
            "attempt_count": 1,
            "lease_token": "lease",
            "content_hash": crawler.hashlib.sha256(body).hexdigest(),
        }
        response = Mock(
            status_code=200,
            headers={"Content-Type": "text/html"},
            is_redirect=False,
            is_permanent_redirect=False,
        )

        with (
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls"),
            patch("crawler.claim_next_url", side_effect=[item, None]),
            patch("crawler.finish_frontier_url") as finish,
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.fetch_response", return_value=(response, body)),
            patch("crawler.BeautifulSoup") as parse,
            patch("crawler.save_page") as save_page,
        ):
            changed_pages = crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=1,
                politeness_delay=0,
            )

        self.assertEqual(changed_pages, 0)
        parse.assert_not_called()
        save_page.assert_not_called()
        self.assertEqual(finish.call_args.kwargs["content_hash"], item["content_hash"])

    def test_crawl_saves_and_counts_changed_content(self):
        connection = Mock()
        body = (
            b"<html><title>Changed</title><body>"
            + b"Useful searchable page content. " * 8
            + b"</body></html>"
        )
        item = {
            "id": 1,
            "url_hash": "root",
            "url": "https://example.org/",
            "depth": 0,
            "attempt_count": 1,
            "lease_token": "lease",
            "etag": '"old"',
            "last_modified": "old-date",
            "content_hash": "old-content",
        }
        response = Mock(
            status_code=200,
            headers={
                "Content-Type": "text/html",
                "ETag": '"new"',
                "Last-Modified": "new-date",
            },
            is_redirect=False,
            is_permanent_redirect=False,
        )

        with (
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls"),
            patch("crawler.claim_next_url", side_effect=[item, None]),
            patch("crawler.finish_frontier_url") as finish,
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.fetch_response", return_value=(response, body)) as fetch,
            patch("crawler.save_page") as save_page,
            patch("crawler.save_edges"),
        ):
            changed_pages = crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=1,
                politeness_delay=0,
            )

        self.assertEqual(changed_pages, 1)
        self.assertEqual(fetch.call_args.kwargs["request_headers"]["If-None-Match"], '"old"')
        save_page.assert_called_once()
        self.assertEqual(finish.call_args.args[2], "done")
        self.assertEqual(finish.call_args.kwargs["last_status"], 200)
        self.assertEqual(
            finish.call_args.kwargs["content_hash"],
            crawler.hashlib.sha256(body).hexdigest(),
        )
        self.assertEqual(finish.call_args.kwargs["etag"], '"new"')
        self.assertEqual(finish.call_args.kwargs["last_modified"], "new-date")

    def test_crawl_processes_only_the_requested_frontier_batch(self):
        connection = Mock()
        items = [
            {
                "id": index,
                "url_hash": str(index),
                "url": f"https://example.org/{index}",
                "depth": 0,
                "attempt_count": 1,
                "lease_token": str(index),
            }
            for index in range(2)
        ]
        response = Mock(status_code=404, headers={}, is_redirect=False, is_permanent_redirect=False)

        with (
            patch("crawler.setup_db"),
            patch("crawler.get_db", return_value=connection),
            patch("crawler.enqueue_frontier_urls"),
            patch("crawler.claim_next_url", side_effect=items) as claim,
            patch("crawler.finish_frontier_url"),
            patch("crawler.can_fetch", return_value=True),
            patch("crawler.requests.get", return_value=response),
        ):
            crawl(
                seed_urls=["https://example.org/"],
                allowed_domains={"example.org"},
                max_pages=2,
                politeness_delay=0,
            )

        self.assertEqual(claim.call_count, 2)
        connection.close.assert_called_once()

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
