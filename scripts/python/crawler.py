"""Breadth-first web crawler backed by a persistent MySQL frontier."""

import argparse
import hashlib
import logging
import os
import re
import time
import uuid
from urllib.parse import unquote_plus, urljoin, urlparse
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup

from db import get_db as get_mysql_db

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

POLITENESS_DELAY = 1.0
REQUEST_TIMEOUT = 10
DEFAULT_MAX_DEPTH = 5
DEFAULT_MAX_RESPONSE_BYTES = 5 * 1024 * 1024
DEFAULT_RETRIES = 2
MAX_RETRIES = 5
RETRY_BACKOFF_SECONDS = 0.5
MAX_RETRY_BACKOFF_SECONDS = 8.0
RESPONSE_CHUNK_SIZE = 8192
FRONTIER_LEASE_SECONDS = 300
FRONTIER_FINAL_STATUSES = {"done", "failed", "blocked", "skipped"}
SUCCESS_RECRAWL_SECONDS = 7 * 24 * 60 * 60
PERMANENT_RECRAWL_SECONDS = 30 * 24 * 60 * 60
TRANSIENT_RETRY_BASE_SECONDS = 60
TRANSIENT_RETRY_MAX_SECONDS = 24 * 60 * 60
DEFAULT_USER_AGENT = os.getenv("CRAWLER_USER_AGENT", "MiniIndexer/1.0 (+https://localhost/mini-search)")
USER_AGENT = DEFAULT_USER_AGENT
MAX_URL_LENGTH = 2000
TRACKING_QUERY_PARAMS = {"fbclid", "gclid", "dclid", "msclkid", "mc_cid", "mc_eid"}
TRANSIENT_REQUEST_ERRORS = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)
ROBOTS_CACHE = {}


def get_db():
    """Return a configured MySQL connection for crawler operations."""
    return get_mysql_db()


def url_hash(url):
    """Create a stable hash for a URL so duplicate pages can be deduplicated."""
    return hashlib.sha256(url[:MAX_URL_LENGTH].encode("utf-8")).hexdigest()


def setup_db():
    """Create crawler tables if they do not already exist."""
    conn = get_db()
    cursor = conn.cursor()

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS pages (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            url VARCHAR(2000) NOT NULL,
            url_hash CHAR(64) NOT NULL,
            title VARCHAR(512),
            body_text MEDIUMTEXT,
            crawled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uq_pages_url_hash (url_hash),
            KEY idx_pages_url (url(255))
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS crawl_log (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            url VARCHAR(2000),
            status INT,
            crawled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS crawl_edges (
            source_url_hash CHAR(64) NOT NULL,
            target_url_hash CHAR(64) NOT NULL,
            PRIMARY KEY (source_url_hash, target_url_hash),
            KEY idx_edges_target (target_url_hash)
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS crawl_frontier (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            url_hash CHAR(64) NOT NULL,
            url VARCHAR(2000) NOT NULL,
            host VARCHAR(253) NOT NULL,
            depth INT NOT NULL DEFAULT 0,
            discovered_from VARCHAR(2000),
            status VARCHAR(16) NOT NULL DEFAULT 'queued',
            attempt_count INT NOT NULL DEFAULT 0,
            next_crawl_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            etag VARCHAR(1024),
            last_modified VARCHAR(128),
            content_hash CHAR(64),
            last_status SMALLINT,
            lease_token CHAR(32),
            lease_expires_at TIMESTAMP NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            UNIQUE KEY uq_frontier_url_hash (url_hash),
            UNIQUE KEY uq_frontier_lease_token (lease_token),
            KEY idx_frontier_due (status, next_crawl_at, lease_expires_at)
        )
        """
    )

    cursor.execute(
        """
        SELECT COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crawl_frontier'
        """
    )
    existing_columns = {row[0] for row in cursor.fetchall()}
    for column, definition in (
        ("etag", "VARCHAR(1024) NULL"),
        ("last_modified", "VARCHAR(128) NULL"),
        ("content_hash", "CHAR(64) NULL"),
        ("last_status", "SMALLINT NULL"),
    ):
        if column not in existing_columns:
            cursor.execute(
                f"ALTER TABLE crawl_frontier ADD COLUMN {column} {definition}"
            )

    conn.commit()
    cursor.close()
    conn.close()


def reset_crawl_tables():
    """Delete all crawl-time content while preserving table definitions."""
    conn = get_db()
    cursor = conn.cursor()
    cursor.execute("DELETE FROM crawl_edges")
    cursor.execute("DELETE FROM crawl_log")
    cursor.execute("DELETE FROM pages")
    cursor.execute("DELETE FROM crawl_frontier")
    conn.commit()
    cursor.close()
    conn.close()


def enqueue_frontier_urls(conn, urls, discovered_from=None, depth=0):
    """Insert normalized URLs once, lowering depth for URLs not yet claimed."""
    if depth < 0:
        raise ValueError("depth cannot be negative.")

    rows = []
    for url in urls:
        normalized_url = normalize_url(url)
        if not normalized_url:
            raise ValueError(f"Invalid frontier URL: {url!r}")

        host = urlparse(normalized_url).hostname
        rows.append((
            url_hash(normalized_url),
            normalized_url,
            host,
            depth,
            discovered_from,
        ))

    if not rows:
        return

    cursor = conn.cursor()
    try:
        cursor.executemany(
            """
            INSERT INTO crawl_frontier
                (url_hash, url, host, depth, discovered_from)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                depth = IF(status = 'queued', LEAST(depth, VALUES(depth)), depth)
            """,
            rows,
        )
        conn.commit()
    finally:
        cursor.close()


def claim_next_url(conn, lease_seconds=FRONTIER_LEASE_SECONDS):
    """Atomically lease the next due URL, or return None when the queue is empty."""
    if lease_seconds < 1:
        raise ValueError("lease_seconds must be greater than zero.")

    lease_token = uuid.uuid4().hex
    cursor = conn.cursor(dictionary=True)
    try:
        cursor.execute(
            """
            UPDATE crawl_frontier
            SET status = 'leased',
                attempt_count = attempt_count + 1,
                lease_token = %s,
                lease_expires_at = TIMESTAMPADD(SECOND, %s, CURRENT_TIMESTAMP)
            WHERE (
                    status IN ('queued', 'done', 'failed', 'blocked', 'skipped')
                    AND next_crawl_at <= CURRENT_TIMESTAMP
                  )
               OR (status = 'leased' AND lease_expires_at <= CURRENT_TIMESTAMP)
            ORDER BY next_crawl_at, id
            LIMIT 1
            """,
            (lease_token, lease_seconds),
        )
        if cursor.rowcount == 0:
            conn.commit()
            return None

        cursor.execute(
            """
            SELECT
                id, url_hash, url, depth, attempt_count, lease_token,
                etag, last_modified, content_hash, last_status
            FROM crawl_frontier
            WHERE lease_token = %s
            """,
            (lease_token,),
        )
        item = cursor.fetchone()
        if item is None:
            raise RuntimeError("Claimed frontier URL could not be read back.")

        conn.commit()
        return item
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def recrawl_delay(status, attempt_count, last_status=None):
    """Choose the next revisit interval for a finished crawl attempt."""
    if status == "done":
        return SUCCESS_RECRAWL_SECONDS
    if status in {"blocked", "skipped"} or (
        last_status is not None
        and 400 <= last_status < 500
        and last_status not in {408, 429}
    ):
        return PERMANENT_RECRAWL_SECONDS

    retry_number = min(max(attempt_count - 1, 0), 11)
    return min(
        TRANSIENT_RETRY_BASE_SECONDS * (2 ** retry_number),
        TRANSIENT_RETRY_MAX_SECONDS,
    )


def finish_frontier_url(
    conn,
    item,
    status,
    last_status=None,
    etag=None,
    last_modified=None,
    content_hash=None,
):
    """Finish a lease only if this worker still owns its token."""
    if status not in FRONTIER_FINAL_STATUSES:
        raise ValueError(f"Invalid final frontier status: {status!r}")

    delay = recrawl_delay(status, item["attempt_count"], last_status)
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            UPDATE crawl_frontier
            SET status = %s,
                last_status = COALESCE(%s, last_status),
                etag = COALESCE(%s, etag),
                last_modified = COALESCE(%s, last_modified),
                content_hash = COALESCE(%s, content_hash),
                next_crawl_at = TIMESTAMPADD(SECOND, %s, CURRENT_TIMESTAMP),
                lease_token = NULL,
                lease_expires_at = NULL
            WHERE id = %s AND status = 'leased' AND lease_token = %s
            """,
            (
                status,
                last_status,
                etag,
                last_modified,
                content_hash,
                delay,
                item["id"],
                item["lease_token"],
            ),
        )
        if cursor.rowcount != 1:
            raise RuntimeError(
                f"Frontier lease for {item['url']} expired or is no longer owned."
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def save_page(conn, url, title, text):
    """Insert or refresh a crawled page."""
    cursor = conn.cursor()
    insert_query = """
        INSERT INTO pages (url, url_hash, title, body_text)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            id = LAST_INSERT_ID(id),
            url = VALUES(url),
            title = VALUES(title),
            body_text = VALUES(body_text),
            crawled_at = CURRENT_TIMESTAMP
        """
    cursor.execute(
        insert_query,
        (url[:2000], url_hash(url), (title or url)[:512], text),
    )

    conn.commit()
    page_id = cursor.lastrowid
    cursor.close()
    return page_id


def save_edges(conn, source_url, links):
    """Persist crawl graph edges for a source page."""
    source_hash = url_hash(source_url)
    rows = [(source_hash, url_hash(link)) for link in links]
    cursor = conn.cursor()
    try:
        cursor.execute(
            "DELETE FROM crawl_edges WHERE source_url_hash = %s",
            (source_hash,),
        )
        if rows:
            cursor.executemany(
                """
                INSERT IGNORE INTO crawl_edges (source_url_hash, target_url_hash)
                VALUES (%s, %s)
                """,
                rows,
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def log_crawl(conn, url, status):
    """Record the HTTP status returned while crawling a URL."""
    cursor = conn.cursor()
    insert_query = """
        INSERT INTO crawl_log (url, status)
        VALUES (%s, %s)
        """
    cursor.execute(
        insert_query,
        (url[:2000], status),
    )
    conn.commit()
    cursor.close()


def wait_for_host(host, domain_timestamps, delay):
    """Wait until this host's configured politeness interval has elapsed."""
    elapsed = time.monotonic() - domain_timestamps.get(host, 0)
    if elapsed < delay:
        time.sleep(delay - elapsed)


def wait_before_retry(attempt):
    """Apply capped exponential backoff before the next request attempt."""
    delay = min(
        RETRY_BACKOFF_SECONDS * (2 ** attempt),
        MAX_RETRY_BACKOFF_SECONDS,
    )
    time.sleep(delay)


def read_response_body(response, max_bytes):
    """Read a response up to the byte limit; return None if it is too large."""
    if max_bytes < 1:
        raise ValueError("max_bytes must be greater than zero.")

    body = bytearray()
    chunk_size = min(RESPONSE_CHUNK_SIZE, max_bytes)
    for chunk in response.iter_content(chunk_size=chunk_size):
        if not chunk:
            continue
        if len(body) + len(chunk) > max_bytes:
            return None
        body.extend(chunk)
    return bytes(body)


def fetch_response(
    url,
    user_agent=USER_AGENT,
    timeout=REQUEST_TIMEOUT,
    retries=DEFAULT_RETRIES,
    politeness_delay=POLITENESS_DELAY,
    domain_timestamps=None,
    max_response_bytes=None,
    allow_redirects=False,
    read_any_body=False,
    request_headers=None,
):
    """Fetch a response with bounded retries and optional streamed body limits."""
    if not 0 <= retries <= MAX_RETRIES:
        raise ValueError(f"retries must be between 0 and {MAX_RETRIES}.")
    if timeout <= 0:
        raise ValueError("timeout must be greater than zero.")
    if politeness_delay < 0:
        raise ValueError("politeness_delay cannot be negative.")
    if max_response_bytes is not None and max_response_bytes < 1:
        raise ValueError("max_response_bytes must be greater than zero.")

    if domain_timestamps is None:
        domain_timestamps = {}
    host = urlparse(url).hostname or ""

    for attempt in range(retries + 1):
        wait_for_host(host, domain_timestamps, politeness_delay)
        response = None
        try:
            headers = {"User-Agent": user_agent}
            if request_headers:
                headers.update(request_headers)
            response = requests.get(
                url,
                timeout=timeout,
                headers=headers,
                allow_redirects=allow_redirects,
                stream=max_response_bytes is not None,
            )
            domain_timestamps[host] = time.monotonic()

            if 500 <= response.status_code < 600 and attempt < retries:
                response.close()
                wait_before_retry(attempt)
                continue

            body = None
            content_type = response.headers.get("Content-Type", "").lower()
            if (
                max_response_bytes is not None
                and response.status_code == 200
                and (read_any_body or "text/html" in content_type)
            ):
                body = read_response_body(response, max_response_bytes)
            return response, body
        except requests.exceptions.SSLError:
            if response is not None:
                response.close()
            raise
        except TRANSIENT_REQUEST_ERRORS:
            if response is not None:
                response.close()
            domain_timestamps[host] = time.monotonic()
            if attempt >= retries:
                raise
            wait_before_retry(attempt)


def can_fetch(
    url,
    user_agent=USER_AGENT,
    request_timeout=REQUEST_TIMEOUT,
    retries=DEFAULT_RETRIES,
    politeness_delay=POLITENESS_DELAY,
    domain_timestamps=None,
    max_response_bytes=DEFAULT_MAX_RESPONSE_BYTES,
):
    """Check robots.txt rules for a URL using the active crawler user agent."""
    parsed = urlparse(url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    cache_key = (base, user_agent)
    if cache_key not in ROBOTS_CACHE:
        rp = RobotFileParser()
        robots_url = f"{base}/robots.txt"
        rp.set_url(robots_url)
        try:
            response, body = fetch_response(
                robots_url,
                user_agent=user_agent,
                timeout=request_timeout,
                retries=retries,
                politeness_delay=politeness_delay,
                domain_timestamps=domain_timestamps,
                max_response_bytes=max_response_bytes,
                allow_redirects=True,
                read_any_body=True,
            )
            try:
                if response.status_code in (401, 403):
                    rp.parse(["User-agent: *", "Disallow: /"])
                elif 400 <= response.status_code < 500:
                    rp.parse(["User-agent: *", "Allow: /"])
                elif response.status_code == 200 and body is None:
                    log.warning("robots.txt exceeds the response-size limit for %s", base)
                    rp.parse(["User-agent: *", "Disallow: /"])
                elif response.status_code == 200:
                    text = body.decode(response.encoding or "utf-8", errors="replace")
                    rp.parse(text.splitlines())
                elif 200 < response.status_code < 400:
                    rp.parse([])
                else:
                    log.warning(
                        "robots.txt returned status %s for %s",
                        response.status_code,
                        base,
                    )
            finally:
                response.close()
        except requests.exceptions.RequestException as exc:
            log.warning("robots.txt check failed for %s: %s", base, exc)
        ROBOTS_CACHE[cache_key] = rp
    return ROBOTS_CACHE[cache_key].can_fetch(user_agent, url)


def is_wikipedia_url(url):
    """Return True when a URL points at the Wikipedia article namespace."""
    host = (urlparse(url).hostname or "").lower()
    return host == "wikipedia.org" or host.endswith(".wikipedia.org")


def wikipedia_article_url(url):
    """Normalize a Wikipedia link to a crawlable article URL when possible."""
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return None
    if not is_wikipedia_url(url):
        return None
    if not parsed.path.startswith("/wiki/"):
        return None

    article = parsed.path[len("/wiki/"):]
    if not article or ":" in article:
        return None

    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def extract_text(soup, source_url=None):
    """Extract visible article text while stripping navigation and boilerplate."""
    working_soup = soup

    if source_url and is_wikipedia_url(source_url):
        content = (
            soup.select_one("#mw-content-text")
            or soup.select_one("#bodyContent")
            or soup.select_one("main#content")
        )
        if content:
            working_soup = BeautifulSoup(str(content), "lxml")
        for selector in (
            "table.infobox",
            "table.vertical-navbox",
            ".navbox",
            ".metadata",
            ".mw-editsection",
            ".reference",
            ".reflist",
            ".thumb",
            ".mw-references-wrap",
        ):
            for node in working_soup.select(selector):
                node.decompose()

    for tag in working_soup(["script", "style", "noscript", "nav", "footer", "header"]):
        tag.decompose()
    raw = working_soup.get_text(separator=" ")
    return re.sub(r"\s+", " ", raw).strip()


def extract_title(soup, fallback, source_url=None):
    """Extract a page title with Wikipedia-specific handling when available."""
    if source_url and is_wikipedia_url(source_url):
        heading = soup.select_one("#firstHeading")
        if heading:
            title = heading.get_text(" ", strip=True)
            if title:
                return title

    if not soup.title:
        return fallback
    title = soup.title.get_text(" ", strip=True)
    return title or fallback


def normalize_url(url):
    """Normalize a web URL and remove known tracking parameters."""
    try:
        parsed = urlparse(url.strip())
        port = parsed.port
        hostname = parsed.hostname
    except (AttributeError, ValueError):
        return None

    scheme = parsed.scheme.lower()
    hostname = (hostname or "").lower().rstrip(".")
    if scheme not in ("http", "https") or not hostname:
        return None
    if parsed.username or parsed.password:
        return None

    if ":" in hostname:
        hostname = f"[{hostname}]"
    if port is not None and port != {"http": 80, "https": 443}[scheme]:
        hostname = f"{hostname}:{port}"

    query_parts = []
    for parameter in parsed.query.split("&"):
        name = unquote_plus(parameter.partition("=")[0]).lower()
        if name.startswith("utm_") or name in TRACKING_QUERY_PARAMS:
            continue
        query_parts.append(parameter)

    normalized_url = parsed._replace(
        scheme=scheme,
        netloc=hostname,
        query="&".join(query_parts),
        fragment="",
    ).geturl()
    return normalized_url if len(normalized_url) <= MAX_URL_LENGTH else None


def normalize_allowed_domains(domains):
    """Normalize hostnames used to limit which sites the crawler may visit."""
    normalized = set()
    for domain in domains:
        hostname = str(domain).strip().lower().rstrip(".")
        if not hostname or "/" in hostname or ":" in hostname:
            raise ValueError(f"Invalid allowed domain: {domain!r}")
        normalized.add(hostname)

    return normalized


def host_is_allowed(url, allowed_domains):
    host = (urlparse(url).hostname or "").lower()
    return any(
        host == domain or host.endswith(f".{domain}")
        for domain in allowed_domains
    )


def allowed_domain_links(base_url, soup, allowed_domains):
    """Return normalized HTTP(S) links whose hosts are on the allowlist."""
    links = set()

    for anchor in soup.find_all("a", href=True):
        url = normalize_url(urljoin(base_url, anchor["href"]))
        if not url or not host_is_allowed(url, allowed_domains):
            continue

        if is_wikipedia_url(url):
            url = wikipedia_article_url(url)
            if not url:
                continue

        links.add(url)

    return sorted(links)


def crawl(
    seed_urls,
    allowed_domains=None,
    max_pages=200,
    fresh=False,
    user_agent=USER_AGENT,
    max_depth=DEFAULT_MAX_DEPTH,
    max_response_bytes=DEFAULT_MAX_RESPONSE_BYTES,
    politeness_delay=POLITENESS_DELAY,
    request_timeout=REQUEST_TIMEOUT,
    retries=DEFAULT_RETRIES,
):
    """Enqueue seeds and process a bounded number of URLs from MySQL."""
    if max_depth < 0:
        raise ValueError("max_depth cannot be negative.")
    if max_response_bytes < 1:
        raise ValueError("max_response_bytes must be greater than zero.")
    if politeness_delay < 0:
        raise ValueError("politeness_delay cannot be negative.")
    if request_timeout <= 0:
        raise ValueError("request_timeout must be greater than zero.")
    if not 0 <= retries <= MAX_RETRIES:
        raise ValueError(f"retries must be between 0 and {MAX_RETRIES}.")

    normalized_seeds = []
    for seed_url in seed_urls:
        normalized_seed = normalize_url(seed_url)
        if not normalized_seed:
            raise ValueError(f"Invalid seed URL: {seed_url!r}")
        normalized_seeds.append(normalized_seed)

    if not normalized_seeds:
        raise ValueError("At least one seed URL is required.")

    if allowed_domains is None:
        allowed_domains = {
            urlparse(seed_url).hostname.lower()
            for seed_url in normalized_seeds
        }
    else:
        allowed_domains = normalize_allowed_domains(allowed_domains)

    if not allowed_domains:
        raise ValueError("At least one allowed domain is required.")

    for seed_url in normalized_seeds:
        if not host_is_allowed(seed_url, allowed_domains):
            raise ValueError(f"Seed URL is outside the allowed domains: {seed_url}")

    setup_db()
    if fresh:
        log.info("Clearing existing crawl corpus before starting new crawl.")
        reset_crawl_tables()
    conn = get_db()
    log.info("Using User-Agent: %s", user_agent)

    domain_ts = {}
    processed = 0
    changed_pages = 0

    try:
        enqueue_frontier_urls(conn, normalized_seeds)
        while processed < max_pages:
            item = claim_next_url(conn)
            if item is None:
                break

            processed += 1
            url = item["url"]
            depth = item["depth"]
            log.info("[%s/%s] %s", processed, max_pages, url)

            if not host_is_allowed(url, allowed_domains):
                log.info("Blocking %s because its host is not allowlisted", url)
                log_crawl(conn, url, 403)
                finish_frontier_url(conn, item, "blocked", last_status=403)
                continue

            if not can_fetch(
                url,
                user_agent,
                request_timeout=request_timeout,
                retries=retries,
                politeness_delay=politeness_delay,
                domain_timestamps=domain_ts,
                max_response_bytes=max_response_bytes,
            ):
                log.info("Skipping %s because robots.txt disallows it for %s", url, user_agent)
                log_crawl(conn, url, 403)
                finish_frontier_url(conn, item, "blocked", last_status=403)
                continue

            request_headers = {}
            if item.get("etag"):
                request_headers["If-None-Match"] = item["etag"]
            if item.get("last_modified"):
                request_headers["If-Modified-Since"] = item["last_modified"]

            try:
                response, body = fetch_response(
                    url,
                    user_agent=user_agent,
                    timeout=request_timeout,
                    retries=retries,
                    politeness_delay=politeness_delay,
                    domain_timestamps=domain_ts,
                    max_response_bytes=max_response_bytes,
                    allow_redirects=False,
                    request_headers=request_headers,
                )
            except requests.exceptions.RequestException as exc:
                log.warning("Failed %s after %s attempts: %s", url, retries + 1, exc)
                log_crawl(conn, url, 0)
                finish_frontier_url(conn, item, "failed", last_status=0)
                continue

            try:
                log_crawl(conn, url, response.status_code)
                etag = response.headers.get("ETag")
                last_modified = response.headers.get("Last-Modified")

                if response.is_redirect or response.is_permanent_redirect:
                    location = response.headers.get("Location")
                    redirect_url = normalize_url(urljoin(url, location)) if location else None
                    if redirect_url and host_is_allowed(redirect_url, allowed_domains):
                        enqueue_frontier_urls(
                            conn,
                            [redirect_url],
                            discovered_from=url,
                            depth=depth,
                        )
                    finish_frontier_url(
                        conn,
                        item,
                        "done",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                    )
                    continue

                if response.status_code == 304:
                    finish_frontier_url(
                        conn,
                        item,
                        "done",
                        last_status=304,
                        etag=etag,
                        last_modified=last_modified,
                        content_hash=item.get("content_hash"),
                    )
                    continue

                if response.status_code != 200:
                    finish_frontier_url(
                        conn,
                        item,
                        "failed",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                    )
                    continue
                if "text/html" not in response.headers.get("Content-Type", "").lower():
                    finish_frontier_url(
                        conn,
                        item,
                        "skipped",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                    )
                    continue
                if body is None:
                    log.info(
                        "Skipping %s because its response exceeds the %s-byte limit",
                        url,
                        max_response_bytes,
                    )
                    finish_frontier_url(
                        conn,
                        item,
                        "skipped",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                    )
                    continue

                content_hash = hashlib.sha256(body).hexdigest()
                if item.get("content_hash") == content_hash:
                    finish_frontier_url(
                        conn,
                        item,
                        "done",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                        content_hash=content_hash,
                    )
                    continue

                soup = BeautifulSoup(body, "lxml")
                title = extract_title(soup, url, url)
                text = extract_text(soup, url)

                if len(text) < 100:
                    finish_frontier_url(
                        conn,
                        item,
                        "skipped",
                        last_status=response.status_code,
                        etag=etag,
                        last_modified=last_modified,
                    )
                    continue

                save_page(conn, url, title, text)
                links = allowed_domain_links(url, soup, allowed_domains)
                save_edges(conn, url, links)
                if depth < max_depth:
                    enqueue_frontier_urls(
                        conn,
                        links,
                        discovered_from=url,
                        depth=depth + 1,
                    )
                finish_frontier_url(
                    conn,
                    item,
                    "done",
                    last_status=response.status_code,
                    etag=etag,
                    last_modified=last_modified,
                    content_hash=content_hash,
                )
                changed_pages += 1
            finally:
                response.close()
    finally:
        conn.close()

    log.info(
        "Done. Processed %s frontier URLs and changed %s pages.",
        processed,
        changed_pages,
    )
    return changed_pages


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--seed",
        action="append",
        required=True,
        help="Starting URL; repeat this option to provide multiple seeds",
    )
    parser.add_argument(
        "--allow-domain",
        action="append",
        help=(
            "Allowed hostname; repeat to permit multiple domains. "
            "Subdomains are included. Defaults to the seed hostnames."
        ),
    )
    parser.add_argument(
        "--max",
        type=int,
        default=200,
        help="Maximum frontier URLs to process in this run",
    )
    parser.add_argument(
        "--max-depth",
        type=int,
        default=DEFAULT_MAX_DEPTH,
        help="Maximum link depth from each seed (seeds are depth 0)",
    )
    parser.add_argument(
        "--max-response-bytes",
        type=int,
        default=DEFAULT_MAX_RESPONSE_BYTES,
        help="Maximum streamed response size in bytes",
    )
    parser.add_argument(
        "--politeness-delay",
        type=float,
        default=POLITENESS_DELAY,
        help="Minimum seconds between requests to the same host",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=REQUEST_TIMEOUT,
        help="HTTP timeout in seconds",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help=f"Retries for transient failures (0-{MAX_RETRIES})",
    )
    parser.add_argument(
        "--user-agent",
        default=USER_AGENT,
        help="User-Agent to send for robots.txt checks and page fetches",
    )
    parser.add_argument(
        "--fresh",
        action="store_true",
        help="Delete existing pages/crawl history first. Use this when switching corpora.",
    )
    args = parser.parse_args()
    changed_pages = crawl(
        seed_urls=args.seed,
        allowed_domains=args.allow_domain,
        max_pages=args.max,
        fresh=args.fresh,
        user_agent=args.user_agent,
        max_depth=args.max_depth,
        max_response_bytes=args.max_response_bytes,
        politeness_delay=args.politeness_delay,
        request_timeout=args.request_timeout,
        retries=args.retries,
    )
    print(changed_pages)
