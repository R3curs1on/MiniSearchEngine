"""Generate and evaluate a lightweight known-article search benchmark."""

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any
from mysql.connector.errors import Error as MySQLDatabaseError
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from db import get_db
from indexer import tokenize

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATASET = PROJECT_ROOT / "data" / "search-known-item-v2.json"
MAX_TOP_K = 20
MAX_QUERY_TERMS = 6
MIN_QUERY_TERMS = 3
SAMPLE_MULTIPLIER = 10
BOILERPLATE_TERMS = {
    "disambiguation",
    "redirect",
    "redirects",
    "reference",
    "references",
    "see",
    "uses",
}
MONTH_NAMES = {
    "january",
    "february",
    "march",
    "april",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
}
WEEKDAY_NAMES = {
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
}
CALENDAR_TERMS = MONTH_NAMES | WEEKDAY_NAMES


def build_query(title: str, lead_text: str) -> str | None:
    """Make a short query from a page's lead sentence, not its title."""
    title_terms = set(tokenize(title))
    sentences = re.split(r"(?<=[.!?])\s+", lead_text)

    for sentence in sentences:
        sentence_terms = tokenize(sentence)
        if BOILERPLATE_TERMS.intersection(sentence_terms):
            continue
        if len(CALENDAR_TERMS.intersection(sentence_terms)) >= 3:
            continue
        terms = [
            term for term in tokenize(sentence)
            if term not in title_terms and len(term) >= 3
        ][:MAX_QUERY_TERMS]
        if len(terms) >= MIN_QUERY_TERMS:
            return " ".join(terms)

    return None


def build_queries(pages: list[dict[str, Any]], sample_size: int) -> list[dict[str, str]]:
    """Build a stable set of unique queries and their known source pages."""
    queries = []
    seen_urls = set()
    seen_queries = set()

    for page in pages:
        url = page.get("url")
        title = page.get("title") or ""
        lead_text = page.get("lead_text") or ""
        if not isinstance(url, str) or not url or url in seen_urls:
            continue
        normalized_title = title.strip().lower()
        is_calendar_page = bool(
            re.fullmatch(r"\d{3,4}", normalized_title)
            or re.fullmatch(
                rf"(?:{'|'.join(sorted(MONTH_NAMES))})\s+\d{{1,2}}",
                normalized_title,
            )
        )
        if "(disambiguation)" in normalized_title or is_calendar_page:
            continue

        query = build_query(title, lead_text)
        if not query or query in seen_queries:
            continue

        queries.append({
            "query": query,
            "expected_url": url,
            "title": title,
        })
        seen_urls.add(url)
        seen_queries.add(query)
        if len(queries) == sample_size:
            break

    return queries


def fetch_page_candidates(candidate_limit: int) -> list[dict[str, Any]]:
    """Fetch a deterministic, hash-distributed sample of article leads."""
    connection = get_db()
    try:
        cursor = connection.cursor(dictionary=True)
        try:
            cursor.execute(
                """
                SELECT url, title, LEFT(body_text, 3000) AS lead_text
                FROM pages
                WHERE url IS NOT NULL
                  AND title IS NOT NULL
                  AND body_text IS NOT NULL
                  AND CHAR_LENGTH(body_text) >= 100
                ORDER BY url_hash
                LIMIT %s
                """,
                (candidate_limit,),
            )
            return cursor.fetchall()
        finally:
            cursor.close()
    finally:
        connection.close()


def write_dataset(path: Path, queries: list[dict[str, str]], force: bool) -> None:
    """Save generated queries without overwriting an existing benchmark by accident."""
    if path.exists() and not force:
        raise FileExistsError(
            f"{path} already exists. Choose another output path or pass --force "
            "to replace this benchmark."
        )

    path.parent.mkdir(parents=True, exist_ok=True)
    dataset = {
        "format_version": 2,
        "type": "known_article_retrieval",
        "query_method": (
            "lead sentence terms excluding title terms, short tokens, "
            "and table/disambiguation boilerplate"
        ),
        "queries": queries,
    }
    path.write_text(
        json.dumps(dataset, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


def load_dataset(path: Path) -> list[dict[str, str]]:
    """Load and validate a generated benchmark file."""
    dataset = json.loads(path.read_text(encoding="utf-8"))
    queries = dataset.get("queries") if isinstance(dataset, dict) else None
    if not isinstance(queries, list) or not queries:
        raise ValueError(f"{path} must contain a non-empty 'queries' list.")

    for number, item in enumerate(queries, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"Query {number} must be a JSON object.")
        if not isinstance(item.get("query"), str) or not item["query"].strip():
            raise ValueError(f"Query {number} must have non-empty query text.")
        if not isinstance(item.get("expected_url"), str) or not item["expected_url"]:
            raise ValueError(f"Query {number} must have an expected_url.")

    return queries


def fetch_result_urls(api_url: str, query: str, top_k: int) -> list[str]:
    """Ask the running search API for its top results for one query."""
    query_string = urlencode({"q": query, "page": 1, "limit": top_k})
    separator = "&" if "?" in api_url else "?"
    request = Request(
        f"{api_url}{separator}{query_string}",
        headers={"Accept": "application/json"},
    )
    with urlopen(request, timeout=15) as response:
        payload = json.load(response)

    if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
        raise ValueError("Search API response must contain a 'results' list.")

    result_urls = []
    for result in payload["results"]:
        if not isinstance(result, dict) or not isinstance(result.get("url"), str):
            raise ValueError("Every search result must contain a URL string.")
        result_urls.append(result["url"])
    return result_urls[:top_k]


def expected_page_rank(result_urls: list[str], expected_url: str) -> int | None:
    """Return the one-based rank of the known relevant page, if it was found."""
    try:
        return result_urls.index(expected_url) + 1
    except ValueError:
        return None


def calculate_metrics(ranks: list[int | None], top_k: int) -> dict[str, float]:
    """Calculate known-page Hit@K and reciprocal rank averaged over all queries."""
    if not ranks:
        raise ValueError("Cannot calculate metrics for an empty query set.")

    hits = sum(rank is not None and rank <= top_k for rank in ranks)
    reciprocal_ranks = [
        1 / rank if rank is not None and rank <= top_k else 0
        for rank in ranks
    ]
    return {
        "hit_rate": hits / len(ranks),
        "mean_reciprocal_rank": sum(reciprocal_ranks) / len(ranks),
    }


def evaluate_dataset(
    queries: list[dict[str, str]],
    api_url: str,
    top_k: int,
) -> list[int | None]:
    """Run each query against the API and return the expected page's rank."""
    ranks = []
    for item in queries:
        result_urls = fetch_result_urls(api_url, item["query"], top_k)
        rank = expected_page_rank(result_urls, item["expected_url"])
        ranks.append(rank)

        rank_text = str(rank) if rank is not None else f"not in top {top_k}"
        print(f"{rank_text:>14}  {item.get('title', item['expected_url'])}")
        print(f"{'':>14}  query: {item['query']}")
    return ranks


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser(
        "generate",
        help="sample articles and create known-item queries from their lead text",
    )
    generate.add_argument("--output", type=Path, default=DEFAULT_DATASET)
    generate.add_argument("--sample-size", type=int, default=30)
    generate.add_argument(
        "--force",
        action="store_true",
        help="replace an existing dataset at the output path",
    )

    evaluate = commands.add_parser(
        "evaluate",
        help="run a generated dataset against the local search API",
    )
    evaluate.add_argument("dataset", type=Path)
    evaluate.add_argument("--api-url", default="http://127.0.0.1:3001/search")
    evaluate.add_argument("--top-k", type=int, default=10)
    return parser


def main() -> int:
    args = make_parser().parse_args()

    try:
        if args.command == "generate":
            if not 1 <= args.sample_size <= 500:
                raise ValueError("--sample-size must be between 1 and 500.")

            pages = fetch_page_candidates(args.sample_size * SAMPLE_MULTIPLIER)
            queries = build_queries(pages, args.sample_size)
            if not queries:
                raise RuntimeError(
                    "No usable article queries were generated. Check that the "
                    "pages table contains article titles and body text."
                )
            write_dataset(args.output, queries, args.force)
            print(f"Saved {len(queries)} queries to {args.output}")
            if len(queries) < args.sample_size:
                print(
                    f"Note: requested {args.sample_size}, but only "
                    f"{len(queries)} usable unique queries were found."
                )
            print("Review the generated queries, then keep this file fixed for comparisons.")
            return 0

        if not 1 <= args.top_k <= MAX_TOP_K:
            raise ValueError(f"--top-k must be between 1 and {MAX_TOP_K}.")

        queries = load_dataset(args.dataset)
        ranks = evaluate_dataset(queries, args.api_url, args.top_k)
        metrics = calculate_metrics(ranks, args.top_k)
        print(f"\nQueries evaluated: {len(ranks)}")
        print(f"Hit@{args.top_k}: {metrics['hit_rate']:.3f}")
        print(f"MRR@{args.top_k}:  {metrics['mean_reciprocal_rank']:.3f}")
        return 0
    except (MySQLDatabaseError, OSError, URLError, ValueError, RuntimeError) as error:
        print(f"Evaluation failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
