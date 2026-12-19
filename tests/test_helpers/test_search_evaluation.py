from contextlib import redirect_stderr
from io import StringIO
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mysql.connector.errors import Error as MySQLDatabaseError

sys.path.append(str(Path(__file__).resolve().parents[2] / "scripts" / "python"))

from evaluate_search import (
    build_query,
    build_queries,
    calculate_metrics,
    expected_page_rank,
    main,
    write_dataset,
)


class GeneratedQueryTests(unittest.TestCase):
    def test_query_uses_lead_terms_and_excludes_title_terms(self):
        query = build_query(
            "Mercury",
            "Mercury is the smallest planet in the Solar System and orbits close to the Sun.",
        )

        self.assertEqual(query, "smallest planet solar system orbits close")

    def test_query_generation_rejects_table_tokens_and_boilerplate(self):
        self.assertIsNone(build_query("Calendar", "Su Mo Tu Th Fr Sa"))
        self.assertIsNone(
            build_query("Months", "January February March April May June")
        )
        self.assertIsNone(
            build_query(
                "Example",
                "See the disambiguation page for alternate uses of this term.",
            )
        )

    def test_query_generation_skips_disambiguation_pages_and_finds_next_sentence(self):
        pages = [
            {
                "url": "https://example.test/year",
                "title": "1906",
                "lead_text": "The year contained many events across several countries.",
            },
            {
                "url": "https://example.test/calendar",
                "title": "December 14",
                "lead_text": "The day contains events from many different years.",
            },
            {
                "url": "https://example.test/disambiguation",
                "title": "Mercury (disambiguation)",
                "lead_text": "Mercury is a small planet close to the Sun.",
            },
            {
                "url": "https://example.test/planet",
                "title": "Mercury",
                "lead_text": (
                    "See the disambiguation page for alternate meanings. "
                    "Mercury is the smallest planet in the Solar System."
                ),
            },
        ]

        queries = build_queries(pages, sample_size=1)

        self.assertEqual(queries[0]["expected_url"], "https://example.test/planet")
        self.assertEqual(queries[0]["query"], "smallest planet solar system")

    def test_generated_dataset_uses_version_two_format(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "known-items-v2.json"
            write_dataset(path, [{"query": "example query", "expected_url": "https://example.test"}], force=False)

            dataset = json.loads(path.read_text(encoding="utf-8"))

        self.assertEqual(dataset["format_version"], 2)

    def test_query_set_skips_duplicate_queries(self):
        pages = [
            {
                "url": "https://example.test/one",
                "title": "Mercury",
                "lead_text": "Mercury is the smallest planet in the Solar System.",
            },
            {
                "url": "https://example.test/two",
                "title": "Mercury",
                "lead_text": "Mercury is the smallest planet in the Solar System.",
            },
        ]

        queries = build_queries(pages, sample_size=2)

        self.assertEqual(len(queries), 1)
        self.assertEqual(queries[0]["expected_url"], "https://example.test/one")


class KnownItemMetricTests(unittest.TestCase):
    def test_expected_page_rank_is_one_based_or_missing(self):
        results = ["https://example.test/a", "https://example.test/b"]

        self.assertEqual(expected_page_rank(results, results[1]), 2)
        self.assertIsNone(expected_page_rank(results, "https://example.test/c"))

    def test_metrics_reward_found_pages_and_higher_ranks(self):
        metrics = calculate_metrics([1, 2, None], top_k=10)

        self.assertAlmostEqual(metrics["hit_rate"], 2 / 3)
        self.assertAlmostEqual(metrics["mean_reciprocal_rank"], 0.5)

    def test_database_connection_errors_are_reported_without_traceback(self):
        error_output = StringIO()
        with (
            patch("sys.argv", ["evaluate_search.py", "generate"]),
            patch(
                "evaluate_search.fetch_page_candidates",
                side_effect=MySQLDatabaseError("database is unavailable"),
            ),
            redirect_stderr(error_output),
        ):
            exit_code = main()

        self.assertEqual(exit_code, 1)
        self.assertIn("database is unavailable", error_output.getvalue())


if __name__ == "__main__":
    unittest.main()
