import json
import subprocess
import unittest
from collections import defaultdict
from pathlib import Path
import sys
from unittest.mock import Mock, patch

sys.path.append(str(Path(__file__).resolve().parents[2] / "scripts" / "python"))

import indexer
from indexer import tokenize


class TokenizeTests(unittest.TestCase):
    def test_stopwords_are_removed(self):
        tokens = tokenize("The quick brown fox jumps over the lazy dog")
        self.assertIn("quick", tokens)
        self.assertNotIn("the", tokens)

    def test_positions_are_capped(self):
        text = "alpha " * 120
        tokens = tokenize(text)
        self.assertEqual(len(tokens["alpha"]), 50)

    def test_only_alpha_terms_len_two_plus(self):
        tokens = tokenize("a b c go! 12 npm")
        self.assertIn("go", tokens)
        self.assertIn("npm", tokens)
        self.assertNotIn("a", tokens)
        self.assertNotIn("b", tokens)

    def test_python_and_javascript_tokenizers_agree(self):
        query = "The quick, brown fox jumps during search against 42 BM25."
        project_root = Path(__file__).resolve().parents[2]
        script = (
            "const { tokenize } = require('./backend/search_utils'); "
            f"console.log(JSON.stringify(tokenize({json.dumps(query)})));"
        )
        js_terms = json.loads(
            subprocess.check_output(
                ["node", "-e", script],
                cwd=project_root,
                text=True,
            )
        )

        self.assertEqual(list(tokenize(query)), js_terms)

    def test_insert_terms_uses_dictionary_rows(self):
        connection = Mock()
        cursor = connection.cursor.return_value
        cursor.fetchall.return_value = [{"term": "search", "id": 7}]

        result = indexer.insert_terms(
            connection,
            defaultdict(set, {"search": {1}}),
            page_count=1,
        )

        connection.cursor.assert_called_once_with(dictionary=True)
        self.assertEqual(result, {"search": 7})

    def test_failed_build_does_not_publish_staging_index(self):
        connection = Mock()
        document_maps = ({}, {1: 3}, defaultdict(set))

        with (
            patch.object(indexer, "get_db", return_value=connection),
            patch.object(indexer, "setup_index_tables"),
            patch.object(indexer, "fetch_pages", return_value=[{"id": 1}]),
            patch.object(indexer, "build_document_maps", return_value=document_maps),
            patch.object(indexer, "insert_terms", return_value={}),
            patch.object(indexer, "insert_postings", side_effect=RuntimeError("write failed")),
            patch.object(indexer, "publish_index_tables") as publish,
        ):
            with self.assertRaisesRegex(RuntimeError, "write failed"):
                indexer.build_index()

        publish.assert_not_called()
        connection.close.assert_called_once()

    def test_publish_renames_all_index_tables_together(self):
        connection = Mock()
        cursor = connection.cursor.return_value
        cursor.fetchall.return_value = [(table,) for table in indexer.INDEX_TABLES]

        indexer.publish_index_tables(connection)

        rename_statements = [
            call.args[0]
            for call in cursor.execute.call_args_list
            if call.args[0].startswith("RENAME TABLE")
        ]
        self.assertEqual(len(rename_statements), 1)
        for table in indexer.INDEX_TABLES:
            self.assertIn(f"{table} TO {table}_previous", rename_statements[0])
            self.assertIn(f"{table}_building TO {table}", rename_statements[0])


if __name__ == "__main__":
    unittest.main()
