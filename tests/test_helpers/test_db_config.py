import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.append(str(Path(__file__).resolve().parents[2] / "scripts" / "python"))

import db


class DatabaseConfigTests(unittest.TestCase):
    def test_load_dotenv_reads_repository_root(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository_root = Path(temporary_directory)
            fake_db_path = repository_root / "scripts" / "python" / "db.py"
            fake_db_path.parent.mkdir(parents=True)
            (repository_root / ".env").write_text(
                "MINISEARCH_TEST_VALUE=loaded\n",
                encoding="utf-8",
            )

            with (
                patch.object(db, "__file__", str(fake_db_path)),
                patch.dict(os.environ, {}, clear=True),
            ):
                db.load_dotenv()
                self.assertEqual(os.environ["MINISEARCH_TEST_VALUE"], "loaded")


if __name__ == "__main__":
    unittest.main()
