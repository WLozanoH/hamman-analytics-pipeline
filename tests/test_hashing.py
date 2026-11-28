import hashlib
import tempfile
import unittest
from pathlib import Path

from src.sql_pipeline.orchestrator import sha256_file


class FileHashTests(unittest.TestCase):
    def test_hashes_file_contents_with_sha256(self):
        payload = b"stable input payload\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.csv"
            path.write_bytes(payload)

            actual = sha256_file(path)

        self.assertEqual(actual, hashlib.sha256(payload).hexdigest())

    def test_hash_changes_when_file_content_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "input.csv"
            path.write_bytes(b"first")
            first_hash = sha256_file(path)
            path.write_bytes(b"second")

            self.assertNotEqual(first_hash, sha256_file(path))


if __name__ == "__main__":
    unittest.main()
