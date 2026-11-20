"""Check unsupported configuration cannot be treated as a working backend."""

import tempfile
import unittest
from pathlib import Path

from agent_scheduler.__main__ import load_config


class ConfigTests(unittest.TestCase):
    def read(self, contents):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(contents, encoding="utf-8")
            return load_config(path)

    def test_portable_mock_config(self):
        self.assertEqual(self.read('schema_version = "1.0"\nmode = "mock"')["mode"], "mock")

    def test_real_backend_not_silently_enabled(self):
        with self.assertRaises(ValueError):
            self.read('schema_version = "1.0"\nmode = "real"')

    def test_unknown_schema_rejected(self):
        with self.assertRaises(ValueError):
            self.read('schema_version = "2.0"\nmode = "mock"')
