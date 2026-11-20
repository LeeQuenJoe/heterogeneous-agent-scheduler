"""Verify CLI behavior from outside the source directory."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class CliTests(unittest.TestCase):
    def invoke(self, data):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            if data is not None:
                path.write_bytes(data)
            return subprocess.run(
                [sys.executable, "-m", "agent_scheduler", "--config", str(path)],
                cwd=directory,
                capture_output=True,
                text=True,
                check=False,
            )

    def test_success_json(self):
        result = self.invoke(b'schema_version = "1.0"\nmode = "mock"')
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["status"], "configuration_valid")
        self.assertEqual(result.stderr, "")

    def test_bad_input_reports_error_without_traceback(self):
        cases = [
            None,
            b"[",
            b"\xff",
            b"",
            b'schema_version = "1.0"\nmode = "real"',
            b'schema_version = "1.0"\nmode = "mock"\nconcurency = 2',
        ]
        for data in cases:
            with self.subTest(data=data):
                result = self.invoke(data)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")
                self.assertIn("Configuration error:", result.stderr)
                self.assertNotIn("Traceback", result.stderr)
