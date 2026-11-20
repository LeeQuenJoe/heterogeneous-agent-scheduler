"""Exercise submission rules against diagram and local-data paths."""

import unittest

from scripts.check_repository import forbidden


class RepositoryTests(unittest.TestCase):
    def test_rejected_paths(self):
        for name in [
            "architecture.PNG",
            "docs/layout.svg",
            "design.excalidraw",
            "docs/design.pdf",
            "configs/local/machine.toml",
            ".env.token",
            "models/model.bin",
            "diagrams/source.txt",
        ]:
            with self.subTest(name=name):
                self.assertTrue(forbidden(name))

    def test_allowed_paths(self):
        for name in ["docs/architecture.md", "src/framework.py", "uv.lock", ".env.example"]:
            with self.subTest(name=name):
                self.assertFalse(forbidden(name))
