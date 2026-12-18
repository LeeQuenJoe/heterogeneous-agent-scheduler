import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.projection import project_tables
from agent_scheduler.measurement.simulate import run


class ResourceProjectionTests(unittest.TestCase):
    def setUp(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            asyncio.run(run(path))
            self.manifest = json.loads((path / "manifest.json").read_text())
            self.rows = [
                json.loads(line) for line in (path / "events.jsonl").read_text().splitlines()
            ]
        self.reserve = next(e for e in self.rows if e["type"] == "reserve")
        self.admit = next(e for e in self.rows if e["type"] == "admitted")

    def project(self):
        return project_tables(self.manifest, self.rows)["calls"][0]

    def test_observed_reservation_survives_release(self):
        self.assertEqual(self.project()["self_reserved_tokens"], 32)
        self.assertIsNone(
            project_tables(self.manifest, self.rows[:3])["calls"][0]["self_reserved_tokens"]
        )
        self.admit["payload"]["self_reserved_tokens"] = 16
        with self.assertRaisesRegex(ValueError, "conflicting_observation"):
            self.project()

    def test_cpu_ledger_is_observed_before_reserve(self):
        self.manifest["calls"][0]["kind"] = "cpu"
        self.rows[2]["payload"] = {"kind": "cpu"}
        self.rows = self.rows[:5]
        self.reserve["payload"] = {"resources": {"cpu_slots": 1}, "ledger_before": {}}
        self.admit["payload"] = {"ledger_before": {}}
        call = self.project()
        self.assertEqual(call["admission_snapshot"], {"ledger": {}})
        for name in ("self_reserved_tokens", "self_reserved_cores", "self_reserved_mem_bytes"):
            self.assertIsNone(call[name])
        self.admit["payload"]["ledger_before"] = {"cpu_slots": 1}
        with self.assertRaisesRegex(ValueError, "conflicting_cpu_ledger"):
            self.project()

    def test_cross_attempt_and_run_refused(self):
        for field, value, error in (
            ("call_id", "other", "reservation_attempt_mismatch"),
            ("attempt_id", 1, "reservation_attempt_mismatch"),
            ("task_id", "another", "conflicting_observation"),
            ("run_id", "other", "manifest_event_run_mismatch"),
        ):
            with self.subTest(field=field):
                original = self.admit[field]
                self.admit[field] = value
                with self.assertRaisesRegex(ValueError, error):
                    self.project()
                self.admit[field] = original
