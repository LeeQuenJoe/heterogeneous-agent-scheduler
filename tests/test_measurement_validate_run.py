import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from measurement_fixtures import host_fixture

from agent_scheduler.measurement.simulate import run
from agent_scheduler.measurement.validate_run import validate_run


class RunValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "run"
        asyncio.run(run(self.path))

    def rows(self):
        return [json.loads(x) for x in (self.path / "events.jsonl").read_text().splitlines()]

    def write(self, rows):
        (self.path / "events.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def test_normal_and_reconciled(self):
        self.assertEqual(validate_run(self.path)["status"], "passed_checks")
        other = Path(self.temp.name) / "unknown"
        asyncio.run(run(other, unknown=True))
        self.assertEqual(validate_run(other)["status"], "passed_checks")

    def test_invalid_and_interrupted_not_passed(self):
        for status in ("invalid", "interrupted"):
            rows = self.rows()
            rows[-1]["payload"]["status"] = status
            self.write(rows)
            self.assertEqual(validate_run(self.path)["status"], status)

    def test_entire_tail_loss_retains_manifest_missing_call(self):
        self.write(self.rows()[:2])
        report = validate_run(self.path)
        self.assertEqual(report["status"], "interrupted")
        self.assertEqual(report["missing_declared_attempts"], [["c1", 0]])

    def test_manifest_mismatch_duplicate_and_undeclared(self):
        manifest = json.loads((self.path / "manifest.json").read_text())
        manifest["run_id"] = "wrong"
        manifest["calls"] *= 2
        (self.path / "manifest.json").write_text(json.dumps(manifest))
        report = validate_run(self.path)
        self.assertEqual(report["status"], "invalid")
        self.assertIn("manifest_event_run_mismatch", report["errors"])
        self.assertTrue(any(x.startswith("manifest_duplicate_attempt") for x in report["errors"]))
        manifest["calls"] = []
        (self.path / "manifest.json").write_text(json.dumps(manifest))
        self.assertIn("undeclared_attempts", validate_run(self.path)["errors"])

    def test_partial_json_tail_invalid_and_preserved(self):
        with (self.path / "events.jsonl").open("a") as stream:
            stream.write('{"seq":')
        report = validate_run(self.path)
        self.assertEqual(report["status"], "invalid")
        self.assertIsNotNone(report["structural"]["incomplete_tail"])

    def test_malformed_payload_does_not_crash(self):
        rows = self.rows()
        rows[2]["payload"] = []
        self.write(rows)
        self.assertEqual(validate_run(self.path)["status"], "invalid")

    def test_host_probe_missing_samples_and_metrics(self):
        manifest, baseline = host_fixture()
        (self.path / "manifest.json").write_text(json.dumps(manifest))
        self.write(baseline)
        self.assertEqual(validate_run(self.path)["status"], "passed_checks")
        for mode in ("missing", "empty", "duplicate", "boolean_count"):
            rows = json.loads(json.dumps(baseline))
            changed_manifest = dict(manifest)
            if mode == "missing":
                rows = [r for r in rows if r["type"] != "sample_collected"]
                for i, row in enumerate(rows, 1):
                    row.update(seq=i, event_id=f"{row['run_id']}:{i}")
            elif mode == "empty":
                rows[1]["payload"]["sample"].update(metrics={}, metric_validity={})
            elif mode == "duplicate":
                rows[2]["payload"]["sample"]["collection_seq"] = 1
            else:
                changed_manifest["count"] = True
            (self.path / "manifest.json").write_text(json.dumps(changed_manifest))
            self.write(rows)
            self.assertEqual(validate_run(self.path)["status"], "invalid", mode)

    def test_failed_sample_rejected_even_when_closed(self):
        rows = self.rows()
        sample = dict(
            rows[-2],
            type="sample_collected",
            call_id=None,
            attempt_id=None,
            payload={"sample": {"valid": False, "errors": [{"source": "/proc/stat"}]}},
        )
        rows.insert(-1, sample)
        for seq, row in enumerate(rows, 1):
            row.update(seq=seq, event_id=f"{row['run_id']}:{seq}")
        self.write(rows)
        report = validate_run(self.path)
        self.assertEqual(report["status"], "invalid")
        self.assertIn("invalid_resource_samples", report["errors"])


if __name__ == "__main__":
    unittest.main()
