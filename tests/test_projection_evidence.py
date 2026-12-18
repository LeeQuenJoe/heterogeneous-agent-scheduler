import json
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.projection import project_run


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.manifest = dict(
            run_id="r",
            identity=dict(clock_id="clock"),
            matrix_cell=dict(seed=5),
            gpu_uuid="gpu",
            calls=[dict(task_id="t", call_id="a", attempt_id=0, kind="gpu")],
        )
        self.record = dict(
            task_id="t", op_id="a", attempt_id=0, clock_id="clock", pool_id="p", instance_id="i"
        )
        self.hardware = dict(
            run_id="r",
            clock_id="clock",
            records=[self.record],
            catalog=dict(
                pools={"p": dict(pool_id="p", kind="llm", device_ids=["gpu"])},
                states={"p": dict(pool_id="p", instance_id="i", deployment_key="d")},
            ),
        )
        (self.root / "events.jsonl").write_text("")
        self.write("manifest", self.manifest)

    def write(self, name, data):
        (self.root / (name + ".json")).write_text(json.dumps(data))

    def project(self):
        self.write("hardware-execution-records", self.hardware)
        return project_run(self.root)

    def test_optional_evidence(self):
        self.assertIsNone(project_run(self.root)["calls"][0]["instance_id"])
        self.write("deployment", dict(run_id="r", deployment_key="d", gpu_uuid="gpu"))
        tables = self.project()
        self.assertEqual(tables["runs"][0]["seed"], 5)
        call = tables["calls"][0]
        self.assertEqual(call["instance_id"], "i")
        self.assertNotIn("instance_id", call["missing_reasons"])
        self.assertEqual(call["provenance"][-1]["file"], "hardware-execution-records.json")
        self.assertIsNone(call["end_ns"])
        self.assertEqual(tables["runs"][0]["status"], "interrupted")

    def test_cross_binding(self):
        for field in ("task_id", "op_id", "attempt_id", "clock_id", "pool_id", "instance_id"):
            with self.subTest(field=field):
                self.hardware["records"] = [{**self.record, field: "other"}]
                with self.assertRaises(ValueError):
                    self.project()

    def test_duplicates_and_foreign_runs(self):
        self.hardware["records"] = [self.record, self.record]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.project()
        self.hardware["records"] = [self.record]
        self.hardware["run_id"] = "other"
        with self.assertRaisesRegex(ValueError, "run_mismatch"):
            self.project()

    def test_deployment_conflict(self):
        self.write("deployment", dict(run_id="r", deployment_key="different", gpu_uuid="gpu"))
        with self.assertRaisesRegex(ValueError, "deployment_mismatch"):
            self.project()
