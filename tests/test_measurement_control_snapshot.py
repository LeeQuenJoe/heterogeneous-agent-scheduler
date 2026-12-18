import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.hardware_runtime import HardwareRuntime


class ControlSnapshotTests(unittest.TestCase):
    def test_decrease_preserves_ledger_and_tracks_drain(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = HardwareRuntime(
                Path(directory),
                "run",
                "clock",
                {"version": 0, "gpu.max_inflight": 2},
                True,
            )
            runtime.ledger.update(a={"gpu_slots": 1}, b={"gpu_slots": 1})
            runtime.observe(
                {
                    "type": "control_effective",
                    "control_version": 1,
                    "payload": {"request_id": "r", "knob": "gpu.max_inflight", "new": 1},
                },
                {"event_id": "proof"},
            )
            controls = runtime.snapshot()["runtime"]["controls"]
            self.assertEqual(controls["version"], 1)
            self.assertTrue(controls["draining"])
            self.assertEqual(controls["inflight"], 2)
            self.assertEqual(controls["last_request"]["event_id"], "proof")
            runtime.ledger.pop("a")
            self.assertFalse(runtime.snapshot()["runtime"]["controls"]["draining"])
            self.assertEqual(len(runtime.ledger), 1)
            runtime.observe(
                {
                    "type": "control_rejected",
                    "control_version": 1,
                    "payload": {"request_id": "bad", "new": 9},
                },
                {"event_id": "rejection"},
            )
            self.assertEqual(runtime.controls["values"]["gpu.max_inflight"], 1)
