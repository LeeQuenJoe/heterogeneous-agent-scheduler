import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.cpu_runtime import read_cgroup_sample, run
from agent_scheduler.measurement.projection import project_run


class CPUAccountingTests(unittest.TestCase):
    def test_missing_peak_stays_unknown_and_throttling_is_not_usage(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            (p / "cpu.stat").write_text(
                "usage_usec 110\nuser_usec 90\nsystem_usec 20\n"
                "throttled_usec 55\nnr_periods 3\nnr_throttled 1\n"
            )
            (p / "memory.current").write_text("123")
            (p / "cgroup.events").write_text("frozen 0\npopulated 1\n")
            sample = read_cgroup_sample(p, "test", 1)
            self.assertFalse(sample["valid"])
            self.assertIsNone(sample["metrics"]["memory_peak_bytes"])
            self.assertEqual(sample["metrics"]["cpu_usage_usec"], 110)
            self.assertEqual(sample["metrics"]["cpu_throttled_usec"], 55)
            (p / "memory.peak").write_text("456")
            observed = read_cgroup_sample(p, "test", 2)
            self.assertTrue(observed["valid"])
            self.assertEqual(observed["metrics"]["memory_peak_bytes"], 456)

    @unittest.skipUnless(os.environ.get("RUN_CPU_CGROUP_TESTS") == "1", "requires user systemd")
    def test_terminal_samples_match_call_and_precede_teardown(self):
        with tempfile.TemporaryDirectory() as d:
            for mode in ("ok", "error", "cancel", "freeze"):
                with self.subTest(mode=mode):
                    path = Path(d) / mode
                    report = asyncio.run(run(path, mode))
                    self.assertEqual(report["status"], "passed_checks", report["errors"])
                    (call,) = project_run(path)["calls"]
                    rows = [
                        json.loads(line)
                        for line in (path / "events.jsonl").read_text().splitlines()
                    ]
                    (terminal,) = [e for e in rows if e["type"] == "backend_end"]
                    data = terminal["payload"]["cpu_accounting"]
                    self.assertEqual(data["scope"], "cgroup_through_pre_exit")
                    (sample,) = [e for e in rows if e["event_id"] == data["sample_event_id"]]
                    self.assertLess(sample["seq"], terminal["seq"])
                    self.assertEqual(data["counters"], sample["payload"]["sample"]["metrics"])
                    self.assertEqual(data["counters"]["cpu_usage_usec"], call["cpu_usage_us"])
                    self.assertEqual(data["counters"]["memory_peak_bytes"], call["mem_peak_bytes"])
                    self.assertIsNone(call["backend_end_ns"])
                    self.assertTrue(terminal["payload"]["cgroup_removed"])
