import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.cpu_runtime import read_cgroup_sample


class CgroupSampleTests(unittest.TestCase):
    def test_missing_counter_is_null_and_other_counters_are_retained(self):
        with tempfile.TemporaryDirectory() as directory:
            group = Path(directory)
            (group / "cpu.stat").write_text("usage_usec 10\n")
            (group / "cgroup.events").write_text("frozen 0\npopulated 1\n")
            (group / "memory.current").write_text("8192\n")
            sample = read_cgroup_sample(group, "clock", 1)
            self.assertEqual(sample["metrics"]["cpu_usage_usec"], 10)
            self.assertEqual(sample["metrics"]["memory_current_bytes"], 8192)
            self.assertIsNone(sample["metrics"]["cpu_throttled_usec"])
            self.assertFalse(sample["metric_validity"]["cpu_throttled_usec"])
            self.assertFalse(sample["valid"])
            self.assertEqual(sample["errors"][0]["source"], "cpu.stat")
