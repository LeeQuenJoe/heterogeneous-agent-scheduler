import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.resource_probe import read_sample, run


class ProbeTests(unittest.TestCase):
    def test_counters_and_missing_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "stat").write_text("cpu 10 20 30 40 50 60 70 80 10 20\n")
            (root / "meminfo").write_text("MemTotal: 100 kB\nMemAvailable: 20 kB\n")
            s = read_sample("test", 1, root)
            self.assertEqual(s["metrics"]["cpu_total_ticks"], 360)
            self.assertEqual(s["metrics"]["mem_available_bytes"], 20480)
            self.assertTrue(s["valid"])
            self.assertLessEqual(s["collect_start_ns"], s["collect_end_ns"])
            (root / "stat").unlink()
            s = read_sample("test", 2, root)
            self.assertIsNone(s["metrics"]["cpu_total_ticks"])
            self.assertFalse(s["metric_validity"]["cpu_total_ticks"])
            self.assertFalse(s["valid"])
            self.assertTrue(s["errors"])

    def test_run_and_exclusive_output(self):
        async def exercise():
            with tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / "run"
                ident = dict(host_id="fixture", boot_id="fixture", clock_id="fixture:monotonic")

                def probe(clock, seq):
                    return read_sample(clock, seq, Path(tmp) / "missing")

                report = await run(output, 2, 0.001, probe=probe, ident=ident)
                rows = [json.loads(x) for x in (output / "events.jsonl").read_text().splitlines()]
                self.assertEqual(
                    [r["type"] for r in rows],
                    ["run_started", "sample_collected", "sample_collected", "run_ended"],
                )
                self.assertEqual(rows[-1]["payload"]["status"], "invalid")
                self.assertEqual(report["flushed_seq"], 4)
                for row in rows[1:3]:
                    self.assertLessEqual(
                        row["payload"]["sample"]["collect_end_ns"], row["emitted_ns"]
                    )
                with self.assertRaises(FileExistsError):
                    await run(output, 2, 0.001, probe=probe, ident=ident)

        asyncio.run(exercise())
