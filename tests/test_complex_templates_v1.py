"""CPU-only checks of the frozen matrix and the workload callback."""

import argparse
import asyncio
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import complex_templates_analysis_v1 as analysis  # noqa: E402
import complex_templates_v1 as experiment  # noqa: E402


class MatrixTests(unittest.TestCase):
    def test_paired_design_and_execution(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "matrix"
            args = argparse.Namespace(
                output=root,
                vllm="/v",
                model="/m",
                expected_boot="b",
                gpu_uuid="g",
                cuda_home=None,
                port=18888,
            )
            experiment.plan(args)
            plan = experiment.read(root / "plan.json")
            self.assertEqual(len(plan["runs"]), 8)
            for index, row in enumerate(plan["runs"]):
                tasks = plan["traces"][str(row["seed"])]
                self.assertEqual(
                    sorted(t["template"] for t in tasks), sorted(["T1", "T2", "T3", "T4"] * 2)
                )
                self.assertEqual(plan["runs"][7 - index]["mode"], row["mode"])
                batches = []

                async def fake_execute(group, *unused):
                    batches.append(group)
                    return dict(
                        complete=True, calls={c["call_id"]: True for t in group for c in t["calls"]}
                    )

                async def fake_run(dest, **kw):
                    self.assertEqual(kw["temperature_stop_c"], 90)
                    self.assertEqual(kw["initial_gpu_max_inflight"], row["slots"])
                    dest.mkdir()
                    ok = await kw["workload"](None, "clock", None, asyncio.Event(), {})
                    return dict(status="passed_checks", owned_workload_complete=ok)

                args.run_id = row["id"]
                with (
                    patch.object(
                        experiment.owned_gpu_smoke, "gpu_status", return_value={"temperature_c": 60}
                    ),
                    patch.object(experiment.owned_gpu_smoke, "run", side_effect=fake_run),
                    patch.object(
                        experiment.template_collection, "execute", side_effect=fake_execute
                    ),
                ):
                    asyncio.run(experiment.run(args))
                self.assertEqual([t for group in batches for t in group], tasks)
                self.assertEqual(len(batches), 8 if row["mode"].startswith("isolated") else 1)

    def test_confirmation_times_distinguish_event_and_payload(self):
        sent = dict(clock_id="local", t_ns=1)
        for kind, time_key, clock_key in [
            ("cpu", "confirmation_received_ns", "confirmation_clock_id"),
            ("gpu", "backend_confirmed_ns", "backend_confirmed_clock_id"),
        ]:
            payload = {time_key: 4, clock_key: "local"}
            end = dict(clock_id="local", t_ns=5, payload=payload)
            self.assertEqual(analysis.confirmed_interval(kind, sent, end), (1, 4))
            payload[clock_key] = "other"
            with self.assertRaises(ValueError):
                analysis.confirmed_interval(kind, sent, end)
            payload[clock_key] = "local"
            payload[time_key] = 6
            with self.assertRaises(ValueError):
                analysis.confirmed_interval(kind, sent, end)

    def test_overlap_uses_unions(self):
        spans = [
            ("cpu", 0, 5_000_000),
            ("gpu", 1_000_000, 4_000_000),
            ("gpu", 2_000_000, 6_000_000),
        ]
        self.assertEqual(analysis.intersection_ms(spans), 4)


if __name__ == "__main__":
    unittest.main()
