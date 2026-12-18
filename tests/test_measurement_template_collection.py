import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from agent_scheduler.measurement.template_collection import execute, four_tasks


class TemplateCollectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_cpu_stops_other_admissions_and_retains_slot(self):
        rows = [dict(call_id=f"t.{i}", kind="cpu", deps=[], cpu_work="parse") for i in range(2)]
        tasks = [dict(task_id="t", template="test", seed=0, arrival_offset_ms=0, calls=rows)]

        async def fail(*args, **kwargs):
            await asyncio.sleep(0.01)
            raise RuntimeError("lost_confirmation")

        ledger = {}
        gpu = AsyncMock()
        with patch(
            "agent_scheduler.measurement.template_collection.run_cpu_attempt", side_effect=fail
        ) as cpu:
            result = await execute(tasks, None, "clock", gpu, asyncio.Event(), ledger)
        self.assertFalse(result["complete"])
        self.assertEqual(cpu.call_count, 1)
        self.assertEqual(ledger, {"cpu:t.0": {"cpu_slots": 1}})
        self.assertEqual(result["calls"]["t.1"]["status"], "not_started")
        self.assertFalse(gpu.called)

    async def test_timer_io_is_explicit_and_off_run_completes_without_events(self):
        tasks = [
            dict(
                task_id="t",
                template="test",
                seed=0,
                arrival_offset_ms=0,
                calls=[dict(call_id="io", kind="io", deps=[], io_ms=1)],
            )
        ]
        result = await execute(tasks, None, "clock", AsyncMock(), asyncio.Event(), {})
        self.assertTrue(result["complete"])
        self.assertEqual(result["calls"]["io"]["io_ms"], 1)
        self.assertGreater(result["foreground_ns"], 0)

    def test_four_template_declarations_preserve_join_and_caps(self):
        tasks = four_tasks()
        self.assertEqual([task["template"] for task in tasks], ["T1", "T2", "T3", "T4"])
        t4 = tasks[3]["calls"]
        self.assertEqual(set(t4[-1]["deps"]), {row["call_id"] for row in t4[1:-1]})
        self.assertEqual(t4[-1]["output_tokens"], 48)
        self.assertTrue(
            all(
                row["input_tokens"] + row["output_tokens"] <= 2048
                for task in tasks
                for row in task["calls"]
                if row["kind"] == "gpu"
            )
        )


class AdmissionLimitTests(unittest.TestCase):
    def test_recorded_budget_is_enforced_by_validator(self):
        import json
        import tempfile
        from pathlib import Path

        from agent_scheduler.measurement.simulate import run
        from agent_scheduler.measurement.validate_events import validate_decisions

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            asyncio.run(run(path))
            manifest = json.loads((path / "manifest.json").read_text())
            rows = [json.loads(line) for line in (path / "events.jsonl").read_text().splitlines()]
            rows[0]["payload"]["initial_controls"].update(
                {"gpu.max_inflight": 1, "gpu.kv_budget_tokens": 31}
            )
            errors = validate_decisions(rows, manifest["calls"])
            self.assertTrue(
                any(error.startswith("admission_limit_exceeded:kv_tokens") for error in errors)
            )
