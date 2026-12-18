import asyncio
import unittest

from agent_scheduler.measurement.template_runner import run_workload
from agent_scheduler.measurement.templates import make_task


class TemplateTests(unittest.IsolatedAsyncioTestCase):
    async def test_fork_join_runs_every_ready_branch(self):
        task = make_task("T4", 0, 2, 0, 4096, 1, 134217728)
        rows = task["calls"]
        self.assertEqual([r["kind"] for r in rows], ["cpu", "gpu", "gpu", "gpu"])
        self.assertEqual(rows[-1]["deps"], [r["call_id"] for r in rows[1:-1]])
        arrived = []
        barrier = asyncio.Event()

        async def execute(task, row):
            arrived.append(row["call_id"])
            if row in rows[1:-1]:
                if len(arrived) == 3:
                    barrier.set()
                await asyncio.wait_for(barrier.wait(), 0.1)
            return True

        self.assertTrue(await run_workload([task], execute, execute))
        self.assertEqual(arrived[-1], rows[-1]["call_id"])
        self.assertEqual([r["input_tokens"] for r in rows[1:]], [1433, 1433, 819])

    async def test_failed_call_does_not_launch_descendants(self):
        task = make_task("T3", 0, 1, 0, 4096, 1, 134217728)
        seen = []

        async def reject(task, row):
            seen.append(row["call_id"])
            return False

        with self.assertRaises(RuntimeError):
            await run_workload([task], reject, reject)
        self.assertEqual(seen, ["t0.0"])
