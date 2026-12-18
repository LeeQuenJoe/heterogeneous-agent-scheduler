import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from agent_scheduler.measurement.joint_runner import workload


class JointTests(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_cpu_retains_reservation_and_blocks_gpu(self):
        collector = AsyncMock()
        collector.emit.return_value = {"event_id": "r:unknown"}
        gpu = AsyncMock()
        ledger = {}
        with patch(
            "agent_scheduler.measurement.joint_runner.run_cpu_attempt",
            side_effect=RuntimeError("lost receipt"),
        ):
            self.assertFalse(await workload(collector, "clock", gpu, asyncio.Event(), ledger))
        self.assertEqual(ledger, {"cpu-reservation": {"cpu_slots": 1}})
        self.assertFalse(gpu.called)
        types = [call.args[0]["type"] for call in collector.emit.call_args_list]
        self.assertEqual(types.count("end"), 1)
        self.assertIn("unknown", types)
        self.assertNotIn("release", types)

    async def test_success_wakes_with_received_end_and_releases(self):
        collector = AsyncMock()
        collector.emit.return_value = {"event_id": "r:wait"}
        gpu = AsyncMock(return_value=True)
        ledger = {}
        with patch(
            "agent_scheduler.measurement.joint_runner.run_cpu_attempt",
            return_value={"status": "ok", "event_id": "r:backend", "end_event_id": "r:end"},
        ):
            self.assertTrue(await workload(collector, "clock", gpu, asyncio.Event(), ledger))
        self.assertEqual(ledger, {})
        self.assertEqual(
            gpu.call_args.kwargs["resolved_parent_attempts"][0]["evidence_event_id"], "r:end"
        )
        wake = [
            call.args[0] for call in collector.emit.call_args_list if call.args[0]["type"] == "wake"
        ][0]
        self.assertEqual(wake["caused_by_event_id"], "r:end")
