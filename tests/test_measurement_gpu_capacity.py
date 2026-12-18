import asyncio
import unittest

from agent_scheduler.measurement.owned_gpu_smoke import GPUCapacity


class CapacityTests(unittest.IsolatedAsyncioTestCase):
    async def test_queued_requests_remain_visible_during_handoff(self):
        gate = GPUCapacity()
        waiting = []
        admitted = []

        async def contender(index):
            waiting.append(gate.pending)
            async with gate.claim():
                admitted.append(index)
                await asyncio.sleep(0)

        async with gate.claim():
            jobs = [asyncio.create_task(contender(index)) for index in range(3)]
            await asyncio.sleep(0)
            self.assertEqual(gate.pending, 4)
            self.assertFalse(admitted)
        self.assertEqual(gate.pending, 3)
        await asyncio.gather(*jobs)
        self.assertEqual(waiting, [1, 2, 3])
        self.assertEqual(admitted, [0, 1, 2])
        self.assertEqual(gate.pending, 0)
