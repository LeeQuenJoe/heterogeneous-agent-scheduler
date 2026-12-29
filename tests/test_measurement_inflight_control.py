import asyncio
import json
import stat
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.control_socket import serve_control
from agent_scheduler.measurement.inflight_control import KNOB, InflightControl


class InflightControlTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.events = []
        self.ledger = {}
        self.stopped = asyncio.Event()
        self.gate = InflightControl("run-a", 2, 3, 128, self.ledger, self.emit, self.stopped)

    async def emit(self, kind, payload, **fields):
        event = dict(event_id=str(len(self.events) + 1), type=kind, payload=dict(payload), **fields)
        self.events.append(event)
        return {"event_id": event["event_id"]}

    def command(self, value, expected=0, request="change-1"):
        return dict(
            run_id="run-a", request_id=request, expected_version=expected, knob=KNOB, value=value
        )

    async def admit(self, key, tokens):
        async with self.gate.admission(tokens, {"call_id": key}) as version:
            self.ledger[key] = {"gpu_slots": 1, "kv_tokens": tokens}
            await self.emit("admitted", {}, call_id=key, control_version=version)

    async def release(self, key):
        del self.ledger[key]
        receipt = await self.emit("release", {}, call_id=key)
        await self.gate.released(receipt["event_id"])
        return receipt["event_id"]

    async def test_effective_limit_does_not_revoke_or_admit_at_equality(self):
        await self.admit("first", 32)
        await self.admit("second", 32)
        later = asyncio.create_task(self.admit("third", 16))
        await asyncio.sleep(0)
        receipt = await self.gate.apply(self.command(1))
        self.assertEqual(
            (receipt["effective_value"], receipt["version"], receipt["inflight"]), (1, 1, 2)
        )
        self.assertTrue(receipt["draining"])
        self.assertEqual(set(self.ledger), {"first", "second"})
        await self.release("first")
        await asyncio.sleep(0)
        self.assertFalse(later.done())
        cause = await self.release("second")
        await asyncio.wait_for(later, 1)
        self.assertEqual(self.events[-2]["caused_by_event_id"], cause)
        self.assertEqual(self.events[-1]["control_version"], 1)

    async def test_increase_wakes_only_fifo_head_that_fits_both_budgets(self):
        await self.gate.apply(self.command(1))
        await self.admit("old", 64)
        tasks = [
            asyncio.create_task(self.admit(key, tokens))
            for key, tokens in (("large", 96), ("small", 16), ("tiny", 16))
        ]
        await asyncio.sleep(0)
        await self.gate.apply(self.command(2, 1, "raise"))
        await asyncio.sleep(0)
        self.assertFalse(any(t.done() for t in tasks))
        await self.release("old")
        await asyncio.wait_for(asyncio.gather(*tasks[:2]), 1)
        self.assertFalse(tasks[2].done())
        await self.gate.apply(self.command(3, 2, "raise-again"))
        await asyncio.wait_for(tasks[2], 1)
        self.assertEqual(self.events[-2]["reason"], "gpu_limit_increased")
        self.assertEqual(self.events[-1]["control_version"], 3)

    async def test_unknown_retains_slot_and_stop_wakes_waiter(self):
        await self.gate.apply(self.command(1))
        await self.admit("unknown", 16)
        watcher = asyncio.create_task(self.gate.wake_on_stop())
        later = asyncio.create_task(self.admit("late", 16))
        await asyncio.sleep(0)
        self.stopped.set()
        await watcher
        with self.assertRaisesRegex(RuntimeError, "admission_stopped"):
            await asyncio.wait_for(later, 1)
        self.assertEqual(set(self.ledger), {"unknown"})

    async def test_receipt_replay_and_conflict_across_versions(self):
        first = self.command(1)
        accepted = await self.gate.apply(first)
        self.assertEqual(
            [e["type"] for e in self.events],
            ["control_requested", "control_accepted", "control_effective"],
        )
        self.assertEqual(await self.gate.apply(first), accepted)
        self.assertEqual(len(self.events), 3)
        conflict = await self.gate.apply(self.command(3))
        stale = await self.gate.apply(self.command(3, 0, "stale"))
        noop = await self.gate.apply(self.command(1, 1, "same"))
        out_of_range = await self.gate.apply(self.command(4, 1, "range"))
        self.assertEqual(
            [x["reason"] for x in (conflict, stale, noop, out_of_range)],
            ["conflicting_request_id", "stale_version", "no_change", "outside_configured_range"],
        )
        for request in [
            dict(first, run_id="another"),
            dict(first, value=True),
            dict(first, extra="x"),
        ]:
            self.assertFalse((await self.gate.apply(request))["accepted"])
        self.assertEqual(self.gate.version, 1)
        self.assertEqual(sum(e["type"] == "control_effective" for e in self.events), 1)

    async def test_run_socket_bound_to_run_and_removed_after_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            path = directory / "control.sock"
            async with serve_control(directory, self.gate.apply):
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

                async def exchange(wire):
                    reader, writer = await asyncio.open_unix_connection(path)
                    writer.write(wire + b"\n")
                    await writer.drain()
                    response = json.loads(await reader.readline())
                    writer.close()
                    await writer.wait_closed()
                    return response

                for wire, reason in [
                    (b"x" * 4200, "invalid_frame"),
                    (b"[]", "invalid_frame"),
                    (json.dumps(dict(self.command(1), run_id="stale")).encode(), "wrong_run"),
                ]:
                    self.assertEqual((await exchange(wire))["reason"], reason)
                response = await exchange(json.dumps(self.command(1)).encode())
                self.assertEqual(response["status"], "effective")
            self.assertFalse(path.exists())

    async def test_rotation_respects_task_fifo_and_waits_for_budget(self):
        gate = InflightControl(
            "run", 2, 2, 128, self.ledger, self.emit, self.stopped, rotation=("a", "b", "c")
        )
        order = []

        async def submit(t, k, demand):
            async with gate.admission(demand, {"task_id": t, "call_id": k}):
                order.append(k)
                self.ledger[k] = {"gpu_slots": 1, "kv_tokens": demand}

        async def free(k):
            del self.ledger[k]
            await gate.released(k)
            await asyncio.sleep(0)

        await submit("a", "a1", 64)
        await submit("a", "a2", 64)
        jobs = [
            asyncio.create_task(submit(*args))
            for args in [("a", "a3", 16), ("c", "c1", 16), ("b", "b1", 96), ("b", "b2", 16)]
        ]
        await asyncio.sleep(0)
        await free("a1")
        self.assertEqual(order, ["a1", "a2"])
        await free("a2")
        await asyncio.sleep(0)
        self.assertEqual(order, ["a1", "a2", "b1", "c1"])
        await free("b1")
        await free("c1")
        await asyncio.wait_for(asyncio.gather(*jobs), 1)
        self.assertEqual(order[-2:], ["a3", "b2"])
        with self.assertRaises(ValueError):
            await submit("outside", "other", 16)
