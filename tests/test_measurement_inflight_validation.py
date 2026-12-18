import asyncio
import unittest

from agent_scheduler.measurement.inflight_control import InflightControl
from agent_scheduler.measurement.validate_events import validate_decisions


class InflightValidationTests(unittest.TestCase):
    def setUp(self):
        self.rows = []
        self.emit(
            "run_started",
            {"initial_controls": {"version": 0, "gpu.max_inflight": 2, "gpu.kv_budget_tokens": 8}},
        )

    def emit(self, kind, payload, *, call=None, version=0):
        seq = len(self.rows) + 1
        self.rows.append(
            dict(
                type=kind,
                payload=payload,
                call_id=call,
                attempt_id=0 if call else None,
                reservation_id=call,
                event_id=f"r:{seq}",
                seq=seq,
                clock_id="c",
                t_ns=seq,
                emitted_clock_id="c",
                emitted_ns=seq,
                control_version=version,
            )
        )

    def reserve(self, call, version=0, **resources):
        self.emit("reserve", {"resources": resources}, call=call, version=version)

    def change(self, old=2, new=1):
        transition = dict(
            request_id="op",
            knob="gpu.max_inflight",
            old=old,
            new=new,
            expected_version=0,
            version_before=0,
            version_after=1,
        )
        inflight = sum(
            row["payload"].get("resources", {}).get("gpu_slots", 0)
            for row in self.rows
            if row["type"] == "reserve"
        )
        transition.update(inflight=inflight, draining=inflight > new)
        for kind in ("control_requested", "control_accepted", "control_effective"):
            self.emit(kind, transition.copy(), version=int(kind == "control_effective"))
            if kind != "control_requested":
                self.rows[-1]["caused_by_event_id"] = self.rows[-2]["event_id"]

    def errors(self):
        return validate_decisions(self.rows, [])

    def test_lower_while_unknown_and_drain(self):
        self.reserve("a", gpu_slots=1, kv_tokens=3)
        self.reserve("b", gpu_slots=1, kv_tokens=3)
        self.emit("unknown", {}, call="a")
        self.change()
        self.reserve("cpu", version=1, cpu_slots=1)
        self.assertEqual(self.errors(), [])
        self.emit("release", {"resources": {"gpu_slots": 1, "kv_tokens": 3}}, call="b")
        self.reserve("c", version=1, gpu_slots=1, kv_tokens=3)
        self.assertIn("admission_limit_exceeded:gpu_slots:2>1", self.errors())

    def test_raising_retains_kv_limit_and_token_cap_version(self):
        self.change(new=3)
        for call in "abc":
            self.reserve(call, version=1, gpu_slots=1, kv_tokens=2)
            self.emit("admitted", {"max_tokens_control_version": 0}, call=call, version=1)
        self.assertEqual(self.errors(), [])
        self.rows[-1]["payload"]["max_tokens_control_version"] = 1
        self.assertTrue(any(e.startswith("cap_control_version_mismatch:") for e in self.errors()))
        self.rows[-2]["payload"]["resources"]["kv_tokens"] = 5
        self.assertIn("admission_limit_exceeded:kv_tokens:9>8", self.errors())

    def test_reordered_or_altered_effective_event(self):
        self.change()
        self.rows[-1]["payload"]["new"] = 4
        self.assertIn("inflight_control_request_mismatch", self.errors())
        self.rows[-1], self.rows[-2] = self.rows[-2], self.rows[-1]
        self.assertIn("effective_without_unique_acceptance", self.errors())

    def test_completed_run_requires_changed_acceptance_to_take_effect(self):
        self.change()
        self.rows.pop()
        self.assertEqual(self.errors(), [])
        self.emit("run_ended", {})
        self.assertIn("inflight_control_missing_effective", self.errors())


class ReplayLiveGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_queue_drains_and_preserves_fifo_with_kv_pressure(self):
        fixture = InflightValidationTests()
        fixture.setUp()
        ledger = {}
        waits = asyncio.Queue()
        order = []

        async def emit(kind, payload, **fields):
            fixture.emit(
                kind, payload, call=fields.get("call_id"), version=fields["control_version"]
            )
            row = fixture.rows[-1]
            row.update(fields)
            if kind == "wait":
                waits.put_nowait(row["call_id"])
            return row

        gate = InflightControl("run", 2, 3, 8, ledger, emit, asyncio.Event())

        async def admission(call, demand):
            async with gate.admission(demand, {"call_id": call}) as version:
                resources = dict(gpu_slots=1, kv_tokens=demand)
                ledger[call] = resources
                fixture.reserve(call, version=version, **resources)
                fixture.emit(
                    "admitted", {"max_tokens_control_version": 0}, call=call, version=version
                )
                order.append(call)

        async def release(call):
            fixture.emit("release", {"resources": ledger.pop(call)}, call=call)
            await gate.released(fixture.rows[-1]["event_id"])

        async def change(request, value, version):
            return await gate.apply(
                dict(
                    run_id="run",
                    request_id=request,
                    expected_version=version,
                    knob="gpu.max_inflight",
                    value=value,
                )
            )

        await admission("a", 3)
        await admission("b", 3)
        low = await change("lower", 1, 0)
        self.assertTrue(low["draining"])
        self.assertEqual(await change("stale", 2, 0), await change("stale", 2, 0))
        c = asyncio.create_task(admission("c", 6))
        self.assertEqual(await asyncio.wait_for(waits.get(), 1), "c")
        d = asyncio.create_task(admission("d", 1))
        self.assertEqual(await asyncio.wait_for(waits.get(), 1), "d")
        await release("a")
        await asyncio.sleep(0)
        self.assertEqual(order, ["a", "b"])
        await change("raise", 3, 1)
        await asyncio.sleep(0)
        self.assertEqual(order, ["a", "b"])
        await release("b")
        await asyncio.wait_for(asyncio.gather(c, d), 1)
        self.assertEqual(order, ["a", "b", "c", "d"])
        fixture.emit("run_ended", {})
        self.assertEqual(fixture.errors(), [])
