import asyncio
import base64
import json
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

from agent_scheduler.hardware.contracts import ExecutionRecord, Operation, PoolInfo, PoolState
from agent_scheduler.measurement.collector import Collector
from agent_scheduler.measurement.hardware_runtime import HardwareRuntime, active, kv_capacity
from agent_scheduler.measurement.owned_gpu_smoke import kv_reservation, record_call


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)
        self.runtime = HardwareRuntime(self.output, "run", "local-clock", {"version": 0}, True)
        self.runtime.register(
            PoolInfo(
                pool_id="llm-main",
                kind="llm",
                device_ids=("gpu",),
                model_id="/models/test",
                max_context_tokens=128,
            ),
            "instance",
            "deployment",
            {"kv_capacity_tokens": None},
        )

    def test_capacity_requires_unambiguous_owned_log(self):
        self.assertIsNone(kv_capacity(self.output))
        (self.output / "vllm-stdout.log").write_text("GPU KV cache size: 8,192 tokens")
        self.assertEqual(kv_capacity(self.output), 8192)
        (self.output / "vllm-stderr.log").write_text("GPU KV cache size: 4,096 tokens")
        self.assertIsNone(kv_capacity(self.output))

    async def test_gpu_uses_verified_http_evidence_and_checks_instance(self):
        body = dict(
            model="alias",
            choices=[dict(text="a", finish_reason="length")],
            usage=dict(prompt_tokens=2, completion_tokens=1, total_tokens=3),
        )
        response = dict(
            status=200,
            error=None,
            body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
            sent_ns=1,
            received_ns=2,
        )
        request = dict(model="alias", prompt=[1, 2], max_tokens=1)
        with patch(
            "agent_scheduler.measurement.owned_gpu_smoke.exchange",
            new=AsyncMock(return_value=response),
        ) as http:
            self.assertEqual(
                await self.runtime.gpu(request, "t", "a", 2, 1, asyncio.Event(), 1, None), response
            )
            self.runtime.catalog.set_instance(
                PoolState(pool_id="llm-main", instance_id="replacement", health="ready"),
                time.monotonic_ns(),
                "local-clock",
            )
            sent = AsyncMock()
            refusal = await self.runtime.gpu(
                request, "t", "b", 2, 1, asyncio.Event(), 1, None, sent
            )
            self.assertEqual(refusal["error"], "instance_mismatch")
            sent.assert_not_awaited()
            http.assert_awaited_once()
        first, second = self.runtime.records
        self.assertEqual(
            (first["output_tokens"], first["confirmed_ns"], first["backend_end_ns"]), (1, 2, None)
        )
        self.assertEqual(second["status"], "rejected")

    async def test_unknown_http_and_live_state(self):
        with patch(
            "agent_scheduler.measurement.owned_gpu_smoke.exchange",
            new=AsyncMock(
                return_value=dict(status=None, error="request_timeout", sent_ns=1, received_ns=2)
            ),
        ):
            await self.runtime.gpu(
                dict(prompt=[3], max_tokens=1, model="alias"),
                "t",
                "a",
                1,
                1,
                asyncio.Event(),
                1,
                None,
            )
        self.assertFalse(self.runtime.records[0]["terminal_known"])
        self.assertIsNone(self.runtime.records[0]["confirmed_ns"])
        self.runtime.observe(
            dict(type="reserve", reservation_id="r", payload={"resources": {"gpu_slots": 1}}), {}
        )
        self.runtime.observe(
            dict(
                type="wait",
                task_id="t",
                call_id="a",
                attempt_id=0,
                reason="gpu_capacity",
                payload={},
            ),
            {},
        )
        self.runtime.writer = asyncio.create_task(self.runtime.publish())
        await self.runtime.close()
        live = json.loads((self.output / "live-state.json").read_text())
        self.assertEqual(live["runtime"]["ledger"], {"r": {"gpu_slots": 1}})
        self.assertEqual(live["runtime"]["calls"][0]["reason"], "gpu_capacity")
        self.assertEqual(live["resources"][0]["state"]["metrics"], {"kv_capacity_tokens": None})
        records = json.loads((self.output / "hardware-execution-records.json").read_text())
        self.assertEqual(records["records"][0]["status"], "failed")

    async def test_cpu_executor_is_distinct_from_attempt_cgroup(self):
        self.runtime.register(
            PoolInfo(pool_id="cpu-main", kind="cpu", device_ids=("cpu",)), "executor", None, {}
        )
        execute = AsyncMock(
            return_value=dict(
                status="ok",
                unit="worker.service",
                pid=123,
                cgroup_path="/worker.service",
                event_id="end-1",
                confirmed_ns=20,
            )
        )
        await self.runtime.cpu(execute, None, "local-clock", "t", "c", "json", 100)
        self.assertEqual(self.runtime.records[0]["instance_id"], "executor")
        self.assertEqual(self.runtime.records[0]["evidence"]["pid"], 123)
        execute.assert_awaited_once()

    async def test_disabled_output(self):
        off = HardwareRuntime(self.output, "off", "local-clock", {"version": 0}, False)
        await off.close()
        self.assertEqual(list(self.output.iterdir()), [])

    async def test_cancelled_waiter_and_duplicate_share_owner_and_one_receipt(self):
        self.runtime.register(
            PoolInfo(pool_id="cpu-main", kind="cpu", device_ids=("cpu",)), "executor", None, {}
        )
        op = Operation(task_id="t", op_id="r", pool_id="cpu-main", attempt_id=0, kind="cpu")
        entered, finish = asyncio.Event(), asyncio.Event()

        async def execute(op):
            entered.set()
            await finish.wait()
            return ExecutionRecord(
                task_id="t",
                op_id="r",
                pool_id="cpu-main",
                attempt_id=0,
                instance_id="executor",
                status="succeeded",
                terminal_known=True,
                confirmed_ns=10,
                end_ns=10,
                clock_id="local-clock",
            )

        original = AsyncMock(side_effect=execute)
        duplicate = AsyncMock()
        first = asyncio.create_task(self.runtime.submit(op, original, {}))
        await entered.wait()
        repeat = asyncio.create_task(self.runtime.submit(op, duplicate, {}))
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        refused = await self.runtime.submit(replace(op, payload={"different": True}), duplicate, {})
        self.assertEqual(refused.error, "conflicting_operation")
        finish.set()
        self.assertEqual((await repeat).status, "succeeded")
        self.assertEqual((await self.runtime.submit(op, duplicate, {})).status, "succeeded")
        self.assertEqual(len(self.runtime.records), 1)
        original.assert_awaited_once()
        duplicate.assert_not_awaited()

    async def test_invalid_backend_identity_retains_rounded_reservation(self):
        collector = await Collector(self.output / "events.jsonl", "run", "local-clock").start()
        token = active.set(self.runtime)
        ledger = {}

        async def exchange(*args):
            self.runtime.instances["llm-main"] = "foreign-instance"
            body = dict(
                model="model",
                choices=[dict(text="ok", finish_reason="stop")],
                usage=dict(prompt_tokens=3, completion_tokens=1, total_tokens=4),
            )
            return dict(
                status=200,
                error=None,
                sent_ns=1,
                received_ns=2,
                body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
            )

        try:
            with patch("agent_scheduler.measurement.owned_gpu_smoke.exchange", new=exchange):
                ok = await record_call(
                    collector,
                    "local-clock",
                    self.output,
                    "model",
                    1234,
                    asyncio.Event(),
                    2,
                    ledger,
                    input_tokens=3,
                    max_tokens=1,
                    kv_block_tokens=16,
                )
            self.assertFalse(ok)
        finally:
            active.reset(token)
            await collector.close()
        events = [
            json.loads(line) for line in (self.output / "events.jsonl").read_text().splitlines()
        ]
        self.assertEqual(next(iter(ledger.values()))["kv_tokens"], 16)
        self.assertEqual([e["type"] for e in events if e["type"] in ("release", "end")], ["end"])
        self.assertEqual(self.runtime.records[0]["error"], "unmatched_backend_record")
        self.assertFalse(self.runtime.records[0]["terminal_known"])

    def test_kv_budget_uses_entire_blocks(self):
        self.assertEqual(kv_reservation(1433, 32, 16), 1472)
        self.assertEqual(kv_reservation(1008, 16, 16), 1024)
        with self.assertRaises(ValueError):
            kv_reservation(1, 1, 0)

    async def test_gpu_uses_frozen_request_for_wire_and_validation(self):
        request = dict(model="original", prompt=[1, 2], max_tokens=1)

        async def mutate():
            request.update(model="different", max_tokens=2)
            request["prompt"].append(3)

        async def exchange(url, body, *args):
            wire = json.loads(body)
            self.assertEqual(wire, dict(model="original", prompt=[1, 2], max_tokens=1))
            body = dict(
                model=wire["model"],
                choices=[dict(text="ok", finish_reason="stop")],
                usage=dict(prompt_tokens=2, completion_tokens=1, total_tokens=3),
            )
            return dict(
                status=200,
                error=None,
                sent_ns=1,
                received_ns=2,
                body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
            )

        with patch("agent_scheduler.measurement.owned_gpu_smoke.exchange", new=exchange):
            response = await self.runtime.gpu(
                request, "t", "frozen", 2, 1, asyncio.Event(), 1234, None, mutate
            )
        self.assertEqual(response["status"], 200)

    async def test_rejected_gpu_releases_without_send(self):
        collector = await Collector(self.output / "events.jsonl", "run", "local-clock").start()
        token = active.set(self.runtime)
        ledger = {}
        try:
            with patch(
                "agent_scheduler.measurement.owned_gpu_smoke.exchange", new=AsyncMock()
            ) as http:
                ok = await record_call(
                    collector,
                    "local-clock",
                    self.output,
                    "model",
                    1234,
                    asyncio.Event(),
                    2,
                    ledger,
                    input_tokens=129,
                    max_tokens=1,
                    kv_block_tokens=16,
                )
                http.assert_not_awaited()
        finally:
            active.reset(token)
            await collector.close()
        self.assertFalse(ok)
        self.assertEqual(ledger, {})
        events = [
            json.loads(line) for line in (self.output / "events.jsonl").read_text().splitlines()
        ]
        self.assertEqual(
            [e["type"] for e in events], ["ready", "reserve", "admitted", "end", "release"]
        )
        self.assertEqual(events[-2]["payload"]["status"], "rejected")
        self.assertEqual(events[-1]["caused_by_event_id"], events[-2]["event_id"])

    async def test_cpu_known_failure_cancel_and_reject_release_once(self):
        from agent_scheduler.measurement.template_collection import execute

        self.runtime.register(
            PoolInfo(pool_id="cpu-main", kind="cpu", device_ids=("cpu",)), "executor", None, {}
        )
        for status in ("error", "cancelled", "rejected"):
            target = self.output / status
            target.mkdir()
            collector = await Collector(target / "events.jsonl", "run", "local-clock").start()
            token = active.set(self.runtime)
            ledger = {}

            async def worker(emit, **args):
                self.assertNotEqual(status, "rejected")
                fields = dict(
                    clock_id=args["clock_id"],
                    attempt_id=0,
                    call_id=status,
                    task_id="task",
                    control_version=0,
                )
                proof = await emit(
                    dict(
                        type="backend_end",
                        t_ns=time.monotonic_ns(),
                        payload=dict(status=status, terminal_known=True),
                        **fields,
                    )
                )
                await emit(
                    dict(
                        type="end",
                        t_ns=time.monotonic_ns(),
                        payload=dict(status=status, terminal_known=True),
                        caused_by_event_id=proof["event_id"],
                        **fields,
                    )
                )
                return dict(
                    status=status,
                    cgroup_path="worker",
                    unit="worker.service",
                    pid=1,
                    event_id=proof["event_id"],
                    confirmed_ns=time.monotonic_ns(),
                )

            if status == "rejected":
                self.runtime.catalog.set_instance(
                    PoolState(pool_id="cpu-main", instance_id="different", health="ready"),
                    time.monotonic_ns(),
                    "local-clock",
                )
            rows = [
                dict(call_id=status, kind="cpu", deps=[], cpu_work="parse"),
                dict(call_id="child-" + status, kind="io", deps=[status], io_ms=1),
            ]
            try:
                with patch(
                    "agent_scheduler.measurement.template_collection.run_cpu_attempt", new=worker
                ):
                    result = await execute(
                        [
                            dict(
                                task_id="task",
                                template="fixture",
                                seed=1,
                                arrival_offset_ms=0,
                                calls=rows,
                            )
                        ],
                        collector,
                        "local-clock",
                        AsyncMock(),
                        asyncio.Event(),
                        ledger,
                    )
            finally:
                active.reset(token)
                await collector.close()
            self.assertFalse(result["complete"])
            self.assertEqual(result["calls"][status]["status"], status)
            self.assertEqual(result["calls"]["child-" + status]["status"], "not_started")
            self.assertEqual(ledger, {})
            events = [
                json.loads(line) for line in (target / "events.jsonl").read_text().splitlines()
            ]
            ends = [e for e in events if e["type"] == "end"]
            self.assertEqual([e["payload"]["status"] for e in ends], [status])
            self.assertTrue(ends[0]["payload"]["terminal_known"])
            self.assertEqual(sum(e["type"] == "release" for e in events), 1)

    def test_wait_history_survives_terminal_event(self):
        fields = dict(task_id="task", call_id="call", attempt_id=0)
        for kind, t, payload, reason in [
            ("wait", 10, {"deps": ["parent"]}, "parent_success_confirmation"),
            ("wake", 50, {}, "all_parents_success_confirmed"),
            ("end", 60, {"status": "ok"}, None),
        ]:
            self.runtime.observe(
                dict(
                    type=kind,
                    t_ns=t,
                    payload=payload,
                    reason=reason,
                    caused_by_event_id="proof" if kind == "wake" else None,
                    **fields,
                ),
                {},
            )
        row = self.runtime.snapshot()["runtime"]["calls"][0]
        self.assertEqual(
            (row["last_wait_reason"], row["last_wait_ns"], row["wait_since_ns"]),
            ("parent_success_confirmation", 40, None),
        )
        self.assertEqual(row["wait_history"][0]["wake_cause_event_id"], "proof")
        self.assertEqual(row["deps"], ["parent"])
