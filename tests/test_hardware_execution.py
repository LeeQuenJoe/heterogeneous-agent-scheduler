"""Execution boundaries exercised without a service or device."""

import asyncio
import unittest
from dataclasses import replace
from types import SimpleNamespace

from agent_scheduler.hardware.contracts import ExecutionRecord, Operation, PoolInfo
from agent_scheduler.hardware.execution import (
    BackendConfirmation,
    BoundExecutionPort,
    ExecutionRouter,
)


class View:
    def __init__(self):
        self.clock_id = "clock"
        self.info = PoolInfo(
            pool_id="llm1",
            kind="llm",
            device_ids=("gpu",),
            model_id="M",
            max_context_tokens=8,
            capabilities={"priority": True, "cancel": True},
        )
        self.state = SimpleNamespace(
            instance_id="i", health="ready", age_ms=0, clock_id="clock", observed_ns=10
        )

    def snapshot(self):
        return SimpleNamespace(
            clock_id=self.clock_id, pools={"llm1": self.info}, states={"llm1": self.state}
        )


class PortTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.view = View()
        self.calls = []
        self.stop_requests = []
        self.started = asyncio.Event()
        self.resume = asyncio.Event()
        self.resume.set()
        self.op = Operation(
            task_id="t",
            op_id="o",
            attempt_id=0,
            pool_id="llm1",
            kind="llm",
            demand={"input_tokens": 4, "max_output_tokens": 4},
            payload={"prompt_token_ids": [1, 2, 3, 4], "max_tokens": 4},
        )
        self.now = 100
        self.port = BoundExecutionPort(
            self.view,
            "llm1",
            self.execute,
            cancel=self.cancel,
            clock_id="clock",
            clock=lambda: self.now,
        )
        self.router = ExecutionRouter([self.port])

    async def execute(self, op, options):
        self.calls.append((op, options))
        self.started.set()
        await self.resume.wait()
        return ExecutionRecord(
            task_id=op.task_id,
            op_id=op.op_id,
            attempt_id=op.attempt_id,
            pool_id=op.pool_id,
            instance_id="i",
            status="succeeded",
            terminal_known=True,
            clock_id="clock",
            sent_ns=1,
            end_ns=2,
            confirmed_ns=2,
            backend_status="succeeded",
        )

    async def cancel(self, op_id, attempt_id):
        self.stop_requests.append((op_id, attempt_id))

    async def test_controls_identity_and_duplicate(self):
        result = await self.router.submit(self.op, "i", {"priority": 2, "batch": 4})
        self.assertIs(result, await self.router.submit(self.op, "new-instance"))
        self.assertEqual(self.calls, [(self.op, {"priority": 2})])
        self.assertEqual(tuple(result.unapplied_controls), ("batch",))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(self.op.payload["max_tokens"], 4)

    async def test_rejections_do_not_reach_backend(self):
        for n, (expected, health, age, op, error) in enumerate(
            (
                ("old", "ready", 0, self.op, "instance_mismatch"),
                ("i", "unavailable", 0, self.op, "pool_unavailable"),
                ("i", "ready", None, self.op, "stale_state"),
                ("i", "ready", 1001, self.op, "stale_state"),
                (
                    "i",
                    "ready",
                    0,
                    replace(self.op, demand={"input_tokens": 5, "max_output_tokens": 4}),
                    "context_exceeded",
                ),
                (
                    "i",
                    "ready",
                    0,
                    replace(self.op, payload={"max_tokens": 2}),
                    "invalid_context_demand",
                ),
            )
        ):
            with self.subTest(error):
                self.view.state.health = health
                self.view.state.age_ms = age
                result = await self.router.submit(replace(op, attempt_id=n), expected)
                self.assertEqual(
                    (result.status, result.error, result.sent_ns), ("rejected", error, None)
                )
        self.assertEqual(self.calls, [])

    async def test_cancel_and_waiter_cancellation_preserve_one_submission(self):
        self.resume.clear()
        first = asyncio.create_task(self.router.submit(self.op, "i"))
        await self.started.wait()
        second = asyncio.create_task(self.router.submit(self.op, "i"))
        await self.router.cancel("o", 0)
        await self.router.cancel("o", 0)
        self.assertEqual(self.stop_requests, [("o", 0)])
        self.assertFalse(first.done())
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.resume.set()
        self.assertEqual((await second).status, "succeeded")
        await self.router.cancel("o", 0)
        self.assertEqual(len(self.stop_requests), 1)
        self.assertEqual(len(self.calls), 1)

    async def test_timeout_and_independent_confirmation(self):
        self.resume.clear()
        op = replace(self.op, timeout_s=0.005)
        row = await self.router.submit(op, "i")
        self.assertEqual(row.status, "timed_out")
        self.assertFalse(row.terminal_known)
        self.assertEqual(row.end_ns, 100)
        self.now = 130
        evidence = BackendConfirmation(
            op_id="o",
            attempt_id=0,
            pool_id="llm1",
            instance_id="i",
            clock_id="clock",
            backend_end_ns=99,
            backend_status="succeeded",
            confirmed_ns=123,
        )
        with self.assertRaises(ValueError):
            self.router.reconcile(replace(evidence, instance_id="other"))
        for invalid in (
            replace(evidence, confirmed_ns=99),
            replace(evidence, clock_id="other-boot"),
            replace(evidence, confirmed_ns=131),
            replace(evidence, backend_end_ns=124),
        ):
            with self.subTest(evidence=invalid), self.assertRaises(ValueError):
                self.router.reconcile(invalid)
        self.assertEqual(self.router.reconcile(evidence), evidence)
        self.assertEqual(self.router.reconcile(evidence), evidence)
        with self.assertRaises(ValueError):
            self.router.reconcile(replace(evidence, confirmed_ns=124))
        self.assertIs(await self.router.submit(op, "i"), row)
        self.assertEqual(len(self.calls), 1)

    async def test_adapter_failure_or_foreign_record_keeps_terminal_unknown(self):
        async def failure(op, options):
            raise ConnectionError("disconnected")

        async def foreign(op, options):
            return replace(await self.execute(op, options), instance_id="different")

        async def foreign_clock(op, options):
            return replace(await self.execute(op, options), clock_id="foreign")

        for callback in (failure, foreign, foreign_clock):
            port = BoundExecutionPort(
                self.view, "llm1", callback, clock_id="clock", clock=lambda: self.now
            )
            row = await port.submit(self.op, "i")
            self.assertEqual(row.status, "failed")
            self.assertFalse(row.terminal_known)

    async def test_unknown_pool_rejection_is_stable(self):
        op = replace(self.op, pool_id="other")
        row = await self.router.submit(op, "i")
        self.assertEqual((row.status, row.error), ("rejected", "unknown_pool"))
        self.assertEqual((row.clock_id, row.end_ns), ("clock", self.now))
        self.assertIs(row, await self.router.submit(self.op, "i"))
        self.assertEqual(self.calls, [])

    async def test_foreign_snapshot_is_rejected_before_send(self):
        self.view.clock_id = "prior-boot"
        row = await self.port.submit(self.op, "i")
        self.assertEqual(
            (row.status, row.error, row.sent_ns), ("rejected", "snapshot_clock_mismatch", None)
        )
        self.assertEqual(self.calls, [])

    def test_router_requires_one_shared_clock_domain(self):
        second = BoundExecutionPort(self.view, "cpu1", self.execute, clock_id="other-boot")
        with self.assertRaises(ValueError):
            ExecutionRouter([self.port, second])
        with self.assertRaises(ValueError):
            ExecutionRouter([])

    async def test_state_clock_and_actual_observation_time_guard_send(self):
        self.now = 2_000_000_000
        for attempt, (clock, stamp, reason) in enumerate(
            (
                ("boot-2", self.now, "state_clock_mismatch"),
                ("clock", None, "stale_state"),
                ("clock", self.now + 1, "stale_state"),
                ("clock", self.now - 1_000_000_001, "stale_state"),
            )
        ):
            self.view.state.clock_id = clock
            self.view.state.observed_ns = stamp
            row = await self.port.submit(replace(self.op, attempt_id=attempt), "i")
            self.assertEqual((row.status, row.error), ("rejected", reason))
        self.assertEqual(self.calls, [])

    async def test_untrusted_times_cannot_confirm_backend_termination(self):
        for change in (
            {"confirmed_ns": None},
            {"confirmed_ns": 1, "sent_ns": 2},
            {"end_ns": None},
            {"end_ns": -1},
            {"first_output_ns": 0},
            {"first_output_ns": 3},
            {"backend_end_ns": 3},
            {"confirmed_ns": 4},
            {"end_ns": 101},
        ):

            async def backend(op, options):
                return replace(await self.execute(op, options), **change)

            port = BoundExecutionPort(
                self.view, "llm1", backend, clock_id="clock", clock=lambda: self.now
            )
            with self.subTest(change):
                row = await port.submit(self.op, "i")
                self.assertFalse(row.terminal_known)
                self.assertEqual((row.status, row.error), ("failed", "invalid_backend_timestamps"))
