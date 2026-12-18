"""Offline tests for the hardware catalog's production interfaces."""

import asyncio
import json
import unittest
from dataclasses import replace

from agent_scheduler.hardware import (
    Catalog,
    ExecutionRecord,
    Operation,
    PerformanceProfile,
    PerformanceSample,
    PoolInfo,
    PoolState,
    UnknownPool,
    to_dict,
)


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.now = 10_000_000
        self.c = Catalog(lambda: self.now, clock_id="boot")
        self.info = PoolInfo(pool_id="a", kind="cpu", device_ids=("host/cpu",))
        self.c.register_pool(self.info)
        self.state = PoolState(
            pool_id="a",
            instance_id="first",
            deployment_key="dep",
            health="ready",
            metrics={"kv_capacity_tokens": None},
        )
        self.view = self.c.view()

    def test_unknown_pool_age_and_identity(self):
        with self.assertRaises(UnknownPool):
            self.view.get_state("missing")
        self.assertIsNone(self.view.get_state("a").age_ms)
        self.c.register_pool(self.info)
        with self.assertRaisesRegex(ValueError, "identity"):
            self.c.register_pool(replace(self.info, device_ids=("node2/cpu",)))
        with self.assertWarnsRegex(UserWarning, "overlapping"):
            self.c.register_pool(replace(self.info, pool_id="b"))
        self.assertEqual([p.pool_id for p in self.view.list_pools("cpu")], ["a", "b"])
        self.assertFalse(hasattr(self.view, "set_instance"))
        with self.assertRaises(ValueError):
            PoolInfo(pool_id="bad", kind="llm", device_ids=("gpu",))

    def test_restart_tombstone_monitor_authority_and_clock(self):
        self.assertTrue(self.c.update_state(self.state, 1, "boot"))
        self.assertTrue(self.c.update_metrics("a", "first", {"load": 0.5}, 3, "boot", "m"))
        frozen = self.view.snapshot()
        self.assertEqual(frozen.states["a"].source_event_id, "m")
        self.assertEqual(frozen.states["a"].age_ms, 9)
        self.assertIsNone(frozen.states["a"].metrics["kv_capacity_tokens"])
        self.assertFalse(self.c.update_metrics("a", "first", {"load": 1}, 2, "boot"))
        with self.assertRaisesRegex(ValueError, "startup"):
            self.c.update_metrics("a", "first", {"kv_capacity_tokens": 1}, 4, "boot")
        for timestamp, clock in [(self.now + 1, "boot"), (3, "foreign")]:
            with self.assertRaises(ValueError):
                self.c.update_metrics("a", "first", {}, timestamp, clock)
            with self.assertRaises(ValueError):
                self.c.set_instance(self.state, timestamp, clock)
        self.c.set_instance(replace(self.state, instance_id="next"), 4, "boot")
        self.assertFalse(self.c.set_instance(self.state, 5, "boot"))
        self.assertFalse(self.c.update_metrics("a", "first", {"load": 1}, 6, "boot"))
        self.assertNotIn("load", self.view.get_state("a").metrics)
        self.assertEqual(frozen.states["a"].instance_id, "first")
        self.now = 0
        with self.assertRaises(ValueError):
            self.view.snapshot()

    def test_new_sample_replaces_dynamic_readings_and_preserves_startup_facts(self):
        startup = {"kv_capacity_tokens": 4096, "kv_block_tokens": 16}
        self.c.set_instance(replace(self.state, metrics=startup), 1, "boot")
        self.c.update_metrics("a", "first", {"running_requests": 2}, 2, "boot", "first-read")
        previous = self.view.get_state("a")
        self.c.update_metrics("a", "first", {"waiting_requests": None}, 3, "boot", "next-read")
        current = self.view.get_state("a")
        self.assertEqual(current.metrics, {**startup, "waiting_requests": None})
        self.assertEqual((current.observed_ns, current.source_event_id), (3, "next-read"))
        self.assertEqual(previous.metrics, {**startup, "running_requests": 2})
        self.assertEqual((previous.observed_ns, previous.source_event_id), (2, "first-read"))

    def test_profile_versions_cannot_be_mutated_or_reselected_by_replay(self):
        conditions = {"nested": ["cold"]}
        sample = PerformanceSample(
            run_id="r",
            concurrency=1,
            input_tokens=0,
            output_tokens=0,
            request_count=1,
            conditions=conditions,
        )
        profile = PerformanceProfile(
            profile_id="v1", deployment_key="dep", measurement={}, samples=(sample,)
        )
        conditions["nested"].append("warm")
        self.c.put_profile(profile)
        self.assertIsNone(self.view.get_profile("a"))
        self.c.set_instance(self.state, 1, "boot")
        self.c.put_profile(replace(profile, profile_id="v2"))
        self.c.put_profile(profile)
        with self.assertRaises(ValueError):
            self.c.put_profile(replace(profile, measurement={"different": True}))
        self.assertEqual(self.c.get_profile_version("dep", "v1"), profile)
        self.assertEqual(self.view.get_profile("a").profile_id, "v2")
        snapshot = self.view.snapshot()
        with self.assertRaises(TypeError):
            snapshot.profiles["a"].samples[0].conditions["nested"] = ()
        data = json.loads(json.dumps(to_dict(snapshot)))
        self.assertEqual(data["profiles"]["a"]["samples"][0]["conditions"], {"nested": ["cold"]})
        self.c.set_instance(
            replace(self.state, deployment_key="new", instance_id="next"), 2, "boot"
        )
        self.assertIsNone(self.view.get_profile("a"))

    def test_subscription_requires_loop_and_never_dispatches_on_writer_stack(self):
        events = []
        names = {"health_changed", "instance_changed"}
        with self.assertRaises(RuntimeError):
            self.view.subscribe(names, events.append)

        async def exercise():
            self.view.subscribe(names, events.append)
            self.c.set_instance(self.state, self.now, "boot")
            self.assertEqual(events, [])
            await asyncio.sleep(0)
            self.assertEqual([e.event for e in events], ["instance_changed", "health_changed"])

        asyncio.run(exercise())

    def test_detached_payload_and_unknown_backend_terminal(self):
        mutable = {"items": [{"id": 1}]}
        operation = Operation(
            task_id="t", op_id="o", attempt_id=0, pool_id="cpu", kind="cpu", payload=mutable
        )
        mutable["items"][0]["id"] = 2
        self.assertEqual(operation.to_dict()["payload"]["items"], [{"id": 1}])
        record = ExecutionRecord(
            task_id="t",
            op_id="o",
            attempt_id=0,
            pool_id="cpu",
            instance_id="first",
            status="timed_out",
            terminal_known=False,
            end_ns=3,
            clock_id="boot",
        )
        self.assertIsNone(record.actual_use)
        with self.assertRaises(ValueError):
            replace(record, backend_end_ns=3)
