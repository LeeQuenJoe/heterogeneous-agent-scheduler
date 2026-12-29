import asyncio
import base64
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from agent_scheduler.measurement.metrics_worker import MetricsClient
from agent_scheduler.measurement.owned_gpu_smoke import watch_temperature
from agent_scheduler.measurement.sampling import SamplingStats


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.entered = asyncio.Event()
        self.respond = asyncio.Event()
        self.stop = asyncio.Event()
        self.owned = True
        self.body = b"x" * 100000

        async def serve(r, w):
            try:
                await r.readuntil(b"\r\n\r\n")
                self.entered.set()
                await self.respond.wait()
                w.write(b"HTTP/1.0 200 OK\r\n\r\n" + self.body)
                await w.drain()
            except ConnectionError:
                pass
            finally:
                w.close()

        self.server = await asyncio.start_server(serve, "127.0.0.1", 0)
        self.client = MetricsClient(
            self.server.sockets[0].getsockname()[1],
            "test",
            self.stop,
            lambda: self.owned,
            persistent=True,
        )

    async def asyncTearDown(self):
        self.respond.set()
        await self.client.close()
        self.server.close()
        await self.server.wait_closed()

    async def pending(self):
        task = asyncio.create_task(self.client.read())
        await asyncio.wait_for(self.entered.wait(), 2)
        return task

    async def test_reuse_and_reap(self):
        self.respond.set()
        a, b = await self.client.read(), await self.client.read()
        self.assertEqual(a["worker_pid"], b["worker_pid"])
        self.assertEqual(a["generation"], b["generation"])
        self.assertEqual((a["seq"], b["seq"]), (1, 2))
        self.assertEqual(base64.b64decode(b["body_base64"]), self.body)
        await self.client.close()
        with self.assertRaises(ChildProcessError):
            os.waitpid(a["worker_pid"], os.WNOHANG)
        self.assertGreater(self.client.reaped_cpu_s, 0)

    async def test_oversize_marks_error_and_limits_read(self):
        self.body = b"x" * 1_200_000
        self.respond.set()
        reply = await self.client.read()
        self.assertEqual(reply["error"], "oversize_response")
        self.assertEqual(len(base64.b64decode(reply["body_base64"])), 1_048_577)

    async def test_idle_exit_blocks_next_admission_check(self):
        self.respond.set()
        await self.client.read()
        self.client.process.kill()
        async with asyncio.timeout(2):
            while not self.client.reader.at_eof():
                await asyncio.sleep(0.005)
        with self.assertRaisesRegex(RuntimeError, "exited"):
            self.client.check()
        self.assertTrue(self.stop.is_set())

    async def test_blocked_worker_forcibly_reaped_on_stop(self):
        first = await self.pending()
        self.stop.set()
        with self.assertRaisesRegex(RuntimeError, "stopped"):
            await first
        self.assertEqual(len(self.client.exits), 1)
        self.assertIsNone(self.client.process)
        self.assertNotEqual(self.client.exits[0]["code"], 0)

    async def test_one_per_read(self):
        self.client.persistent = False
        self.respond.set()
        a, b = await self.client.read(), await self.client.read()
        self.assertNotEqual(a["generation"], b["generation"])
        self.assertEqual(len(self.client.exits), 2)

    async def test_timeout_and_no_fallback(self):
        self.client.timeout = 0.25
        with self.assertRaises(TimeoutError):
            await self.client.read()
        self.assertTrue(self.stop.is_set())
        self.assertIsNone(self.client.process)
        with self.assertRaises(RuntimeError):
            await self.client.read()
        self.assertEqual(len(self.client.exits), 1)

    async def test_stop_rejects_late_reply_and_reaps(self):
        task = await self.pending()
        self.stop.set()
        self.respond.set()
        with self.assertRaises(RuntimeError):
            await task
        self.assertIsNone(self.client.process)

    async def test_replaced_instance(self):
        task = await self.pending()
        self.owned = False
        self.respond.set()
        with self.assertRaisesRegex(RuntimeError, "instance"):
            await task
        self.assertTrue(self.stop.is_set())

    async def test_old_generation_and_sequence(self):
        task = await self.pending()
        self.client.generation = "retired"
        self.respond.set()
        with self.assertRaisesRegex(RuntimeError, "stale_reply"):
            await task

    async def test_mismatched_sequence(self):
        task = await self.pending()
        self.client.seq += 1
        self.respond.set()
        with self.assertRaisesRegex(RuntimeError, "stale_reply"):
            await task

    async def test_cancel_and_single_flight(self):
        task = await self.pending()
        with self.assertRaisesRegex(RuntimeError, "inflight"):
            await self.client.read()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(self.stop.is_set())
        self.assertIsNone(self.client.process)

    async def test_worker_crash(self):
        task = await self.pending()
        self.client.process.kill()
        with self.assertRaises((RuntimeError, ConnectionError)):
            await task
        self.assertIsNone(self.client.process)
        self.assertTrue(self.stop.is_set())

    async def test_skipped_ticks_do_not_burst(self):
        stats = SamplingStats()

        async def delayed():
            await asyncio.sleep(0.08)
            self.stop.set()
            return dict(sample=dict(valid=True), event_id="one")

        with patch("agent_scheduler.measurement.sampling.PERIOD_NS", 20_000_000):
            await stats.drive(delayed, self.stop)
        self.assertEqual(sum(t["status"] == "valid" for t in stats.ticks), 1)
        self.assertGreaterEqual(sum(t["status"] == "skipped" for t in stats.ticks), 3)
        for a, b in zip(stats.ticks, stats.ticks[1:]):
            self.assertEqual(b["due_ns"] - a["due_ns"], 20_000_000)


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    async def test_open_failure_stops(self):
        stopped = asyncio.Event()
        with patch.object(Path, "open", side_effect=OSError("disk")), self.assertRaises(OSError):
            await watch_temperature(
                Path("."), "gpu", 90, stopped, asyncio.Event(), AsyncMock(), True, "clock"
            )
        self.assertTrue(stopped.is_set())

    async def test_hot_before_log_failure(self):
        stopped = asyncio.Event()

        def fail(*args):
            self.assertTrue(stopped.is_set())
            raise OSError("disk")

        with (
            patch.object(Path, "open") as file,
            patch(
                "agent_scheduler.measurement.owned_gpu_smoke.gpu_status",
                return_value={"temperature_c": 90},
            ),
        ):
            file.return_value.__enter__.return_value.write.side_effect = fail
            with self.assertRaises(OSError):
                await watch_temperature(
                    Path("."), "gpu", 90, stopped, asyncio.Event(), AsyncMock(), True, "clock"
                )

    async def test_monitor_cancel_stops(self):
        started = asyncio.Event()

        async def pause(*args):
            started.set()
            await asyncio.Event().wait()

        stopped = asyncio.Event()
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch(
                "agent_scheduler.measurement.owned_gpu_smoke.asyncio.to_thread", side_effect=pause
            ),
        ):
            task = asyncio.create_task(
                watch_temperature(
                    Path(tmp), "gpu", 90, stopped, asyncio.Event(), AsyncMock(), True, "clock"
                )
            )
            await asyncio.wait_for(started.wait(), 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(stopped.is_set())

    async def test_failed_monitor_stops(self):
        stopped = asyncio.Event()
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch(
                "agent_scheduler.measurement.owned_gpu_smoke.gpu_status", side_effect=OSError("gpu")
            ),
            self.assertRaises(OSError),
        ):
            await watch_temperature(
                Path(tmp), "gpu", 90, stopped, asyncio.Event(), AsyncMock(), True, "clock"
            )
        self.assertTrue(stopped.is_set())
