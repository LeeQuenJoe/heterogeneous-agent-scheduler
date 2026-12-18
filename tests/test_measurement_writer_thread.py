import asyncio
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from agent_scheduler.measurement.collector import Collector, inspect_log


class ThreadedWriterTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_write_does_not_block_loop_or_advance_watermark(self):
        with tempfile.TemporaryDirectory() as folder:
            collector = await Collector(Path(folder) / "events.jsonl", "r", "clock").start()
            entered = threading.Event()
            finish = threading.Event()
            original = collector._write_and_flush

            def slow(records):
                entered.set()
                if not finish.wait(2):
                    raise RuntimeError("test deadline")
                original(records)

            collector._write_and_flush = slow
            await collector.emit(
                dict(type="run_started", t_ns=time.monotonic_ns(), clock_id="clock")
            )
            flushing = asyncio.create_task(collector.flush())
            try:
                deadline = time.monotonic() + 1
                while not entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.001)
                self.assertTrue(entered.is_set())
                self.assertFalse(flushing.done())
                self.assertEqual(collector.flushed_seq, 0)
                # This emit executes while the worker's disk operation is blocked.
                await collector.emit(
                    dict(type="run_ended", t_ns=time.monotonic_ns(), clock_id="clock")
                )
            finally:
                finish.set()
            self.assertEqual(await flushing, 1)
            await collector.close()
            self.assertEqual(collector.flushed_seq, 2)

    async def test_fsync_is_before_receipt_and_runs_off_loop(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "events.jsonl"
            collector = await Collector(path, "r", "clock", fsync=True).start()
            loop_thread = threading.get_ident()
            threads = []

            def fsync(fd):
                threads.append(threading.get_ident())
                self.assertEqual(json.loads(path.read_text())["seq"], 1)

            with patch("agent_scheduler.measurement.collector.os.fsync", side_effect=fsync):
                await collector.emit(dict(type="run_started", t_ns=1, clock_id="clock"))
                self.assertEqual(await collector.flush(), 1)
                self.assertTrue(threads)
                self.assertNotIn(loop_thread, threads)
                await collector.close()


class MalformedRecoveryTests(unittest.TestCase):
    def test_unhashable_call_is_invalid_not_crash(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "events.jsonl"
            path.write_text(
                json.dumps(dict(type="ready", call_id=[], attempt_id=0, event_id="r:1", seq=1))
                + "\n"
            )
            report = inspect_log(path)
            self.assertEqual(report["status"], "invalid")
            self.assertIn("invalid_call_identity", report["errors"])
