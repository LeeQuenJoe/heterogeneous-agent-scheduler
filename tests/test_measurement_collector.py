import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from agent_scheduler.measurement.collector import (
    Collector,
    CollectorError,
    CollectorOverflow,
    inspect_log,
)
from agent_scheduler.measurement.simulate import run


def event(kind="run_started", **kwargs):
    return dict(type=kind, t_ns=time.monotonic_ns(), clock_id="test:monotonic", **kwargs)


class CollectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.jsonl"

    async def test_normal_flush_and_snapshot(self):
        c = await Collector(self.path, "r", "test:monotonic", batch_size=100).start()
        payload = {"items": [1]}
        await c.emit(event(payload=payload))
        payload["items"].append(2)
        seq = await c.flush()
        self.assertEqual(seq, 1)
        self.assertEqual(json.loads(self.path.read_text())["payload"]["items"], [1])
        await c.emit(event("run_ended"))
        await c.close()
        self.assertEqual(inspect_log(self.path)["status"], "closed_unvalidated")
        self.assertEqual(await c.close(), 2)
        with self.assertRaises(CollectorError):
            await c.emit(event())

    async def test_concurrent_producers_keep_sequence(self):
        c = await Collector(self.path, "r", "test:monotonic").start()
        await c.emit(event())
        await asyncio.gather(
            *(c.emit(event("sample_collected", payload={"index": i})) for i in range(100))
        )
        await c.emit(event("run_ended"))
        await asyncio.wait_for(c.close(), 1)
        rows = [json.loads(x) for x in self.path.read_text().splitlines()]
        self.assertEqual([r["seq"] for r in rows], list(range(1, 103)))
        self.assertEqual(len({r["event_id"] for r in rows}), 102)

    async def test_overflow_stops_acceptance(self):
        c = await Collector(self.path, "r", "test:monotonic", queue_size=1).start()
        await c.emit(event())
        with self.assertRaises(CollectorOverflow):
            await c.emit(event("run_ended"))
        with self.assertRaises(CollectorOverflow):
            await asyncio.wait_for(c.close(), 1)
        rows = [json.loads(x) for x in self.path.read_text().splitlines()]
        self.assertEqual([r["type"] for r in rows], ["run_started", "collector_overflow"])
        self.assertEqual(inspect_log(self.path)["status"], "invalid")

    async def test_writer_failure_propagates_without_hang(self):
        c = await Collector(self.path, "r", "test:monotonic").start()
        c._file.close()  # Inject a write failure without touching unrelated files.
        await c.emit(event())
        with self.assertRaises(CollectorError):
            await asyncio.wait_for(c.flush(), 1)
        with self.assertRaises(CollectorError):
            await asyncio.wait_for(c.close(), 1)

    async def test_periodic_flush(self):
        c = await Collector(self.path, "r", "test:monotonic", flush_interval=0.01).start()
        await c.emit(event())
        await asyncio.sleep(0.04)
        self.assertEqual(c.flushed_seq, 1)
        await c.close()
        self.assertEqual(inspect_log(self.path)["status"], "interrupted")

    async def test_validation_does_not_consume_seq(self):
        c = await Collector(self.path, "r", "test:monotonic").start()
        with self.assertRaises(ValueError):
            await c.emit(event("bogus"))
        with self.assertRaises(ValueError):
            await c.emit(event(payload={"bad": float("nan")}))
        self.assertEqual(c.seq, 0)
        await c.close()

    async def test_unknown_retained_then_reconciled(self):
        report = await run(Path(self.tmp.name) / "unknown", unknown=True)
        rows = [
            json.loads(x)
            for x in (Path(self.tmp.name) / "unknown/events.jsonl").read_text().splitlines()
        ]
        types = [r["type"] for r in rows]
        self.assertEqual(types.count("end"), 1)
        self.assertLess(types.index("end"), types.index("reconcile"))
        self.assertLess(types.index("reconcile"), types.index("release"))
        self.assertEqual(report["status"], "closed_unvalidated")

    async def test_truncated_tail_is_preserved(self):
        self.path.write_bytes(
            (json.dumps(dict(seq=1, event_id="r:1", type="run_started")) + "\n").encode()
            + b'{"seq":2'
        )
        report = inspect_log(self.path)
        self.assertEqual(report["status"], "invalid")
        self.assertEqual(bytes.fromhex(report["incomplete_tail"]["bytes_hex"]), b'{"seq":2')

    async def test_concurrent_close_is_idempotent(self):
        c = await Collector(self.path, "r", "test:monotonic", queue_size=2).start()
        await c.emit(event())
        await c.emit(event("run_ended"))
        results = await asyncio.wait_for(asyncio.gather(*(c.close() for _ in range(10))), 1)
        self.assertEqual(results, [2] * 10)
        self.assertEqual(await c.close(), 2)
        self.assertEqual(inspect_log(self.path)["status"], "closed_unvalidated")

    async def test_non_object_json_is_invalid(self):
        for value in ([], 1, None, "text"):
            with self.subTest(value=value):
                self.path.write_text(json.dumps(value) + "\n")
                report = inspect_log(self.path)
                self.assertEqual(report["status"], "invalid")
                self.assertIn("non_object_json_at:0", report["errors"])

    async def test_bad_envelope_types_are_invalid(self):
        for value in (
            {"seq": 1, "event_id": [], "type": "run_started"},
            {"seq": True, "event_id": "r:1", "type": "run_started"},
        ):
            with self.subTest(value=value):
                self.path.write_text(json.dumps(value) + "\n")
                self.assertEqual(inspect_log(self.path)["status"], "invalid")

    async def test_existing_output_refused(self):
        self.path.write_text("existing")
        with self.assertRaises(FileExistsError):
            await Collector(self.path, "r", "clock").start()
        self.assertEqual(self.path.read_text(), "existing")


class CrashTests(unittest.TestCase):
    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "requires SIGKILL")
    def test_kill_after_flush(self):
        with tempfile.TemporaryDirectory() as folder:
            p = Path(folder) / "crash.jsonl"
            source = """
import asyncio,json,sys,time
from agent_scheduler.measurement.collector import Collector
async def main():
 c=await Collector(sys.argv[1],'crash','test:monotonic').start()
 for typ in ['run_started','ready','sent']:
  await c.emit(dict(type=typ,t_ns=time.monotonic_ns(),
                    clock_id='test:monotonic',call_id='c',attempt_id=0))
 watermark=await c.flush()
 print(json.dumps({'flushed_seq':watermark}),flush=True)
 await asyncio.Event().wait()
asyncio.run(main())
"""
            child = subprocess.Popen(
                [sys.executable, "-B", "-c", source, str(p)],
                cwd=Path(__file__).parent,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                import select

                ready, _, _ = select.select([child.stdout], [], [], 5)
                self.assertTrue(ready, "no flush handshake")
                receipt = json.loads(child.stdout.readline())
                self.assertEqual(receipt["flushed_seq"], 3)
                os.kill(child.pid, signal.SIGKILL)
                child.wait(timeout=5)
                report = inspect_log(p)
                self.assertEqual(report["row_count"], 3)
                self.assertEqual(report["status"], "interrupted")
                self.assertEqual(report["unresolved_attempts"], [("c", 0)])
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
                child.stdout.close()
                child.stderr.close()


if __name__ == "__main__":
    unittest.main()
