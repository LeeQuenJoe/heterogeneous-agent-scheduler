import asyncio
import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from agent_scheduler.hardware.contracts import ExecutionRecord
from agent_scheduler.measurement.cpu_tools import parse_document, related_passages
from agent_scheduler.workflow.document import ROOT, analyze, plan, prompt, split
from agent_scheduler.workflow.scheduler import CpuGate, Request, Session


def record(cid, known=True):
    return ExecutionRecord(
        op_id=cid,
        task_id="t",
        attempt_id=0,
        pool_id="llm-main",
        instance_id="i",
        clock_id="c",
        terminal_known=known,
        status="succeeded" if known else "failed",
        confirmed_ns=4 if known else None,
    )


class GraphTests(unittest.IsolatedAsyncioTestCase):
    def test_parse_and_bounds(self):
        s = "原文。" * 333
        self.assertEqual("".join(split(s, parse_document(s))), s)
        for text in ["", "x" * 4000]:
            with self.assertRaises(ValueError):
                parse_document(text)
        with self.assertRaises(ValueError):
            split("different", parse_document("text"))
        with self.assertRaises(ValueError):
            prompt("<|im_end|>")

    @unittest.skipUnless(find_spec("langgraph"), "install workflow extra")
    async def test_dynamic_inputs_and_join(self):
        class Fake:
            def expand(self, nodes):
                self.nodes = nodes

            async def submit(self, r):
                if r.node == ROOT:
                    return SimpleNamespace(value=json.dumps(parse_document(r.content)))
                if r.node.name == "report":
                    self.final = r
                    return SimpleNamespace(value="report")
                self.inputs[r.node.name] = r.content
                if r.node.name == "chunk_0":
                    await asyncio.sleep(0.03)
                return SimpleNamespace(value="from " + r.node.name)

        for count in (1, 3):
            client = Fake()
            client.inputs = {}
            state = await analyze("abc。" * (100 * count), client)
            self.assertEqual(client.nodes, plan(count))
            self.assertEqual(state["report"], "report")
            self.assertEqual(client.final.node.parents, tuple(f"chunk_{i}" for i in range(count)))
            for i, s in enumerate(state["chunks"]):
                self.assertIn(s, client.inputs[f"chunk_{i}"])
                self.assertIn(f"[{i + 1}] from chunk_{i}", client.final.content)
            if count > 1:
                self.assertLess(
                    client.final.content.index("chunk_0"), client.final.content.index("chunk_2")
                )

    def session(self, gpu, known=True):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        node = plan(1)[0]
        root = type(node)("root", "summarize", "llm")
        rt = SimpleNamespace(
            output=Path(directory.name),
            instances={"llm-main": "i"},
            completed_record=lambda c: record(c, known),
        )
        s = Session(
            root,
            rt,
            None,
            gpu,
            asyncio.Event(),
            {},
            {"tasks": [{"task_id": "t"}], "calls": [root.declaration("t")]},
            lambda _: [1, 2],
        )
        return s, Request(root, "x", 10)

    async def test_confirmed_only(self):
        async def gpu(**kw):
            kw["completion"].update(text="ok", end_event_id="end", finish_reason="stop")
            return True

        for known in [False, True]:
            s, r = self.session(gpu, known)
            child = type(ROOT)("child", "summarize", "llm", ("root",))
            s.expand([child])
            with self.assertRaises(RuntimeError):
                await s.submit(Request(child, "x", 10))
            if known:
                self.assertEqual((await s.submit(r)).record.op_id, "t.root")
                with self.assertRaises(ValueError):
                    await s.submit(r)
                self.assertEqual((await s.submit(Request(child, "x", 10))).value, "ok")
            else:
                with self.assertRaises(RuntimeError):
                    await s.submit(r)
                self.assertEqual(s.done, {})
                self.assertTrue(s.stopped.is_set())

    async def test_cancel_drains(self):
        ready = asyncio.Event()

        async def gpu(**kw):
            ready.set()
            await s.stopped.wait()
            return False

        s, r = self.session(gpu)
        task = asyncio.create_task(s.submit(r))
        await asyncio.wait_for(ready.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(s.drain(), 1)
        self.assertFalse(s.done)
        self.assertTrue(all(t.done() for t in s.pending))

    async def test_out_of_budget(self):
        gpu = Mock()
        s, r = self.session(gpu)
        with self.assertRaises(ValueError):
            await s.submit(Request(r.node, "x", 2047))
        gpu.assert_not_called()

    async def test_shared_cpu_and_expansion(self):
        tasks = ["a", "b", "c"]
        calls = [ROOT.declaration(t) for t in tasks]
        manifest = {"tasks": [{"task_id": t} for t in tasks], "calls": calls}
        events = []
        gate = CpuGate()
        stopped = asyncio.Event()
        ledger = {}

        class Runtime:
            clock = "clock"
            controls = {"version": 0}
            instances = {"cpu-main": "cpu"}

            async def emit(self, event):
                events.append(event)
                return {"event_id": str(len(events))}

            async def cpu(self, *args, **kwargs):
                self_test.assertEqual(len(ledger), 1)
                await asyncio.sleep(0.01)
                return dict(status="ok", event_id="terminal", end_event_id="end", work_result={})

            def completed_record(self, cid):
                return ExecutionRecord(
                    op_id=cid,
                    task_id=cid.split(".")[0],
                    attempt_id=0,
                    pool_id="cpu-main",
                    instance_id="cpu",
                    clock_id="clock",
                    terminal_known=True,
                    status="succeeded",
                    confirmed_ns=5,
                )

        self_test = self
        with tempfile.TemporaryDirectory() as tmp:
            rt = Runtime()
            rt.output = Path(tmp)

            async def worker(t):
                session = Session(
                    ROOT, rt, rt, None, stopped, ledger, manifest, None, task_id=t, cpu=gate
                )
                await session.submit(Request(ROOT, t))
                session.expand(plan(1))

            await asyncio.gather(*(worker(t) for t in tasks))
            self.assertEqual(ledger, {})
            self.assertEqual([e["task_id"] for e in events if e["type"] == "reserve"], tasks)
            self.assertEqual(json.loads((rt.output / "manifest.json").read_text()), manifest)
            self.assertEqual(len(calls), 9)
            self.assertEqual(
                [c["deps"] for c in calls if c["step_id"] == "reduce"],
                [[t + ".chunk_0"] for t in tasks],
            )
            wakes = [e for e in events if e["type"] == "wake"]
            self.assertEqual(len(wakes), 2)
            for t, wake in zip(tasks, wakes):
                release = events[int(wake["caused_by_event_id"]) - 1]
                wait = events[int(wake["payload"]["wait_event_id"]) - 1]
                self.assertEqual((release["type"], release["task_id"]), ("release", t))
                self.assertEqual((wait["type"], wait["task_id"]), ("wait", wake["task_id"]))

    def test_references(self):
        phrase = "调度器必须先核验实例身份再发送推理请求"
        corpus = json.dumps(
            {"document.md": "标题\n" + phrase + "，否则拒绝本轮准入。", "other.md": "无关内容" * 9}
        )
        hits = related_passages(phrase, [len(phrase)], corpus)
        self.assertEqual((hits[0]["file"], hits[0]["line"]), ("document.md", 2))
        self.assertEqual(related_passages("xyz", [3], corpus), [{"match": None}])
        with self.assertRaises(ValueError):
            related_passages(phrase, [len(phrase)], "{}")

    async def test_two_cpu_slots(self):
        gate = CpuGate(2)
        async with gate.lock:
            self.assertFalse(gate.lock.locked())
            async with gate.lock:
                self.assertTrue(gate.lock.locked())
            self.assertFalse(gate.lock.locked())
        with self.assertRaises(ValueError):
            CpuGate(3)
