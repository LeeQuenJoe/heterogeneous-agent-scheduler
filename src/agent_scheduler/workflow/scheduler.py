"""One task per scheduling session. The graph never owns hardware or reservations."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from ..hardware.contracts import ExecutionRecord
from ..measurement.collector import Collector
from ..measurement.cpu_runtime import MEMORY_BYTES, run_cpu_attempt
from ..measurement.hardware_runtime import HardwareRuntime, atomic_json

Row = dict[str, Any]


@dataclass(frozen=True)
class Node:
    name: str
    action: str
    kind: Literal["cpu", "llm"]
    parents: tuple[str, ...] = ()

    def declaration(self, task: str) -> Row:
        return dict(
            task_id=task,
            call_id=f"{task}.{self.name}",
            step_id=self.action,
            attempt_id=0,
            kind="gpu" if self.kind == "llm" else "cpu",
            deps=[f"{task}.{p}" for p in self.parents],
        )


@dataclass(frozen=True)
class Request:
    node: Node
    content: str
    max_tokens: int = 0
    attempt_id: int = 0


@dataclass(frozen=True)
class Result:
    record: ExecutionRecord
    value: str
    end_event_id: str


class Scheduler(Protocol):
    def expand(self, nodes: list[Node]) -> None: ...
    async def submit(self, request: Request) -> Result: ...
    def cancel(self) -> None: ...


class CpuGate:
    """Shared FIFO parser slots and the most recent release receipt."""

    def __init__(self, slots: int = 1, corpus: str | None = None) -> None:
        if slots not in (1, 2):
            raise ValueError("unsupported CPU slot count")
        self.corpus = corpus
        self.lock = asyncio.BoundedSemaphore(slots)
        self.last_release: str | None = None
        self.queued = 0


class Session:
    def __init__(
        self,
        root: Node,
        runtime: HardwareRuntime,
        collector: Collector,
        gpu: Callable[..., Awaitable[bool]],
        stopped: asyncio.Event,
        ledger: dict[str, dict[str, int]],
        manifest: Row,
        encode: Callable[[str], list[int]],
        *,
        task_id: str | None = None,
        cpu: CpuGate | None = None,
    ):
        self.runtime, self.collector, self.gpu = runtime, collector, gpu
        self.stopped, self.ledger, self.manifest, self.encode = stopped, ledger, manifest, encode
        tasks = [item["task_id"] for item in manifest["tasks"]]
        if len(tasks) != 1 and (task_id is None or cpu is None):
            raise ValueError("batch requires explicit task and shared CPU gate")
        self.task: str = task_id if task_id is not None else tasks[0]
        if (
            tasks.count(self.task) != 1
            or [c for c in manifest["calls"] if c["task_id"] == self.task]
            != [root.declaration(self.task)]
            or root.parents
            or not root.name.isidentifier()
            or root.kind not in ("cpu", "llm")
        ):
            raise ValueError("invalid root")
        self.nodes = {root.name: root}
        self.started: set[str] = set()
        self.done: dict[str, Result] = {}
        self.pending: set[asyncio.Task[Result]] = set()
        self.cpu = cpu or CpuGate()

    def expand(self, nodes: list[Node]) -> None:
        if self.stopped.is_set() or not nodes:
            raise ValueError("inactive or empty expansion")
        plan = dict(self.nodes)
        for n in nodes:
            if (
                not n.name.isidentifier()
                or n.name in plan
                or not n.parents
                or len(set(n.parents)) != len(n.parents)
                or set(n.parents) - plan.keys()
                or n.kind not in ("cpu", "llm")
            ):
                raise ValueError("invalid expansion")
            plan[n.name] = n
        # Same event loop, no await between reading and replacing the shared list.
        declarations = self.manifest["calls"] + [n.declaration(self.task) for n in nodes]
        if len({d["call_id"] for d in declarations}) != len(declarations):
            raise ValueError("duplicate batch declaration")
        atomic_json(self.runtime.output / "manifest.json", {**self.manifest, "calls": declarations})
        self.manifest["calls"][:] = declarations
        self.nodes = plan

    def cancel(self) -> None:
        self.stopped.set()

    async def drain(self) -> None:
        if self.pending:
            await asyncio.gather(*self.pending, return_exceptions=True)

    async def submit(self, request: Request) -> Result:
        node = request.node
        if self.stopped.is_set() or self.nodes.get(node.name) != node:
            raise RuntimeError("session stopped or undeclared node")
        if request.attempt_id != 0 or node.name in self.started:
            raise ValueError("duplicate or unsupported attempt")
        if any(parent not in self.done for parent in node.parents):
            raise RuntimeError("missing confirmed parent")
        self.started.add(node.name)
        job = asyncio.create_task(self._execute(request))
        self.pending.add(job)
        try:
            result = await asyncio.shield(job)
            if self.stopped.is_set():
                raise RuntimeError("session stopped")
            self.done[node.name] = result
            return result
        except BaseException:
            self.cancel()
            raise
        finally:
            if job.done():
                self.pending.discard(job)

    async def _execute(self, request: Request) -> Result:
        n = request.node
        call = n.declaration(self.task)
        cid = call["call_id"]
        refs = [
            dict(
                call_id=self.done[p].record.op_id,
                attempt_id=0,
                evidence_event_id=self.done[p].end_event_id,
            )
            for p in n.parents
        ]
        if self.stopped.is_set():
            raise RuntimeError("stopped")
        if n.kind == "llm":
            ids = tuple(self.encode(request.content))
            if not ids or request.max_tokens <= 0 or len(ids) + request.max_tokens > 2048:
                raise ValueError("context budget exceeded")
            completion: Row = {}
            ok = await self.gpu(
                task_id=self.task,
                call_id=cid,
                deps=call["deps"],
                resolved_parent_attempts=refs,
                input_tokens=len(ids),
                max_tokens=request.max_tokens,
                prompt_ids=ids,
                completion=completion,
            )
            if not ok:
                raise RuntimeError("unconfirmed inference")
            value = completion["text"].strip()
            if not value or completion["finish_reason"] != "stop":
                raise RuntimeError("empty or truncated generation")
            end = completion["end_event_id"]
        else:
            if n.action != "parse" or request.max_tokens:
                raise ValueError("unsupported CPU action")
            value, end = await self._parse(call, refs, request.content)
        record = self.runtime.completed_record(cid)
        if (
            record.status != "succeeded"
            or not record.terminal_known
            or record.confirmed_ns is None
            or (record.op_id, record.attempt_id, record.task_id) != (cid, 0, self.task)
            or record.pool_id != ("llm-main" if n.kind == "llm" else "cpu-main")
            or record.instance_id != self.runtime.instances[record.pool_id]
            or not end
        ):
            raise RuntimeError("invalid execution receipt")
        return Result(record, value, end)

    async def _parse(self, call: Row, refs: list[Row], content: str) -> tuple[str, str]:
        import json

        cid = call["call_id"]
        rid = "cpu:" + cid

        async def emit(kind: str, payload: Row, **fields: Any) -> Any:
            return await self.collector.emit(
                dict(
                    type=kind,
                    t_ns=time.monotonic_ns(),
                    clock_id=self.runtime.clock,
                    task_id=self.task,
                    call_id=cid,
                    attempt_id=0,
                    control_version=self.runtime.controls["version"],
                    payload=payload,
                    **fields,
                )
            )

        await emit(
            "ready",
            dict(
                kind="cpu",
                deps=call["deps"],
                resolved_parent_attempts=refs,
                cpu_work="document",
                cores_declared=1,
                mem_bytes_declared=MEMORY_BYTES,
            ),
        )
        waiting = None
        gate = self.cpu
        if gate.lock.locked() or gate.queued:
            waiting = await emit("wait", {}, reason="cpu_capacity")
        gate.queued += 1
        try:
            await gate.lock.acquire()
        finally:
            gate.queued -= 1
        try:
            if self.stopped.is_set():
                raise RuntimeError("stopped")
            if waiting:
                await emit(
                    "wake",
                    {"wait_event_id": waiting["event_id"]},
                    reason="cpu_capacity_available",
                    caused_by_event_id=gate.last_release,
                )
            before: dict[str, int] = {}
            for resources in self.ledger.values():
                for k, v in resources.items():
                    before[k] = before.get(k, 0) + v
            self.ledger[rid] = {"cpu_slots": 1}
            await emit(
                "reserve",
                dict(resources=self.ledger[rid], ledger_before=before),
                reservation_id=rid,
            )
            await emit("admitted", dict(ledger_before=before), reservation_id=rid)
            try:
                data = await self.runtime.cpu(
                    run_cpu_attempt,
                    self.collector.emit,
                    self.runtime.clock,
                    self.task,
                    cid,
                    "document",
                    100,
                    document=content,
                    corpus=gate.corpus,
                )
            except Exception as exc:
                self.cancel()
                unknown = await emit(
                    "unknown",
                    dict(terminal_known=False, error=str(exc)),
                    reservation_id=rid,
                    reason="cpu_adapter_failure",
                )
                await emit(
                    "end",
                    dict(status="unknown", terminal_known=False),
                    caused_by_event_id=unknown["event_id"],
                )
                raise
            release = await emit(
                "release",
                dict(resources=self.ledger[rid]),
                reservation_id=rid,
                caused_by_event_id=data["event_id"],
            )
            gate.last_release = release["event_id"]
            del self.ledger[rid]
            if data["status"] != "ok":
                raise RuntimeError("document parsing failed")
            return json.dumps(data["work_result"]), data["end_event_id"]
        except BaseException:
            self.cancel()
            raise
        finally:
            gate.lock.release()
