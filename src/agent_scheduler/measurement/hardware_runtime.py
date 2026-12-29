"""Bind owned measurement backends to the hardware catalog and dispatch ports."""

from __future__ import annotations

import asyncio
import copy
import json
import os
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from agent_scheduler.hardware.catalog import Catalog
from agent_scheduler.hardware.contracts import (
    ExecutionRecord,
    Operation,
    PoolInfo,
    PoolState,
    Status,
    to_dict,
)
from agent_scheduler.hardware.execution import BoundExecutionPort

active: ContextVar[HardwareRuntime | None] = ContextVar("hardware_measurement", default=None)


Row = dict[str, Any]
Backend = Callable[[Operation], Awaitable[ExecutionRecord]]


def kv_capacity(output: Path) -> int | None:
    values: set[int] = set()
    for path in (output / "vllm-stdout.log", output / "vllm-stderr.log"):
        if path.is_file():
            values.update(
                int(value.replace(",", ""))
                for value in re.findall(
                    r"GPU KV cache size:\s*([\d,]+) tokens", path.read_text(errors="replace")
                )
            )
    return values.pop() if len(values) == 1 else None


def atomic_json(path: Path, value: Any) -> None:
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, allow_nan=False) + "\n")
    os.replace(temp, path)


class HardwareRuntime:
    def __init__(
        self, output: Path, run_id: str, clock: str, controls: dict[str, int], enabled: bool
    ) -> None:
        self.output, self.run_id, self.clock, self.enabled = output, run_id, clock, enabled
        self.catalog = Catalog(clock_id=clock)
        self.view = self.catalog.view()
        self.controls: Row = dict(
            version=controls["version"],
            values={k: v for k, v in controls.items() if k != "version"},
        )
        self.tasks: dict[str, Row] = {}
        self.calls: dict[tuple[str, str, int | None], Row] = {}
        self.ledger: dict[str, Row] = {}
        self.status = "starting"
        self.sequence = 0
        self.errors: list[str] = []
        self.records: list[Row] = []
        self.ports: dict[str, BoundExecutionPort] = {}
        self.backends: dict[tuple[str, str, int], Backend] = {}
        self.attempts: dict[
            tuple[str, int], tuple[Operation, asyncio.Task[ExecutionRecord], Row]
        ] = {}
        self.instances: dict[str, str] = {}
        self.writer: asyncio.Task[None] | None = None
        self.done = asyncio.Event()

    def register(self, info: PoolInfo, instance: str, deployment: str | None, metrics: Row) -> None:
        self.catalog.register_pool(info)
        self.instances[info.pool_id] = instance
        self.catalog.set_instance(
            PoolState(
                pool_id=info.pool_id,
                instance_id=instance,
                health="ready",
                deployment_key=deployment,
                metrics=metrics,
            ),
            time.monotonic_ns(),
            self.clock,
        )
        self.ports[info.pool_id] = BoundExecutionPort(
            self.view, info.pool_id, self._execute, clock_id=self.clock, max_state_age_ms=2000
        )

    async def _execute(self, op: Operation, options: Mapping[str, Any]) -> ExecutionRecord:
        return await self.backends[(op.pool_id, op.op_id, op.attempt_id)](op)

    async def submit(
        self,
        op: Operation,
        backend: Backend,
        evidence: Row,
        *,
        on_result: Callable[[ExecutionRecord], Awaitable[None]] | None = None,
    ) -> ExecutionRecord:
        key = op.op_id, op.attempt_id
        previous = self.attempts.get(key)
        if previous:
            original, task, original_evidence = previous
            if original != op:
                return ExecutionRecord(
                    task_id=op.task_id,
                    op_id=op.op_id,
                    attempt_id=op.attempt_id,
                    pool_id=op.pool_id,
                    instance_id=self.instances.get(op.pool_id),
                    clock_id=self.clock,
                    status="rejected",
                    terminal_known=True,
                    end_ns=time.monotonic_ns(),
                    error="conflicting_operation",
                )
            record = await asyncio.shield(task)
            evidence.update(original_evidence)
            return record

        async def dispatch() -> ExecutionRecord:
            binding = op.pool_id, op.op_id, op.attempt_id
            self.backends[binding] = backend
            try:
                record = await self.ports[op.pool_id].submit(op, self.instances[op.pool_id])
                if self.enabled:
                    self.records.append(
                        {
                            **record.to_dict(),
                            "evidence": {k: v for k, v in evidence.items() if k != "_raw"},
                        }
                    )
                if on_result:
                    await on_result(record)
                return record
            finally:
                self.backends.pop(binding, None)

        task = asyncio.create_task(dispatch())
        self.attempts[key] = op, task, evidence
        return await asyncio.shield(task)

    async def gpu(
        self,
        request: Row,
        task: str,
        call: str,
        declared: int,
        timeout: float,
        stopped: asyncio.Event,
        port: int,
        parent: str | None,
        on_send: Callable[[], Awaitable[None]] | None = None,
    ) -> Row:
        from .owned_gpu_smoke import exchange, final_response

        evidence: dict[str, Any] = {}
        op = Operation(
            pool_id="llm-main",
            kind="llm",
            task_id=task,
            op_id=call,
            attempt_id=0,
            payload=request,
            demand={"input_tokens": declared, "max_output_tokens": request["max_tokens"]},
            timeout_s=timeout + 2,
        )

        async def backend(op: Operation) -> ExecutionRecord:
            if on_send is not None:
                await on_send()
            frozen = to_dict(op.payload)
            response = await exchange(
                f"http://127.0.0.1:{port}/v1/completions",
                json.dumps(frozen).encode(),
                timeout,
                stopped,
                parent,
            )
            evidence["_raw"] = response
            terminal = final_response(response, frozen["model"], declared, frozen["max_tokens"])
            usage = terminal["usage"] if terminal else {}
            known = bool(
                terminal
                and (isinstance(frozen["prompt"], str) or usage["prompt_tokens"] == declared)
            )
            return ExecutionRecord(
                task_id=task,
                op_id=call,
                attempt_id=0,
                pool_id=op.pool_id,
                instance_id=self.instances[op.pool_id],
                clock_id=self.clock,
                status="succeeded" if known else "failed",
                terminal_known=known,
                sent_ns=response["sent_ns"],
                end_ns=response["received_ns"],
                confirmed_ns=response["received_ns"] if known else None,
                input_tokens=usage.get("prompt_tokens"),
                output_tokens=usage.get("completion_tokens"),
                backend_status="succeeded" if known else None,
                error=None if known else "http_terminal_unknown",
            )

        record = await self.submit(op, backend, evidence)
        response = evidence.get("_raw")
        if record.status == "succeeded" and record.terminal_known and isinstance(response, dict):
            return response
        return dict(
            status=None,
            error=record.error or record.status,
            body_base64=None,
            sent_ns=record.sent_ns,
            received_ns=record.end_ns,
            execution_status=record.status,
            terminal_known=record.terminal_known,
            raw_response=response,
        )

    async def cpu(
        self,
        execute: Callable[..., Awaitable[Row]],
        emit: Callable[..., Awaitable[Any]] | None,
        clock_id: str,
        task_id: str,
        call_id: str,
        work: str,
        cpu_quota: int,
        control_version: int = 0,
        document: str | None = None,
        corpus: str | None = None,
    ) -> Row:
        evidence: dict[str, Any] = {}
        op = Operation(
            pool_id="cpu-main",
            kind="cpu",
            task_id=task_id,
            op_id=call_id,
            attempt_id=0,
            payload={
                "work": work,
                "cpu_quota": cpu_quota,
                **({"corpus": corpus} if corpus is not None else {}),
                **({"document": document} if document is not None else {}),
            },
        )
        terminal_event: Row | None = None

        async def capture(event: Row) -> Any:
            nonlocal terminal_event
            if event["type"] == "end":
                terminal_event = event
                return {"event_id": None}
            assert emit is not None
            return await emit(event)

        async def confirmed(record: ExecutionRecord) -> None:
            if record.status == "rejected" and record.terminal_known and record.sent_ns is None:
                event_id = None
                if emit:
                    receipt = await emit(
                        dict(
                            type="end",
                            t_ns=time.monotonic_ns(),
                            clock_id=clock_id,
                            task_id=task_id,
                            call_id=call_id,
                            attempt_id=0,
                            control_version=control_version,
                            payload=dict(
                                status="rejected",
                                terminal_known=True,
                                source="execution_port_pre_dispatch",
                                error={"code": record.error},
                                cancel_confirmed=None,
                            ),
                        )
                    )
                    event_id = receipt["event_id"]
                evidence["_raw"] = dict(
                    status="rejected", event_id=event_id, end_event_id=event_id, error=record.error
                )
            if (
                record.status in ("succeeded", "failed", "cancelled")
                and record.terminal_known
                and terminal_event
                and emit
            ):
                receipt = await emit(terminal_event)
                evidence["_raw"]["end_event_id"] = receipt["event_id"]

        async def backend(op: Operation) -> ExecutionRecord:
            result = await execute(
                capture if emit else None,
                clock_id=clock_id,
                task_id=task_id,
                call_id=call_id,
                work=work,
                **({"corpus": op.payload["corpus"]} if corpus is not None else {}),
                **({"document": op.payload["document"]} if document is not None else {}),
                cpu_quota=cpu_quota,
                control_version=control_version,
            )
            statuses: dict[str, Status] = {
                "ok": "succeeded",
                "error": "failed",
                "cancelled": "cancelled",
            }
            status = statuses[result["status"]]
            evidence["_raw"] = result
            evidence.update({k: result[k] for k in ("unit", "pid", "cgroup_path", "event_id")})
            return ExecutionRecord(
                task_id=task_id,
                op_id=call_id,
                attempt_id=0,
                pool_id=op.pool_id,
                instance_id=self.instances[op.pool_id],
                clock_id=self.clock,
                status=status,
                cancel_confirmed=True if status == "cancelled" else None,
                terminal_known=True,
                confirmed_ns=result["confirmed_ns"],
                end_ns=time.monotonic_ns(),
                backend_status=status,
            )

        record = await self.submit(op, backend, evidence, on_result=confirmed)
        result = evidence.get("_raw")
        if (
            not isinstance(result, dict)
            or record.status not in ("succeeded", "failed", "cancelled", "rejected")
            or not record.terminal_known
        ):
            raise RuntimeError(record.error)
        return result

    def completed_record(self, call_id: str) -> ExecutionRecord:
        op, task, _ = self.attempts[(call_id, 0)]
        if not task.done():
            raise RuntimeError("operation pending")
        return task.result()

    def client_status(self, call_id: str) -> str:
        attempt = self.attempts.get((call_id, 0))
        if not attempt or not attempt[1].done():
            return "unknown"
        record = attempt[1].result()
        if not record.terminal_known:
            return "unknown"
        return {
            "succeeded": "ok",
            "failed": "error",
            "cancelled": "cancelled",
            "rejected": "rejected",
        }.get(record.status, "unknown")

    def observe(self, event: Row, receipt: Row) -> None:
        kind, payload = event["type"], event["payload"]
        if kind.startswith("control_"):
            self.controls["last_request"] = dict(
                **payload,
                status=kind.removeprefix("control_"),
                event_id=receipt.get("event_id"),
                reason=event.get("reason"),
            )
            if kind == "control_effective" and payload.get("knob") == "gpu.max_inflight":
                self.controls["version"] = event.get("control_version")
                self.controls["values"]["gpu.max_inflight"] = payload.get("new")
        task, call = event.get("task_id"), event.get("call_id")
        if task and kind in ("task_arrived", "task_ended"):
            self.tasks[task] = dict(
                task_id=task,
                status=payload.get("status", "running"),
                **{k: payload[k] for k in ("template",) if k in payload},
            )
        if call and task:
            row = self.calls.setdefault(
                (task, call, event.get("attempt_id")),
                dict(task_id=task, call_id=call, attempt_id=event.get("attempt_id")),
            )
            if kind in ("ready", "wait", "wake", "admitted", "sent", "end", "unknown"):
                row.update(status=payload.get("status", kind), reason=event.get("reason"))
            if "deps" in payload:
                row["deps"] = list(payload["deps"])
            if kind == "wait":
                row["wait_since_ns"] = event.get("t_ns")
                row["last_wait_reason"] = event.get("reason")
            if kind == "wake":
                start = row.get("wait_since_ns")
                end = event.get("t_ns")
                if isinstance(start, int) and isinstance(end, int) and start <= end:
                    row["last_wait_ns"] = end - start
                    row.setdefault("wait_history", []).append(
                        dict(
                            reason=row.get("last_wait_reason"),
                            start_ns=start,
                            end_ns=end,
                            duration_ns=end - start,
                            wake_cause_event_id=event.get("caused_by_event_id"),
                        )
                    )
                row["wait_since_ns"] = None
                row["wake_cause_event_id"] = event.get("caused_by_event_id")
            if "kind" in payload:
                row["kind"] = payload["kind"]
        rid = event.get("reservation_id")
        if kind == "reserve" and rid is not None:
            self.ledger[rid] = payload["resources"]
        elif kind == "release" and rid is not None:
            self.ledger.pop(rid, None)
        elif kind == "run_started":
            self.status = "running"
        elif kind == "run_ended":
            self.status = payload["status"]
            self.errors.extend(
                str(x) for x in [payload.get("failure"), *payload.get("monitor_failure", [])] if x
            )

    def snapshot(self) -> Row:
        inflight = sum(v.get("gpu_slots", 0) for v in self.ledger.values())
        limit = self.controls["values"].get("gpu.max_inflight")
        self.controls["inflight"] = inflight
        self.controls["draining"] = isinstance(limit, int) and inflight > limit
        snap = self.view.snapshot().to_dict()
        self.sequence += 1
        return dict(
            schema_version="1.0",
            run_id=self.run_id,
            clock_id=self.clock,
            generated_ns=snap["observed_ns"],
            generated_wall_ns=time.time_ns(),
            sequence=self.sequence,
            resources=[dict(info=v, state=snap["states"][k]) for k, v in snap["pools"].items()],
            runtime=copy.deepcopy(
                dict(
                    status=self.status,
                    tasks=list(self.tasks.values()),
                    calls=list(self.calls.values()),
                    ledger=self.ledger,
                    controls=self.controls,
                )
            ),
            errors=self.errors.copy(),
        )

    async def publish(self) -> None:
        while True:
            await asyncio.to_thread(atomic_json, self.output / "live-state.json", self.snapshot())
            if self.done.is_set():
                break
            try:
                await asyncio.wait_for(self.done.wait(), timeout=0.15)
            except TimeoutError:
                pass

    async def close(self) -> None:
        pending = [task for _, task, _ in self.attempts.values() if not task.done()]
        if pending:
            await asyncio.gather(*(asyncio.shield(task) for task in pending))
        if self.writer:
            self.done.set()
            await self.writer
            await asyncio.to_thread(atomic_json, self.output / "live-state.json", self.snapshot())
            await asyncio.to_thread(
                atomic_json,
                self.output / "hardware-execution-records.json",
                dict(
                    schema_version="1.0",
                    run_id=self.run_id,
                    clock_id=self.clock,
                    records=self.records,
                    catalog=self.view.snapshot().to_dict(),
                ),
            )
