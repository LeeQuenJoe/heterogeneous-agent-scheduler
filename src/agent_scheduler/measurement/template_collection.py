"""Collect declared T1–T4 DAGs with real CPU/GPU work and explicit timer IO."""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from . import hardware_runtime, owned_gpu_smoke
from .collector import Collector
from .cpu_runtime import run_cpu_attempt
from .sampling import SamplingStats
from .templates import make_task


def four_tasks(seed: int = 20261203) -> list[dict[str, Any]]:
    return [
        make_task(f"T{index + 1}", index, seed + index, 0, 4096, 1, 128 * 1024**2)
        for index in range(4)
    ]


async def execute(
    tasks: list[dict[str, Any]],
    collector: Collector | None,
    clock: str,
    gpu_call: Callable[..., Awaitable[bool]],
    stopped: asyncio.Event,
    ledger: dict[str, dict[str, int]],
    stats: SamplingStats | None = None,
) -> dict[str, Any]:
    proofs: dict[str, str] = {}
    proof_sequences: dict[str, int] = {}
    results: dict[str, Any] = {}
    cpu_lock = asyncio.Lock()
    last_cpu_release: str | None = None
    original_emit = None if collector is None else collector.emit

    async def capture(event: dict[str, Any]) -> Any:
        assert original_emit is not None
        receipt = await original_emit(event)
        if event["type"] == "end" and event.get("payload", {}).get("status") == "ok":
            proofs[event["call_id"]] = receipt["event_id"]
            proof_sequences[event["call_id"]] = receipt["seq"]
        return receipt

    if collector is not None:
        collector.emit = capture  # type: ignore[method-assign]

    async def emit(kind: str, payload: dict[str, Any], **fields: Any) -> Any:
        if collector is None:
            return {"event_id": None}
        return await collector.emit(
            dict(type=kind, t_ns=time.monotonic_ns(), clock_id=clock, payload=payload, **fields)
        )

    def snapshot() -> dict[str, int]:
        total: dict[str, int] = {}
        for reservation in ledger.values():
            for name, amount in reservation.items():
                total[name] = total.get(name, 0) + amount
        return total

    async def task_run(task: dict[str, Any]) -> bool:
        nonlocal last_cpu_release
        await asyncio.sleep(task["arrival_offset_ms"] / 1000)
        await emit(
            "task_arrived",
            {"template": task["template"], "seed": task["seed"]},
            task_id=task["task_id"],
        )
        futures: dict[str, asyncio.Task[bool]] = {}

        async def call(row: dict[str, Any]) -> bool:
            nonlocal last_cpu_release
            fields = dict(
                task_id=task["task_id"], call_id=row["call_id"], attempt_id=0, control_version=0
            )
            if row["deps"]:
                waiting = await emit(
                    "wait", {"deps": row["deps"]}, **fields, reason="parent_success_confirmation"
                )
                parent_ok = await asyncio.gather(*(futures[parent] for parent in row["deps"]))
                if not all(parent_ok):
                    results[row["call_id"]] = {
                        "status": "not_started",
                        "reason": "parent_not_successful",
                    }
                    return False
                refs = [
                    dict(call_id=parent, attempt_id=0, evidence_event_id=proofs.get(parent))
                    for parent in row["deps"]
                ]
                await emit(
                    "wake",
                    {"wait_event_id": waiting["event_id"], "parent_evidence": refs},
                    **fields,
                    reason="all_parents_success_confirmed",
                    caused_by_event_id=max(
                        refs, key=lambda ref: proof_sequences.get(ref["call_id"], -1)
                    )["evidence_event_id"],
                )
            else:
                refs = []
            if stopped.is_set():
                results[row["call_id"]] = {"status": "not_started", "reason": "admission_stopped"}
                return False
            if row["kind"] == "gpu":
                ok = await gpu_call(
                    task_id=task["task_id"],
                    call_id=row["call_id"],
                    deps=row["deps"],
                    resolved_parent_attempts=refs,
                    input_tokens=row["input_tokens"],
                    max_tokens=row["output_tokens"],
                )
                runtime = hardware_runtime.active.get()
                status = (
                    "ok" if ok else runtime.client_status(row["call_id"]) if runtime else "unknown"
                )
                results[row["call_id"]] = {"status": status, "kind": "gpu"}
                return ok
            await emit(
                "ready",
                {
                    "kind": row["kind"],
                    "deps": row["deps"],
                    "resolved_parent_attempts": refs,
                    "cpu_work": row.get("cpu_work"),
                    "io_ms_declared": row.get("io_ms"),
                    "cores_declared": row.get("cores"),
                    "mem_bytes_declared": row.get("mem_bytes"),
                },
                **fields,
            )
            if row["kind"] == "io":
                runtime = hardware_runtime.active.get()
                if runtime:
                    fields["control_version"] = runtime.controls["version"]
                await emit("admitted", {}, **fields)
                await emit("sent", {"provenance": "timer_simulated_io"}, **fields)
                await emit("io_started", {"io_ms_declared": row["io_ms"]}, **fields)
                await asyncio.sleep(row["io_ms"] / 1000)
                proof = await emit(
                    "backend_end",
                    {
                        "status": "ok",
                        "terminal_known": True,
                        "source": "timer_elapsed",
                        "backend_actual_end_ns": None,
                    },
                    **fields,
                )
                await emit(
                    "end",
                    {"status": "ok", "terminal_known": True, "provenance": "timer_simulated_io"},
                    **fields,
                    caused_by_event_id=proof["event_id"],
                )
                results[row["call_id"]] = {"status": "ok", "kind": "io", "io_ms": row["io_ms"]}
                return True
            queued = None
            if cpu_lock.locked():
                queued = await emit("wait", {}, **fields, reason="cpu_capacity")
            async with cpu_lock:
                if stopped.is_set():
                    results[row["call_id"]] = {
                        "status": "not_started",
                        "reason": "admission_stopped",
                    }
                    return False
                if queued is not None:
                    await emit(
                        "wake",
                        {"wait_event_id": queued["event_id"]},
                        **fields,
                        reason="cpu_slot_released",
                        caused_by_event_id=last_cpu_release,
                    )
                runtime = hardware_runtime.active.get()
                if runtime:
                    fields["control_version"] = runtime.controls["version"]
                before = snapshot()
                rid = "cpu:" + row["call_id"]
                resources = {"cpu_slots": 1}
                await emit(
                    "reserve",
                    {"resources": resources, "ledger_before": before},
                    **fields,
                    reservation_id=rid,
                )
                ledger[rid] = resources.copy()
                await emit("admitted", {"ledger_before": before}, **fields, reservation_id=rid)
                try:
                    runtime = hardware_runtime.active.get()
                    execute_cpu = (
                        run_cpu_attempt
                        if runtime is None
                        else functools.partial(runtime.cpu, run_cpu_attempt)
                    )
                    result = await execute_cpu(
                        None if collector is None else collector.emit,
                        clock_id=clock,
                        task_id=task["task_id"],
                        call_id=row["call_id"],
                        work=row["cpu_work"],
                        cpu_quota=100,
                        control_version=fields["control_version"],
                    )
                except Exception as error:
                    stopped.set()
                    unknown = await emit(
                        "unknown",
                        {"terminal_known": False, "error": str(error)},
                        **fields,
                        reservation_id=rid,
                        reason="cpu_adapter_failure",
                    )
                    await emit(
                        "end",
                        {"status": "unknown", "terminal_known": False},
                        **fields,
                        caused_by_event_id=unknown["event_id"],
                    )
                    results[row["call_id"]] = {"status": "unknown", "error": str(error)}
                    return False
                release = await emit(
                    "release",
                    {"resources": resources},
                    **fields,
                    reservation_id=rid,
                    caused_by_event_id=result["event_id"],
                )
                del ledger[rid]
                last_cpu_release = release["event_id"]
                results[row["call_id"]] = result
                return bool(result["status"] == "ok")

        for row in task["calls"]:
            futures[row["call_id"]] = asyncio.create_task(call(row))
        outcomes = await asyncio.gather(*futures.values(), return_exceptions=True)
        for call_id, outcome in zip(futures, outcomes):
            if isinstance(outcome, BaseException):
                results[call_id] = {"status": "unconfirmed", "error": repr(outcome)}
                stopped.set()
        ok = all(value is True for value in outcomes)
        await emit("task_ended", {"status": "ok" if ok else "unknown"}, task_id=task["task_id"])
        return ok

    if stats:
        stats.mark("start")
    started = time.monotonic_ns()
    try:
        outcomes = await asyncio.gather(*(task_run(task) for task in tasks), return_exceptions=True)
        ended = time.monotonic_ns()
        if stats:
            stats.mark("end")
        foreground = ended - started
        if collector is not None:
            await collector.flush()
        return dict(
            complete=all(value is True for value in outcomes),
            workload_start_ns=started,
            workload_end_ns=ended,
            foreground_ns=foreground,
            post_workload_flush_ns=time.monotonic_ns() - ended,
            clock_id=clock,
            calls=results,
            task_results=[
                str(value) if isinstance(value, BaseException) else value for value in outcomes
            ],
        )
    finally:
        if collector is not None and original_emit is not None:
            collector.emit = original_emit  # type: ignore[method-assign]


async def run(
    output: Path,
    *,
    tasks: list[dict[str, Any]] | None = None,
    instrumentation: bool = True,
    **options: Any,
) -> dict[str, Any]:
    tasks = four_tasks() if tasks is None else tasks
    calls = [
        dict(row, task_id=task["task_id"], attempt_id=0) for task in tasks for row in task["calls"]
    ]
    observed: dict[str, Any] = {}
    stats = SamplingStats() if options.get("metrics_mode", "legacy") != "legacy" else None

    async def workload(
        collector: Collector | None,
        clock: str,
        gpu_call: Callable[..., Awaitable[bool]],
        stopped: asyncio.Event,
        ledger: dict[str, dict[str, int]],
    ) -> bool:
        observed.update(await execute(tasks, collector, clock, gpu_call, stopped, ledger, stats))
        return bool(observed["complete"])

    result = await owned_gpu_smoke.run(
        output,
        workload=workload,
        sampling_stats=stats,
        manifest_calls=calls,
        scope="controlled_static_T1_T4_v1",
        workload_tasks=True,
        instrumentation=instrumentation,
        manifest_metadata={
            "tasks": tasks,
            "logical_trace_id": hashlib.sha256(
                json.dumps(tasks, sort_keys=True).encode()
            ).hexdigest(),
            "workload_version": "static-template-v1",
        },
        warmup_requests=1,
        **options,
    )
    (output / "workload-result.json").write_text(json.dumps(observed, indent=2) + "\n")
    result["workload"] = observed
    return result
