"""Declared CPU-to-GPU integration run; not a workload matrix or policy comparison."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from . import owned_gpu_smoke
from .collector import Collector
from .cpu_runtime import run_cpu_attempt


async def workload(
    collector: Collector,
    clock: str,
    gpu_call: Callable[..., Awaitable[bool]],
    stopped: asyncio.Event,
    ledger: dict[str, dict[str, int]],
) -> bool:
    async def emit(kind: str, payload: dict[str, Any], **fields: Any) -> Any:
        return await collector.emit(
            dict(type=kind, t_ns=time.monotonic_ns(), clock_id=clock, payload=payload, **fields)
        )

    cpu = dict(task_id="joint-task", call_id="cpu-call", attempt_id=0, control_version=0)
    gpu = dict(task_id="joint-task", call_id="gpu-call", attempt_id=0, control_version=0)
    waiting = await emit(
        "wait", {"deps": ["cpu-call"]}, **gpu, reason="parent_success_confirmation"
    )
    await emit("ready", {"kind": "cpu", "deps": []}, **cpu)
    ledger["cpu-reservation"] = {"cpu_slots": 1}
    await emit(
        "reserve",
        {"resources": {"cpu_slots": 1}, "ledger_before": {"cpu_slots": 0}},
        **cpu,
        reservation_id="cpu-reservation",
    )
    await emit(
        "admitted",
        {"admission_snapshot": {"ledger": {"cpu_slots": 0}}, "sample_event_ids": []},
        **cpu,
        reservation_id="cpu-reservation",
    )
    try:
        result = await run_cpu_attempt(
            collector.emit, clock_id=clock, task_id="joint-task", call_id="cpu-call", mode="ok"
        )
    except Exception as error:
        unknown = await emit(
            "unknown",
            {"terminal_known": False, "error": str(error)},
            **cpu,
            reason="cpu_adapter_failure",
            reservation_id="cpu-reservation",
        )
        await emit(
            "end",
            {"status": "unknown", "terminal_known": False},
            **cpu,
            caused_by_event_id=unknown["event_id"],
        )
        return False
    await emit(
        "release",
        {"resources": {"cpu_slots": 1}},
        **cpu,
        reservation_id="cpu-reservation",
        caused_by_event_id=result["event_id"],
    )
    del ledger["cpu-reservation"]
    if result["status"] != "ok" or stopped.is_set():
        return False
    await emit(
        "wake",
        {"wait_event_id": waiting["event_id"], "deps": ["cpu-call"]},
        **gpu,
        caused_by_event_id=result["end_event_id"],
        reason="parent_success_confirmed",
    )
    return await gpu_call(
        call_id="gpu-call",
        deps=["cpu-call"],
        resolved_parent_attempts=[
            {"call_id": "cpu-call", "attempt_id": 0, "evidence_event_id": result["end_event_id"]}
        ],
    )


async def run(output: Path, **options: Any) -> dict[str, Any]:
    calls = [
        dict(task_id="joint-task", call_id="cpu-call", attempt_id=0, kind="cpu", deps=[]),
        dict(task_id="joint-task", call_id="gpu-call", attempt_id=0, kind="gpu", deps=["cpu-call"]),
    ]
    return await owned_gpu_smoke.run(
        output,
        workload=workload,
        manifest_calls=calls,
        scope="declared_cpu_gpu_chain",
        task_id="joint-task",
        **options,
    )
