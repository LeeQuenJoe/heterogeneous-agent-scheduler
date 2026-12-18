"""Generate explicitly simulated lifecycle evidence; never benchmarks a real backend."""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path
from typing import Any

from .collector import Collector, inspect_log


async def run(output: Any, unknown: Any = False) -> Any:
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    run_id = "sim-unknown-reconciled" if unknown else "sim-normal"
    clock = "sim-local-session:monotonic"
    manifest = dict(
        run_id=run_id,
        provenance="simulated_backend",
        calls=[dict(task_id="t1", call_id="c1", attempt_id=0, kind="gpu", deps=[])],
        clock_id=clock,
        scheduler_policy="fcfs",
        admission_mode="conservative_budget",
        performance_evidence=False,
    )
    with (output / "manifest.json").open("x") as f:
        json.dump(manifest, f, indent=2)
        f.flush()
    collector = await Collector(output / "events.jsonl", run_id, clock, batch_size=8).start()

    async def emit(kind: Any, payload: Any = None, **fields: Any) -> Any:
        return await collector.emit(
            dict(
                type=kind, t_ns=time.monotonic_ns(), clock_id=clock, payload=payload or {}, **fields
            )
        )

    await emit(
        "run_started",
        dict(
            config=manifest,
            collector=dict(queue_size=1024, batch_size=8, flush_interval_s=0.1, fsync=False),
            initial_controls={"version": 0},
        ),
    )
    await emit("task_arrived", dict(template="T1"), task_id="t1")
    c = dict(task_id="t1", call_id="c1", attempt_id=0, control_version=0)
    await emit(
        "ready",
        dict(kind="gpu", input_tokens_declared=16, max_output_tokens_declared=8, deps=[]),
        **c,
    )
    await emit(
        "reserve",
        dict(
            resources={"kv_tokens": 32, "gpu_slots": 1},
            ledger_before={"kv_tokens": 0, "gpu_slots": 0},
        ),
        reservation_id="r1",
        **c,
    )
    await emit(
        "admitted",
        dict(max_output_tokens_applied=8, max_tokens_control_version=0),
        reservation_id="r1",
        **c,
    )
    await emit("sent", dict(max_output_tokens_applied=8), **c)
    await asyncio.sleep(0.002)
    await emit("first_output", dict(output_tokens_actual=1), **c)
    if unknown:
        u = await emit(
            "unknown",
            dict(terminal_known=False),
            reason="simulated_timeout",
            reservation_id="r1",
            **c,
        )
        await emit(
            "end",
            dict(
                status="unknown",
                terminal_known=False,
                error={"code": "simulated_timeout"},
                cancel_confirmed=None,
            ),
            **c,
        )
        await asyncio.sleep(0.002)
        evidence = await emit(
            "reconcile",
            dict(status="ok", terminal_known=True, evidence="simulated_backend_query"),
            caused_by_event_id=u["event_id"],
            reservation_id="r1",
            **c,
        )
    else:
        evidence = await emit(
            "backend_end", dict(status="ok", terminal_known=True, source="simulated_backend"), **c
        )
        await emit(
            "end", dict(status="ok", terminal_known=True, error=None, cancel_confirmed=None), **c
        )
    await emit(
        "release",
        dict(resources={"kv_tokens": 32, "gpu_slots": 1}),
        reservation_id="r1",
        caused_by_event_id=evidence["event_id"],
        **c,
    )
    await emit("task_ended", dict(status="ok"), task_id="t1")
    await emit("run_ended", dict(status="complete", ledger={}, provenance="simulated_backend"))
    watermark = await collector.close()
    report = inspect_log(output / "events.jsonl")
    report.update(flushed_seq=watermark, provenance="simulated_backend", performance_evidence=False)
    (output / "structural-report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output")
    p.add_argument("--unknown", action="store_true")
    args = p.parse_args()
    print(json.dumps(asyncio.run(run(args.output, args.unknown)), indent=2))
