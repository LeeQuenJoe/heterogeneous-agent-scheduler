"""Read-only Linux host sampling smoke run, not a workload/overhead benchmark."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import socket
import time
import uuid
from pathlib import Path
from typing import Any

from .collector import Collector, inspect_log


def identity() -> Any:
    host = Path("/etc/machine-id").read_text().strip()
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    if not host or not boot:
        raise ValueError("host and boot identity required")
    return dict(
        host_id=host,
        boot_id=boot,
        hostname=socket.gethostname(),
        clock_id=f"{host}:{boot}:CLOCK_MONOTONIC",
    )


def read_sample(clock_id: Any, collection_seq: Any, proc: Any = Path("/proc")) -> Any:
    start = time.monotonic_ns()
    metrics: dict[str, int | None] = dict(
        cpu_total_ticks=None, cpu_idle_ticks=None, mem_total_bytes=None, mem_available_bytes=None
    )
    errors = []
    try:
        fields = (proc / "stat").read_text().splitlines()[0].split()
        if fields[0] != "cpu" or len(fields) < 9:
            raise ValueError("missing aggregate CPU counters")
        ticks = [int(x) for x in fields[1:9]]
        if min(ticks) < 0:
            raise ValueError("negative CPU counter")
        # guest/guest_nice are already included in user/nice; exclude them.
        metrics.update(cpu_total_ticks=sum(ticks), cpu_idle_ticks=ticks[3])
    except (OSError, ValueError, IndexError) as exc:
        errors.append(dict(source="/proc/stat", error=str(exc)))
    try:
        entries = dict(line.split(":", 1) for line in (proc / "meminfo").read_text().splitlines())
        for source, target in [
            ("MemTotal", "mem_total_bytes"),
            ("MemAvailable", "mem_available_bytes"),
        ]:
            fields = entries[source].split()
            if len(fields) != 2 or fields[1] != "kB" or int(fields[0]) < 0:
                raise ValueError(f"invalid {source}")
            metrics[target] = int(fields[0]) * 1024
    except (OSError, ValueError, KeyError) as exc:
        errors.append(dict(source="/proc/meminfo", error=str(exc)))
    end = time.monotonic_ns()
    return dict(
        clock_id=clock_id,
        collection_seq=collection_seq,
        pool_id=None,
        instance_id=None,
        scope="host",
        collect_start_ns=start,
        collect_end_ns=end,
        source_observed_ns=None,
        source_seq=None,
        metrics=metrics,
        metric_validity={k: v is not None for k, v in metrics.items()},
        valid=not errors,
        errors=errors,
        cpu_ticks_per_second=os.sysconf("SC_CLK_TCK"),
    )


async def run(
    output: Any,
    count: Any = 10,
    interval: Any = 0.2,
    *,
    probe: Any = read_sample,
    ident: Any = None,
) -> Any:
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError("count must be a positive integer")
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("interval must be finite and positive")
    ident = identity() if ident is None else ident
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    run_id = "host-probe-" + str(uuid.uuid4())
    manifest = dict(
        run_id=run_id,
        provenance="real_host_probe",
        calls=[],
        identity=ident,
        count=count,
        interval_s=interval,
        scope="host",
        performance_evidence=False,
        durability="flush_only",
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    collector = await Collector(output / "events.jsonl", run_id, ident["clock_id"]).start()
    invalid = 0

    async def emit(kind: Any, payload: Any, stamp: Any = None) -> Any:
        return await collector.emit(
            dict(
                type=kind,
                clock_id=ident["clock_id"],
                t_ns=time.monotonic_ns() if stamp is None else stamp,
                payload=payload,
            )
        )

    try:
        await emit(
            "run_started",
            dict(
                config=manifest,
                initial_controls={"version": 0},
                collector=dict(queue_size=1024, batch_size=64, flush_interval_s=0.1, fsync=False),
            ),
        )
        for seq in range(1, count + 1):
            sample = await asyncio.to_thread(probe, ident["clock_id"], seq)
            invalid += not sample["valid"]
            await emit("sample_collected", dict(sample=sample), sample["collect_end_ns"])
            if seq < count:
                await asyncio.sleep(interval)
        await emit(
            "run_ended",
            dict(
                status="invalid" if invalid else "complete",
                ledger={},
                invalid_samples=invalid,
                scope="host",
            ),
        )
    finally:
        watermark = await collector.close()
    report = inspect_log(output / "events.jsonl")
    report.update(
        flushed_seq=watermark,
        invalid_samples=invalid,
        provenance="real_host_probe",
        performance_evidence=False,
    )
    (output / "structural-report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--interval", type=float, default=0.2)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.output, args.count, args.interval)), indent=2))
