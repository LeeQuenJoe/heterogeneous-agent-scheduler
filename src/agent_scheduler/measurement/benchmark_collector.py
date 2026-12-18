"""Paired real CPU workload microbenchmark; does not certify GPU workload overhead."""

from __future__ import annotations

import asyncio
import hashlib
import json
import random
import statistics
import time
from pathlib import Path
from typing import Any

from .collector import Collector
from .resource_probe import identity


def cpu_chunk(iterations: int) -> str:
    data = b"x" * 65536
    digest = ""
    for _ in range(iterations):
        digest = hashlib.sha256(data).hexdigest()
    return digest


async def run(
    output: Path, *, pairs: int = 12, chunks: int = 64, iterations: int = 200
) -> dict[str, Any]:
    if pairs < 6 or chunks < 1 or iterations < 1:
        raise ValueError("at least six pairs and positive work counts required")
    output.mkdir(parents=True, exist_ok=False)
    ident = identity()
    design = dict(
        scope="collector_only_real_cpu_microbenchmark",
        pairs=pairs,
        chunks=chunks,
        sha256_iterations_per_chunk=iterations,
        bytes_per_hash=65536,
        order="alternating_AB_BA",
        threshold_fraction=0.01,
        timing="includes_collector_start_emit_flush_close",
        excludes=["GPU", "OTel", "resource_sampling", "joint_runner"],
        identity=ident,
        fsync=False,
        batch_size=64,
        queue_size=1024,
    )
    (output / "design.json").write_text(json.dumps(design, indent=2) + "\n")
    await asyncio.to_thread(cpu_chunk, iterations * 4)
    results: list[dict[str, Any]] = []
    for pair in range(pairs):
        times: dict[str, float] = {}
        order = ["baseline", "collector"] if pair % 2 == 0 else ["collector", "baseline"]
        for mode in order:
            begin = time.monotonic_ns()
            collector = None
            if mode == "collector":
                collector = await Collector(
                    output / f"pair-{pair:02d}.jsonl", f"overhead-{pair}", ident["clock_id"]
                ).start()

            async def emit(kind: str, payload: dict[str, Any]) -> None:
                if collector is not None:
                    await collector.emit(
                        dict(
                            type=kind,
                            t_ns=time.monotonic_ns(),
                            clock_id=ident["clock_id"],
                            payload=payload,
                        )
                    )

            await emit("run_started", {"provenance": "real_cpu_microbenchmark"})
            for index in range(chunks):
                digest = await asyncio.to_thread(cpu_chunk, iterations)
                await emit(
                    "sample_collected",
                    {"index": index, "digest": digest, "scope": "benchmark_marker"},
                )
            await emit("run_ended", {"status": "complete"})
            if collector is not None:
                await collector.close()
            times[mode] = (time.monotonic_ns() - begin) / 1e9
        results.append(
            dict(
                pair=pair,
                order=order,
                **times,
                overhead_fraction=times["collector"] / times["baseline"] - 1,
            )
        )
    ratios = [row["overhead_fraction"] for row in results]
    rng = random.Random(20261203)
    bootstrap = sorted(statistics.median(rng.choices(ratios, k=pairs)) for _ in range(5000))
    ci = [bootstrap[124], bootstrap[4874]]
    report = dict(
        design=design,
        pairs=results,
        median_overhead_fraction=statistics.median(ratios),
        bootstrap_median_95pct_interval=ci,
        status="passed_scoped_threshold" if ci[1] < 0.01 else "threshold_not_demonstrated",
        full_collector_acceptance=False,
        limitation="Single-host CPU microbenchmark only; no GPU or sampling overhead claim.",
    )
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
