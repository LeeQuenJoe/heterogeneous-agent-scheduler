"""Predeclared OBS-01 diagnostic: legacy reference then two counterbalanced pairs."""

import argparse
import asyncio
import hashlib
import json
import os
import statistics
import time
import traceback
from pathlib import Path

from agent_scheduler.measurement import benchmark_pipeline as bench
from agent_scheduler.measurement import owned_gpu_smoke as owned
from agent_scheduler.measurement import template_collection as templates
from agent_scheduler.measurement.resource_probe import identity
from agent_scheduler.measurement.sampling import PERIOD_NS

ORDER = ["legacy", "oneshot", "persistent", "persistent", "oneshot"]


def score(directory, work, mode):
    rows = [json.loads(s) for s in (directory / "events.jsonl").read_text().splitlines()]
    samples = {
        r["event_id"]: r
        for r in rows
        if r["type"] == "sample_collected" and r["payload"]["sample"]["scope"] == "engine"
    }
    instance = bench.read(directory / "owned-instance.json")["instance_id"]
    starts = [r["payload"]["sample"]["collect_start_ns"] for r in samples.values()]
    intervals = [(b - a) / 1e6 for a, b in zip(starts, starts[1:])]
    ages = []
    fresh = 0
    gpu_ids = {
        c["call_id"] for c in bench.read(directory / "manifest.json")["calls"] if c["kind"] == "gpu"
    }
    admissions = [e for e in rows if e["type"] == "admitted" and e["call_id"] in gpu_ids]
    if (
        not gpu_ids
        or len(admissions) != len(gpu_ids)
        or {e["call_id"] for e in admissions} != gpu_ids
    ):
        raise ValueError("missing GPU decision")
    for event in admissions:
        engine = event["payload"]["admission_snapshot"]["engine"]
        ref = samples[engine["sample_event_id"]]
        s = ref["payload"]["sample"]
        age = engine["sample_age_ns"] / 1e6
        if (
            s["instance_id"] != instance
            or ref["emitted_clock_id"] != event["clock_id"]
            or ref["emitted_ns"] > event["t_ns"]
            or s["clock_id"] != event["clock_id"]
            or s["collect_end_ns"] > event["t_ns"]
            or age < 0
            or ref["seq"] >= event["seq"]
        ):
            raise ValueError("wrong instance or future sample")
        ages.append(age)
        fresh += int(s["valid"] and age <= 500)
    report = dict(
        mode=mode,
        foreground_s=work["foreground_ns"] / 1e9,
        gpu_calls=len(ages),
        fresh=fresh,
        fresh_fraction=fresh / len(ages),
        max_age_ms=max(ages),
        ages_ms=ages,
        intervals_ms=intervals,
        median_interval_ms=statistics.median(intervals),
        samples=len(starts),
    )
    if mode == "legacy":
        return report
    stats = bench.read(directory / "metrics-sampling.json")
    a, b = stats["window"]["start"], stats["window"]["end"]
    ticks = [t for t in stats["ticks"] if a["t_ns"] <= t["due_ns"] < b["t_ns"]]
    expected = list(range(stats["origin_ns"] + PERIOD_NS, b["t_ns"], PERIOD_NS))
    if not ticks or [t["due_ns"] for t in ticks] != [d for d in expected if d >= a["t_ns"]]:
        raise ValueError("incomplete schedule")
    valid = sum(t["status"] == "valid" and t["event_id"] in samples for t in ticks)
    skipped = sum(t["status"] == "skipped" for t in ticks)
    worker = b["worker_s"] - a["worker_s"]
    parent = b["runner_s"] - a["runner_s"]
    if min(worker, parent) < 0:
        raise ValueError("invalid CPU attribution")
    report.update(
        planned=len(ticks),
        valid=valid,
        skipped=skipped,
        failed=len(ticks) - valid - skipped,
        valid_fraction=valid / len(ticks),
        runner_s=parent,
        metrics_cpu_s=worker,
        total_cpu_s=parent + worker,
        workers=len(stats["workers"]),
        quality=valid / len(ticks) >= 0.95 and fresh / len(ages) >= 0.95,
    )
    return report


async def run(args):
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    tasks = templates.four_tasks()
    if os.getenv("VLLM_USE_FLASHINFER_SAMPLER") != "0":
        raise ValueError("requires VLLM_USE_FLASHINFER_SAMPLER=0")
    opts = dict(
        vllm=args.vllm,
        model=args.model,
        expected_boot=args.expected_boot,
        gpu_uuid=args.gpu_uuid,
        cuda_home=args.cuda_home,
        request_tracing=True,
        temperature_stop_c=90,
    )
    sources = bench.source_fingerprints()
    bench.save(
        out / "design.json",
        dict(
            scope="OBS-01 pilot only",
            order=ORDER,
            options=opts,
            tasks=tasks,
            source=sources,
            script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            first_port=args.port,
            entry_max_c=60,
            cooldown_timeout_s=180,
            expected_model_sha256=args.model_sha256,
            period_ns=PERIOD_NS,
            clock_ticks_per_s=os.sysconf("SC_CLK_TCK"),
            warmups=1,
            quality="valid/planned >= .95; visible same-instance age <=500ms at >=95% GPU gates",
            window="scheduled during foreground, valid return may finish during drain",
            comparison="median paired foreground runner + metrics CPU delta persistent - oneshot",
            stop="invalid arm, mismatch, owner loss, timeout or safety stop; no replacement",
        ),
    )
    reports = []
    baseline = None
    try:
        for i, mode in enumerate(ORDER):
            port = args.port + i
            path = out / f"{i}-{mode}"
            if (
                identity()["boot_id"] != args.expected_boot
                or bench.source_fingerprints() != sources
            ):
                raise ValueError("boot or source changed")
            if owned.model_fingerprint(args.model)["sha256"] != args.model_sha256:
                raise ValueError("model changed")
            owned.check_port_available(port)
            deadline = time.monotonic() + 180
            while True:
                gpu = owned.gpu_status(args.gpu_uuid)
                if time.monotonic() >= deadline:
                    raise RuntimeError("cooldown timeout")
                if gpu["temperature_c"] <= 60:
                    break
                await asyncio.sleep(4)
            bench.save(out / f"entry-{i}.json", gpu)
            print("starting", i, mode, gpu["temperature_c"], flush=True)
            result = await templates.run(path, tasks=tasks, metrics_mode=mode, port=port, **opts)
            work = result["workload"]
            if (
                result["status"] != "passed_checks"
                or not result["owned_workload_complete"]
                or not work["complete"]
                or bench.source_fingerprints() != sources
            ):
                raise ValueError(f"invalid arm {i}")
            config = dict(
                identity=identity(),
                deployment=bench.deployment(path / "deployment.json", True, port),
                outputs=bench.receipts(path, tasks, work),
            )
            if baseline is None:
                baseline = config
                bench.save(out / "reference.json", baseline)
            if config != baseline:
                raise ValueError("deployment or output mismatch")
            report = score(path, work, mode)
            bench.save(out / f"arm-{i}.json", report)
            reports.append(report)
            print({k: v for k, v in report.items() if not isinstance(v, list)}, flush=True)
            if mode != "legacy" and not report["quality"]:
                raise ValueError("sampling quality below pilot threshold")
        deltas = [
            reports[p]["total_cpu_s"] - reports[o]["total_cpu_s"] for p, o in [(2, 1), (3, 4)]
        ]
        bench.save(
            out / "summary.json",
            dict(arms=reports, deltas=deltas, median=statistics.median(deltas)),
        )
    except BaseException:
        bench.save(
            out / "interrupted.json", dict(completed=len(reports), error=traceback.format_exc())
        )
        raise


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    for k in ("model", "vllm", "cuda-home"):
        p.add_argument("--" + k, type=Path, required=True)
    for k in ("gpu-uuid", "expected-boot", "model-sha256"):
        p.add_argument("--" + k, required=True)
    p.add_argument("--port", type=int, required=True)
    asyncio.run(run(p.parse_args()))
