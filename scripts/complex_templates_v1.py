"""Plan and execute paired static-DAG experiments. One owned engine per run."""

import argparse
import asyncio
import hashlib
import json
import random
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from agent_scheduler.measurement import owned_gpu_smoke, template_collection  # noqa: E402
from agent_scheduler.measurement.templates import make_task  # noqa: E402


def digest(data):
    return hashlib.sha256(data).hexdigest()


def fingerprint():
    files = [
        Path(__file__),
        ROOT / "uv.lock",
        *sorted((ROOT / "src/agent_scheduler").rglob("*.py")),
    ]
    return {str(f.relative_to(ROOT)): digest(f.read_bytes()) for f in files}


def save(path, obj):
    with path.open("x") as stream:
        json.dump(obj, stream, indent=2, allow_nan=False)
        stream.write("\n")


def read(path):
    return json.loads(path.read_text())


def plan(args):
    args.output.mkdir(parents=True, exist_ok=False)
    runs, traces = [], {}
    for i, seed in enumerate([61831, 72467]):
        rng = random.Random(seed)
        names = ["T1", "T2", "T3", "T4"] * 2
        rng.shuffle(names)
        tasks = [
            make_task(name, j, rng.getrandbits(32), 0, 512, 1, 128 * 1024**2)
            for j, name in enumerate(names)
        ]
        for task in tasks:
            for call in task["calls"]:
                if call["kind"] == "gpu":
                    call["input_tokens"] = max(32, call["input_tokens"])
        traces[str(seed)] = tasks
        conditions = ["isolated1", "mixed1", "mixed3", "isolated3"]
        for mode in reversed(conditions) if i else conditions:
            runs.append(
                dict(
                    id=f"{seed}-{mode}", seed=seed, mode=mode, slots=3 if mode.endswith("3") else 1
                )
            )
    options = {
        k: getattr(args, k)
        for k in ("vllm", "model", "expected_boot", "gpu_uuid", "port", "cuda_home")
    }
    save(
        args.output / "plan.json",
        dict(
            runs=runs,
            traces=traces,
            options=options,
            entry_max_c=60,
            cooldown_timeout_s=180,
            source=fingerprint(),
            temperature_stop_c=90,
            max_num_seqs=1,
            warmup_requests=1,
            validity="passed_checks AND owned_workload_complete AND complete planned workload",
            stop="Stop on invalid, interrupted or skipped cell. Preserve all outputs.",
        ),
    )


async def run(args):
    plan_path = args.output / "plan.json"
    p = read(plan_path)
    if fingerprint() != p["source"]:
        raise ValueError("source differs from frozen plan")
    entry = next(row for row in p["runs"] if row["id"] == args.run_id)
    tasks = p["traces"][str(entry["seed"])]
    output = args.output / args.run_id
    if output.exists() or (args.output / (args.run_id + "-skipped.json")).exists():
        raise FileExistsError(args.run_id)
    cooldown = []
    deadline = time.monotonic() + p["cooldown_timeout_s"]
    while True:
        sample = await asyncio.to_thread(owned_gpu_smoke.gpu_status, p["options"]["gpu_uuid"])
        cooldown.append(sample)
        if time.monotonic() <= deadline and sample["temperature_c"] <= p["entry_max_c"]:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            save(
                args.output / (args.run_id + "-skipped.json"),
                dict(reason="cooldown_timeout", samples=cooldown),
            )
            raise SystemExit("skipped after cooldown timeout; stop matrix")
        await asyncio.sleep(min(5, remaining))
    save(args.output / (args.run_id + "-entry.json"), cooldown)
    batches = []

    async def workload(collector, clock, gpu_call, stopped, ledger):
        groups = [[task] for task in tasks] if entry["mode"].startswith("isolated") else [tasks]
        for group in groups:
            result = await template_collection.execute(
                group, collector, clock, gpu_call, stopped, ledger
            )
            batches.append(result)
            if not result["complete"] or stopped.is_set():
                return False
        return True

    opts = dict(p["options"])
    for k in ("vllm", "model", "cuda_home"):
        if opts[k]:
            opts[k] = Path(opts[k])
    calls = [dict(row, task_id=t["task_id"], attempt_id=0) for t in tasks for row in t["calls"]]
    result = await owned_gpu_smoke.run(
        output,
        workload=workload,
        manifest_calls=calls,
        scope="controlled_complex_T1_T4_v1",
        workload_tasks=True,
        warmup_requests=1,
        request_tracing=True,
        initial_gpu_max_inflight=entry["slots"],
        gpu_max_inflight_ceiling=3,
        temperature_stop_c=p["temperature_stop_c"],
        manifest_metadata=dict(
            tasks=tasks,
            matrix_cell=entry,
            workload_version="step13-synthetic-static-T1-T4-v1-context512-promptmin32",
            logical_trace_id=digest(json.dumps(tasks, sort_keys=True).encode()),
            plan_sha256=digest(plan_path.read_bytes()),
        ),
        **opts,
    )
    save(output / "batches.json", batches)
    ok = (
        result["status"] == "passed_checks"
        and result["owned_workload_complete"]
        and all(b["complete"] for b in batches)
        and sum(len(b["calls"]) for b in batches) == len(calls)
    )
    if not ok:
        raise SystemExit("invalid run; stop matrix")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    prep = sub.add_parser("plan")
    for flag in ("vllm", "model", "expected-boot", "gpu-uuid"):
        prep.add_argument("--" + flag, required=True)
    prep.add_argument("--cuda-home")
    prep.add_argument("--port", type=int, default=18081)
    launch = sub.add_parser("run")
    launch.add_argument("run_id")
    for command in [prep, launch]:
        command.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.cmd == "plan":
        plan(args)
    else:
        asyncio.run(run(args))


if __name__ == "__main__":
    main()
