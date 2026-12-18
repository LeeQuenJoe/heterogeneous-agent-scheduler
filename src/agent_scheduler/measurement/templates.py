"""Seeded T1–T4 task declarations."""

import random
from typing import Any


def make_task(
    template: str, index: int, seed: int, arrival_ms: int, context: int, cores: int, memory: int
) -> dict[str, Any]:
    rng = random.Random(seed)
    task_id = f"t{index}"
    rows: list[dict[str, Any]] = []

    def add(kind: str, deps: list[str], **fields: Any) -> str:
        key = f"{task_id}.{len(rows)}"
        rows.append(dict(call_id=key, step_id=f"s{len(rows)}", kind=kind, deps=deps, **fields))
        return key

    def gpu(deps: list[str], fraction: float, output: int) -> str:
        length = max(1, int(context * fraction))
        output = max(1, min(output, context - length))
        return add("gpu", deps, input_tokens=length, output_tokens=output)

    def cpu(deps: list[str], ms: int, work: str) -> str:
        return add("cpu", deps, cpu_ms=ms, cores=1, mem_bytes=memory, cpu_work=work)

    if template == "T1":
        gpu([], 0.025, 16)
    elif template == "T2":
        prev: list[str] = []
        for i in range(rng.randint(2, 5)):
            g = gpu(prev, 0.04 * (i + 1), 24)
            prev = [add("io", [g], io_ms=rng.randint(15, 100))]
        gpu(prev, 0.25, 24)
    elif template == "T3":
        prev = []
        for i in range(rng.randint(1, 3)):
            g = gpu(prev, 0.07 + 0.03 * i, 32)
            prev = [cpu([g], 100, "compile_test")]
        gpu(prev, 0.15, 24)
    elif template == "T4":
        parse = cpu([], 60, "parse")
        pieces = [gpu([parse], 0.35, 32) for _ in range(rng.randint(2, 4))]
        gpu(pieces, 0.2, 48)
    else:
        raise ValueError("unknown template")
    return dict(
        task_id=task_id,
        template=template,
        seed=seed,
        arrival_offset_ms=arrival_ms,
        demand_provenance="proposed",
        calls=rows,
    )


def trace(
    seed: int, count: int, tasks_per_s: float, context: int, cpu_memory: int
) -> list[dict[str, Any]]:
    if count < 1 or tasks_per_s <= 0 or context < 16 or cpu_memory < 1:
        raise ValueError("invalid trace bounds")
    rng = random.Random(seed)
    arrival = 0.0
    result = []
    for i in range(count):
        arrival += rng.expovariate(tasks_per_s)
        result.append(
            make_task(
                rng.choice(("T1", "T2", "T3", "T4")),
                i,
                rng.getrandbits(32),
                round(arrival * 1000),
                context,
                1,
                cpu_memory,
            )
        )
    return result
