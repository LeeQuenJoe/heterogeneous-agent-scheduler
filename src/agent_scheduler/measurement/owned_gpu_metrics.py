"""Read the three single-engine scheduler gauges used by owned smoke admissions."""

from __future__ import annotations

import math
import re

NAMES = {
    "vllm:num_requests_running": "running",
    "vllm:num_requests_waiting": "waiting",
    "vllm:kv_cache_usage_perc": "kv_usage_fraction",
}


def engine_metrics(raw: str) -> dict[str, float | None]:
    found: dict[str, list[float | None]] = {name: [] for name in NAMES.values()}
    for line in raw.splitlines():
        match = re.fullmatch(r"(vllm:[a-z_]+)(?:\{.*\})?\s+(\S+)(?:\s+\d+)?", line)
        if not match or match[1] not in NAMES:
            continue
        name = NAMES[match[1]]
        try:
            value = float(match[2])
        except ValueError:
            found[name].append(None)
            continue
        valid = math.isfinite(value) and value >= 0
        valid = valid and (value <= 1 if name == "kv_usage_fraction" else value.is_integer())
        found[name].append(value if valid else None)
    return {name: values[0] if len(values) == 1 else None for name, values in found.items()}
