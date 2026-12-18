"""Join optional run-local evidence without guessing from nearby samples."""

import json
from pathlib import Path
from typing import Any

Row = dict[str, Any]


def _read(path: Path, run_id: str) -> Row:
    try:
        obj = json.loads(path.read_text())
    except OSError as exc:
        raise ValueError(f"unreadable:{path.name}") from exc
    if not isinstance(obj, dict) or obj.get("run_id") != run_id:
        raise ValueError(f"run_mismatch:{path.name}")
    return obj


def _bind(row: Row, field: str, value: Any) -> None:
    if row.get(field) is not None and row[field] != value:
        raise ValueError(f"conflicting_evidence:{field}")
    row[field] = value


def apply_evidence(tables: dict[str, list[Row]], manifest: Row, directory: Path | None) -> None:
    run = tables["runs"][0]
    cell = manifest.get("matrix_cell")
    if isinstance(cell, dict) and cell.get("seed") is not None:
        if type(cell["seed"]) is not int:
            raise ValueError("invalid_matrix_seed")
        _bind(run, "seed", cell["seed"])
    if directory is None:
        return
    deployment = directory / "deployment.json"
    hardware = directory / "hardware-execution-records.json"

    def source(path: Path) -> Row:
        return {**run["provenance"][0], "file": path.name}

    if deployment.exists():
        d = _read(deployment, run["run_id"])
        for field, expected in (
            ("boot_id", run.get("boot_id")),
            ("gpu_uuid", manifest.get("gpu_uuid")),
        ):
            if expected and d.get(field) != expected:
                raise ValueError(f"deployment_mismatch:{field}")
        if not isinstance(d.get("deployment_key"), str) or not d["deployment_key"]:
            raise ValueError("missing_deployment_key")
        _bind(run, "deployment_key", d["deployment_key"])
        run["provenance"].append(source(deployment))
    if not hardware.exists():
        return
    h = _read(hardware, run["run_id"])
    clock = run.get("clock_id")
    if not clock or h.get("clock_id") != clock:
        raise ValueError("hardware_clock_mismatch")
    catalog = h.get("catalog")
    if not isinstance(catalog, dict) or not isinstance(h.get("records"), list):
        raise ValueError("invalid_hardware_records")
    pools, states = catalog.get("pools"), catalog.get("states")
    if not isinstance(pools, dict) or not isinstance(states, dict):
        raise ValueError("invalid_hardware_catalog")
    index = {(c["task_id"], c["call_id"], c["attempt_id"]): c for c in tables["calls"]}
    if len(index) != len(tables["calls"]):
        raise ValueError("ambiguous_call")
    seen = set()
    for rec in h["records"]:
        if not isinstance(rec, dict) or type(rec.get("attempt_id")) not in (int, str):
            raise ValueError("invalid_hardware_attempt")
        key = rec.get("task_id"), rec.get("op_id"), rec["attempt_id"]
        if key in seen or key not in index:
            raise ValueError("duplicate_or_unmatched_hardware_attempt")
        seen.add(key)
        row = index[key]
        pool, instance = rec.get("pool_id"), rec.get("instance_id")
        if not all(isinstance(v, str) and v for v in (pool, instance)):
            raise ValueError("invalid_hardware_identity")
        info, state = pools.get(pool), states.get(pool)
        if not isinstance(info, dict) or not isinstance(state, dict):
            raise ValueError("invalid_pool")
        if (
            rec.get("clock_id") != clock
            or info.get("pool_id") != pool
            or state.get("pool_id") != pool
            or state.get("instance_id") != instance
            or row["kind"] not in ("cpu", "gpu")
            or info.get("kind") != ("llm" if row["kind"] == "gpu" else "cpu")
        ):
            raise ValueError("hardware_binding_mismatch")
        if row["kind"] == "gpu":
            if run.get("deployment_key") and state.get("deployment_key") != run["deployment_key"]:
                raise ValueError("hardware_deployment_mismatch")
            if manifest.get("gpu_uuid") and manifest["gpu_uuid"] not in info.get("device_ids", []):
                raise ValueError("hardware_device_mismatch")
        _bind(row, "pool_id", pool)
        _bind(row, "instance_id", instance)
        row["provenance"].append(source(hardware))
