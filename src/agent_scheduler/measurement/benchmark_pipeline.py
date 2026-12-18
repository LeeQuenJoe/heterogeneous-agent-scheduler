"""Preregister and run the paired full-pipeline foreground overhead experiment."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import socket
import statistics
import time
import traceback
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

from . import template_collection

ORDER_SEED = 20261203
BOOTSTRAP_SEED = 184729
PAIRS = 12
DRAWS = 5000


def save(path: Path, value: Any) -> None:
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, allow_nan=False, default=str)
        stream.write("\n")


def read(path: Path) -> Any:
    return json.loads(path.read_text())


def source_fingerprints() -> dict[str, str]:
    root = Path(__file__).resolve().parent
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file() and path.suffix in {".py", ".json"}
    }


def order() -> list[list[str]]:
    rows = [["on", "off"]] * 6 + [["off", "on"]] * 6
    random.Random(ORDER_SEED).shuffle(rows)
    return rows


def estimate(ratios: list[float]) -> dict[str, Any]:
    if len(ratios) != PAIRS:
        raise ValueError("all twelve pairs are required")
    rng = random.Random(BOOTSTRAP_SEED)
    draws = sorted(statistics.median(rng.choices(ratios, k=PAIRS)) for _ in range(DRAWS))
    # Nearest-rank percentiles, 1-based rank ceil(p * 5000).
    low, high = draws[124], draws[4874]
    return dict(
        median=statistics.median(ratios),
        ci95=[low, high],
        decision="passed" if high < 0.01 else "threshold_not_demonstrated",
    )


def deployment(path: Path, on: bool, port: int) -> dict[str, Any]:
    data: dict[str, Any] = read(path)
    del data["run_id"], data["deployment_key"]
    argv = data["argv"]
    argv[argv.index("--served-model-name") + 1] = "<instance>"
    port_index = argv.index("--port") + 1
    if argv[port_index] != str(port):
        raise ValueError("effective port differs from assignment")
    argv[port_index] = "<arm-port>"
    flag = "--otlp-traces-endpoint"
    if (flag in argv) != on:
        raise ValueError("unexpected tracing configuration")
    if on:
        idx = argv.index(flag)
        del argv[idx : idx + 2]
    expected = {
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/protobuf",
        "OTEL_BSP_SCHEDULE_DELAY": "100",
        "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION": "none",
    }
    for key, value in expected.items():
        if data["child_environment"].pop(key) != (value if on else None):
            raise ValueError(f"unexpected {key} setting")
    return data


def completion(response: dict[str, Any]) -> dict[str, Any]:
    if response["error"] or response["status"] != 200:
        raise ValueError("incomplete response")
    body = json.loads(base64.b64decode(response["body_base64"], validate=True))
    (choice,) = body["choices"]
    return dict(
        usage=body["usage"],
        finish_reason=choice["finish_reason"],
        text_sha256=hashlib.sha256(choice["text"].encode()).hexdigest(),
    )


def receipts(directory: Path, tasks: list[dict[str, Any]], work: dict[str, Any]) -> dict[str, Any]:
    declared = {
        call["call_id"]: (task["task_id"], call) for task in tasks for call in task["calls"]
    }
    if declared.keys() != work["calls"].keys():
        raise ValueError("incomplete workload receipts")
    observed = {}
    for key, (_, call) in declared.items():
        outcome = work["calls"][key]
        if outcome["status"] != "ok":
            raise ValueError(f"{key} did not succeed")
        if call["kind"] == "cpu":
            expected = {
                "parse": {"pages": 1500, "scheduling_count": 36000},
                "compile_test": {"assertions_passed": 3},
            }[call["cpu_work"]]
            if outcome["work_result"] != expected:
                raise ValueError(f"{key} CPU output differs from fixture")
            observed[key] = expected
        elif call["kind"] == "io":
            if outcome["io_ms"] != call["io_ms"]:
                raise ValueError(f"{key} timer differs from declaration")
            observed[key] = {"io_ms": outcome["io_ms"]}
    for receipt in read(directory / "gpu-receipts.json"):
        key = receipt["call_id"]
        task_id, call = declared[key]
        if receipt["task_id"] != task_id or key in observed or call["kind"] != "gpu":
            raise ValueError("unexpected or duplicate GPU receipt")
        request = read(directory / receipt["request_file"])
        del request["model"]  # Engine alias is unique per startup.
        expected_request = dict(
            prompt=[16] * call["input_tokens"],
            max_tokens=call["output_tokens"],
            temperature=0,
            stream=False,
            n=1,
        )
        if request != expected_request:
            raise ValueError(f"{key} effective GPU request differs from declaration")
        observed[key] = completion(read(directory / receipt["response_file"]))
    if observed.keys() != declared.keys():
        raise ValueError("missing GPU receipt")
    return dict(calls=observed, warmup=completion(read(directory / "warmup-response.json")))


async def run(output: Path, engine_options: dict[str, Any], pairs: int = PAIRS) -> dict[str, Any]:
    if pairs != PAIRS:
        raise ValueError("preregistered design requires twelve pairs")
    if os.environ.get("VLLM_USE_FLASHINFER_SAMPLER") != "0":
        raise ValueError("launch with VLLM_USE_FLASHINFER_SAMPLER=0")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    tasks = template_collection.four_tasks()
    options = dict(engine_options, request_tracing=True)
    base_port = int(options.pop("port", 18200))
    ports = list(range(base_port, base_port + PAIRS * 2))
    if ports[0] < 1024 or ports[-1] > 65535:
        raise ValueError("benchmark needs 24 consecutive nonprivileged ports")
    assignments = order()
    sources = source_fingerprints()
    save(
        output / "design.json",
        dict(
            orders=assignments,
            ports_in_execution_order=ports,
            order_seed=ORDER_SEED,
            source_sha256=sources,
            tasks=tasks,
            engine_options=options,
            child_sampler_environment={"VLLM_USE_FLASHINFER_SAMPLER": "0"},
            temperature_stop_c=options.get("temperature_stop_c", 85),
            fresh_engine_each_arm=True,
            warmup_requests_per_arm=1,
            bootstrap_seed=BOOTSTRAP_SEED,
            estimand="median paired foreground_ns(on)/foreground_ns(off) - 1",
            interval="5000 paired bootstrap draws; nearest-rank two-sided 2.5%, 97.5% percentiles",
            pass_rule="all 12 pairs valid and upper CI strictly below 0.01",
            invalid_rule="stop at first invalid arm or pair; no replacements or retries",
            equivalence="deployment, identity, DAG, CPU outputs, timers, GPU usage and text",
            endpoint="workload start through all task terminals, before final flush",
            other_timings="runner wall, event flush, trace drain and collector close",
        ),
    )
    ratios = []
    baseline = None
    for idx, assignment in enumerate(assignments, 1):
        pair = {}
        try:
            for position, label in enumerate(assignment):
                port = ports[(idx - 1) * 2 + position]
                on = label == "on"
                arm = output / f"pair-{idx:02}-{label}"
                arm.mkdir()
                directory = arm / "run"
                if source_fingerprints() != sources:
                    raise ValueError("measurement source changed before arm")
                with socket.socket() as probe:
                    probe.bind(("127.0.0.1", port))
                start = time.monotonic_ns()
                try:
                    with (
                        (arm / "stdout.log").open("x") as out,
                        (arm / "stderr.log").open("x") as err,
                    ):
                        with redirect_stdout(out), redirect_stderr(err):
                            result = await template_collection.run(
                                directory, tasks=tasks, instrumentation=on, port=port, **options
                            )
                finally:
                    wall = time.monotonic_ns() - start
                    save(arm / "wall.json", dict(wall_ns=wall))
                save(arm / "result.json", result)
                if source_fingerprints() != sources:
                    raise ValueError("measurement source changed during arm")
                work = result["workload"]
                if (
                    not result["owned_workload_complete"]
                    or not work["complete"]
                    or (on and result.get("status") != "passed_checks")
                    or work["foreground_ns"] <= 0
                ):
                    raise ValueError(f"{arm.name} incomplete or invalid")
                manifest = read(directory / "manifest.json")
                if manifest["tasks"] != tasks or manifest["warmup_requests"] != 1:
                    raise ValueError("workload declarations changed")
                config = dict(
                    identity=manifest["identity"],
                    deployment=deployment(directory / "deployment.json", on, port),
                )
                if baseline is None:
                    baseline = config
                if config != baseline:
                    raise ValueError("identity or deployment changed")
                pair[label] = dict(
                    foreground_ns=work["foreground_ns"],
                    wall_ns=wall,
                    post_workload_flush_ns=work["post_workload_flush_ns"],
                    trace_drain_ns=result["trace_drain_ns"],
                    collector_close_ns=result["collector_close_ns"],
                    receipts=receipts(directory, tasks, work),
                )
                save(arm / "measurement.json", pair[label])
            if pair["on"]["receipts"] != pair["off"]["receipts"]:
                raise ValueError("paired response usage or output mismatch")
            ratio = pair["on"]["foreground_ns"] / pair["off"]["foreground_ns"] - 1
            ratios.append(ratio)
            save(output / f"pair-{idx:02}.json", dict(order=assignment, ratio=ratio))
        except Exception:
            summary = dict(
                decision="invalid",
                pair=idx,
                completed_ratios=ratios,
                traceback=traceback.format_exc(),
            )
            save(output / "summary.json", summary)
            return summary
    summary = dict(ratios=ratios, **estimate(ratios))
    save(output / "summary.json", summary)
    return summary
