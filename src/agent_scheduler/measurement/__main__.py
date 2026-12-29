"""Collect simulated or Linux host evidence and validate run directories."""

import argparse
import asyncio
import json
from pathlib import Path

from . import (
    benchmark_collector,
    benchmark_pipeline,
    cpu_runtime,
    joint_runner,
    owned_gpu_smoke,
    preflight,
    resource_probe,
    simulate,
    template_collection,
)
from .projection import project_run
from .validate_run import validate_run


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    sim = commands.add_parser("simulate", help="Generate explicitly simulated lifecycle evidence")
    sim.add_argument("output", type=Path)
    sim.add_argument("--unknown", action="store_true")
    probe = commands.add_parser("probe", help="Read Linux host CPU/memory only")
    probe.add_argument("output", type=Path)
    probe.add_argument("--count", type=int, default=10)
    probe.add_argument("--interval", type=float, default=0.2)
    validate = commands.add_parser("validate", help="Check a saved run within reported scope")
    validate.add_argument("directory", type=Path)
    replay = commands.add_parser("replay", help="Export observed causal timeline and Perfetto JSON")
    replay.add_argument("directory", type=Path)
    replay.add_argument("output", type=Path)
    project = commands.add_parser("project", help="Export seven validated JSONL tables")
    project.add_argument("directory", type=Path)
    project.add_argument("output", type=Path)
    check = commands.add_parser(
        "preflight", help="Read deployment facts without starting a service"
    )
    check.add_argument("output", type=Path)
    check.add_argument("--base-url", default="http://127.0.0.1:8000")
    check.add_argument("--expected-boot-id", required=True)
    check.add_argument("--expected-gpu-uuid", required=True)
    check.add_argument("--expected-model", required=True)
    check.add_argument("--engine-config", type=Path, help="Declared restart config JSON object")
    check.add_argument("--timeout", type=float, default=2.0)
    check.add_argument("--max-response-bytes", type=int, default=65536)
    gpu = commands.add_parser(
        "gpu-smoke",
        aliases=["joint-smoke", "templates", "pipeline-overhead"],
        help="Launch one owned vLLM and one synthetic request",
    )
    gpu.add_argument("output", type=Path)
    gpu.add_argument("--request-tracing", action="store_true")
    gpu.add_argument("--no-instrumentation", action="store_true")
    cpu = commands.add_parser("cpu-smoke", help="Run an owned cgroup CPU attempt")
    cpu.add_argument("output", type=Path)
    cpu.add_argument("--mode", choices=["ok", "error", "cancel", "freeze"], default="ok")
    overhead = commands.add_parser("collector-overhead", help="Paired CPU collector microbenchmark")
    overhead.add_argument("output", type=Path)
    gpu.add_argument("--vllm", type=Path, required=True)
    gpu.add_argument("--model", type=Path, required=True)
    gpu.add_argument(
        "--cuda-home", type=Path, help="Existing toolkit root for the owned child only"
    )
    gpu.add_argument("--expected-boot-id", required=True)
    gpu.add_argument("--gpu-uuid", required=True)
    gpu.add_argument("--port", type=int, default=18081)
    gpu.add_argument("--startup-timeout", type=float, default=180)
    gpu.add_argument("--request-timeout", type=float, default=30)
    gpu.add_argument("--temperature-stop-c", type=float, default=90)
    gpu.add_argument("--enable-controls", action="store_true")
    gpu.add_argument("--initial-gpu-max-inflight", type=int, default=1)
    gpu.add_argument("--gpu-max-inflight-ceiling", type=int, default=4)
    gpu.add_argument(
        "--metrics-mode",
        choices=("legacy", "oneshot", "persistent"),
        default="legacy",
        help="OBS-01 transport for instrumented templates only",
    )
    args = parser.parse_args()
    if getattr(args, "metrics_mode", "legacy") != "legacy" and (
        args.command != "templates" or args.no_instrumentation
    ):
        parser.error("metrics-mode requires instrumented templates")
    if args.command == "pipeline-overhead" and (
        args.enable_controls
        or args.initial_gpu_max_inflight != 1
        or args.gpu_max_inflight_ceiling != 4
    ):
        parser.error("runtime controls are not part of the frozen overhead design")
    try:
        if args.command == "cpu-smoke":
            result = asyncio.run(cpu_runtime.run(args.output, mode=args.mode))
        elif args.command == "collector-overhead":
            result = asyncio.run(benchmark_collector.run(args.output))
        elif args.command == "pipeline-overhead":
            result = asyncio.run(
                benchmark_pipeline.run(
                    args.output,
                    {
                        "vllm": args.vllm,
                        "model": args.model,
                        "expected_boot": args.expected_boot_id,
                        "gpu_uuid": args.gpu_uuid,
                        "port": args.port,
                        "startup_timeout": args.startup_timeout,
                        "request_timeout": args.request_timeout,
                        "cuda_home": args.cuda_home,
                        "temperature_stop_c": args.temperature_stop_c,
                    },
                )
            )
        elif args.command == "templates":
            result = asyncio.run(
                template_collection.run(
                    args.output,
                    vllm=args.vllm,
                    model=args.model,
                    expected_boot=args.expected_boot_id,
                    gpu_uuid=args.gpu_uuid,
                    port=args.port,
                    startup_timeout=args.startup_timeout,
                    request_timeout=args.request_timeout,
                    cuda_home=args.cuda_home,
                    temperature_stop_c=args.temperature_stop_c,
                    enable_controls=args.enable_controls,
                    initial_gpu_max_inflight=args.initial_gpu_max_inflight,
                    gpu_max_inflight_ceiling=args.gpu_max_inflight_ceiling,
                    instrumentation=not args.no_instrumentation,
                    metrics_mode=args.metrics_mode,
                    request_tracing=args.request_tracing,
                )
            )
        elif args.command in ("gpu-smoke", "joint-smoke"):
            runner = joint_runner.run if args.command == "joint-smoke" else owned_gpu_smoke.run
            result = asyncio.run(
                runner(
                    args.output,
                    vllm=args.vllm,
                    model=args.model,
                    expected_boot=args.expected_boot_id,
                    gpu_uuid=args.gpu_uuid,
                    port=args.port,
                    startup_timeout=args.startup_timeout,
                    request_timeout=args.request_timeout,
                    cuda_home=args.cuda_home,
                    temperature_stop_c=args.temperature_stop_c,
                    enable_controls=args.enable_controls,
                    initial_gpu_max_inflight=args.initial_gpu_max_inflight,
                    gpu_max_inflight_ceiling=args.gpu_max_inflight_ceiling,
                    request_tracing=args.request_tracing,
                )
            )
        elif args.command == "preflight":
            engine_config = None
            if args.engine_config is not None:
                engine_config = json.loads(args.engine_config.read_text())
            spec = preflight.make_spec(
                args.base_url,
                args.expected_boot_id,
                args.expected_gpu_uuid,
                args.expected_model,
                engine_config,
            )
            result = preflight.run(
                args.output, spec, timeout=args.timeout, max_bytes=args.max_response_bytes
            )
        elif args.command == "replay":
            from .replay import export_run

            result = {"status": "exported", **export_run(args.directory, args.output)}
        elif args.command == "project":
            tables = project_run(args.directory)
            args.output.mkdir(parents=True, exist_ok=False)
            for name, rows in tables.items():
                with (args.output / f"{name}.jsonl").open("x") as stream:
                    for row in rows:
                        stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
            result = {
                "status": "passed_checks",
                "scope": "seven_table_projection",
                "rows": {name: len(rows) for name, rows in tables.items()},
            }
        elif args.command == "validate":
            result = validate_run(args.directory)
        elif args.command == "simulate":
            asyncio.run(simulate.run(args.output, unknown=args.unknown))
            result = validate_run(args.output)
        else:
            asyncio.run(resource_probe.run(args.output, args.count, args.interval))
            result = validate_run(args.output)
    except (OSError, ValueError) as error:
        parser.exit(2, f"Measurement error: {error}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(
        0
        if result.get("status", result.get("decision"))
        in (
            "passed_checks",
            "passed_scoped_threshold",
            "passed",
            "exported",
            "completed_without_instrumentation",
        )
        else 1
    )


if __name__ == "__main__":
    main()
