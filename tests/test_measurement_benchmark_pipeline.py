import asyncio
import base64
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from agent_scheduler.measurement import benchmark_pipeline as bench


class TestPipeline(unittest.TestCase):
    def test_balanced_and_fixed_order(self):
        self.assertEqual(bench.order(), bench.order())
        self.assertEqual(bench.order().count(["on", "off"]), 6)
        self.assertEqual(bench.order().count(["off", "on"]), 6)

    def test_interval_and_strict_threshold(self):
        self.assertEqual(bench.estimate([0.01] * 12)["decision"], "threshold_not_demonstrated")
        self.assertEqual(bench.estimate([0.009] * 12)["ci95"], [0.009, 0.009])
        self.assertEqual(bench.estimate([0.009] * 12)["decision"], "passed")
        with self.assertRaises(ValueError):
            bench.estimate([0] * 11)

    def test_arm_failure_is_retained_without_replacement(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "bench"

            async def fail(*args, **kwargs):
                self.assertTrue((directory / "design.json").exists())
                raise RuntimeError("deliberate failure")

            runner = AsyncMock(side_effect=fail)
            with (
                patch.object(bench.template_collection, "run", runner),
                patch.object(bench, "socket") as port_probe,
                patch.dict("os.environ", VLLM_USE_FLASHINFER_SAMPLER="0"),
            ):
                result = asyncio.run(bench.run(directory, {}))
                self.assertEqual(result["decision"], "invalid")
                self.assertIn("deliberate failure", result["traceback"])
                port_probe.socket.return_value.__enter__.return_value.bind.assert_called_once_with(
                    ("127.0.0.1", 18200)
                )
                runner.assert_awaited_once()
                with self.assertRaises(FileExistsError):
                    asyncio.run(bench.run(directory, {}))

    def test_raw_receipts_and_cpu_io_equivalence(self):
        tasks = [
            dict(
                task_id="t",
                calls=[
                    dict(call_id="g", kind="gpu", input_tokens=2, output_tokens=3),
                    dict(call_id="c", kind="cpu", cpu_work="compile_test"),
                    dict(call_id="i", kind="io", io_ms=100),
                ],
            )
        ]
        work = dict(
            calls={
                "g": dict(status="ok"),
                "c": dict(status="ok", work_result={"assertions_passed": 3}),
                "i": dict(status="ok", io_ms=100),
            }
        )
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            bench.save(
                path / "gpu-receipts.json",
                [dict(task_id="t", call_id="g", request_file="q.json", response_file="r.json")],
            )
            bench.save(
                path / "q.json",
                dict(
                    model="alias", prompt=[16, 16], max_tokens=3, temperature=0, stream=False, n=1
                ),
            )
            body = dict(
                usage=dict(prompt_tokens=2, completion_tokens=1, total_tokens=3),
                choices=[dict(text="x", finish_reason="stop")],
            )
            raw = dict(
                status=200,
                error=None,
                body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
            )
            bench.save(path / "r.json", raw)
            bench.save(path / "warmup-response.json", raw)
            actual = bench.receipts(path, tasks, work)
            self.assertEqual(actual["calls"]["g"]["usage"]["completion_tokens"], 1)
            work["calls"]["c"]["work_result"]["assertions_passed"] = 2
            with self.assertRaisesRegex(ValueError, "CPU output"):
                bench.receipts(path, tasks, work)

    def test_all_24_arms_flow_through_public_api(self):
        tasks = [dict(task_id="t", calls=[dict(call_id="i", kind="io", io_ms=100)])]

        async def arm(directory, *, instrumentation, tasks, **options):
            self.assertTrue(options["request_tracing"])
            directory.mkdir()
            bench.save(
                directory / "manifest.json",
                dict(tasks=tasks, identity={"boot_id": "b"}, warmup_requests=1),
            )
            argv = [
                "vllm",
                "--served-model-name",
                directory.parent.name,
                "--port",
                str(options["port"]),
            ]
            settings = {
                "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/protobuf",
                "OTEL_BSP_SCHEDULE_DELAY": "100",
                "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION": "none",
            }
            if instrumentation:
                argv.extend(["--otlp-traces-endpoint", "localhost:1"])
            else:
                settings = dict.fromkeys(settings)
            bench.save(
                directory / "deployment.json",
                dict(
                    run_id=directory.parent.name,
                    deployment_key="key",
                    argv=argv,
                    child_environment=settings,
                ),
            )
            bench.save(directory / "gpu-receipts.json", [])
            body = dict(
                usage=dict(prompt_tokens=16, completion_tokens=4, total_tokens=20),
                choices=[dict(text="warm", finish_reason="stop")],
            )
            bench.save(
                directory / "warmup-response.json",
                dict(
                    status=200,
                    error=None,
                    body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
                ),
            )
            return dict(
                owned_workload_complete=True,
                status="passed_checks",
                trace_drain_ns=10 if instrumentation else 0,
                collector_close_ns=2,
                workload=dict(
                    complete=True,
                    foreground_ns=1000,
                    post_workload_flush_ns=3,
                    calls={"i": dict(status="ok", io_ms=100)},
                ),
            )

        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(bench.template_collection, "four_tasks", return_value=tasks),
            patch.object(bench.template_collection, "run", side_effect=arm) as runner,
            patch.object(bench, "socket") as port_probe,
            patch.dict("os.environ", VLLM_USE_FLASHINFER_SAMPLER="0"),
        ):
            output = Path(root) / "exp"
            summary = asyncio.run(bench.run(output, {}))
            self.assertEqual(summary["decision"], "passed")
            self.assertEqual(summary["ci95"], [0, 0])
            self.assertEqual(runner.await_count, 24)
            binds = port_probe.socket.return_value.__enter__.return_value.bind.call_args_list
            self.assertEqual(
                [entry.args[0] for entry in binds],
                [("127.0.0.1", port) for port in range(18200, 18224)],
            )
            self.assertEqual(len(list(output.glob("pair-*/measurement.json"))), 24)
