import asyncio
import base64
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from agent_scheduler.measurement.collector import Collector
from agent_scheduler.measurement.owned_gpu_smoke import (
    RESOURCES,
    final_response,
    launch_gated,
    process_identity,
    record_call,
    run,
    stop_gated,
    stop_owned,
)
from agent_scheduler.measurement.resource_probe import identity


def response(finish="length", model="fixture"):
    body = dict(
        model=model,
        id="fixture-response",
        choices=[dict(text=" one", finish_reason=finish)],
        usage=dict(prompt_tokens=4, completion_tokens=8, total_tokens=12),
    )
    return dict(
        status=200,
        error=None,
        received_ns=1,
        body_base64=base64.b64encode(json.dumps(body).encode()).decode(),
    )


class CallTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, reply, fail_save=False):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            collector = await Collector(root / "events.jsonl", "fixture", "fixture-clock").start()
            ledger = {}
            with patch(
                "agent_scheduler.measurement.owned_gpu_smoke.exchange",
                AsyncMock(return_value=reply),
            ):
                if fail_save:
                    with patch(
                        "agent_scheduler.measurement.owned_gpu_smoke.save",
                        side_effect=OSError("disk failure"),
                    ):
                        with self.assertRaises(OSError):
                            await record_call(
                                collector,
                                "fixture-clock",
                                root,
                                "fixture",
                                18081,
                                asyncio.Event(),
                                1,
                                ledger,
                            )
                    result = False
                else:
                    result = await record_call(
                        collector,
                        "fixture-clock",
                        root,
                        "fixture",
                        18081,
                        asyncio.Event(),
                        1,
                        ledger,
                    )
            await collector.close()
            rows = [json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()]
            return result, ledger, rows

    async def test_known_terminal_releases_once_and_preserves_unknown_actual_end(self):
        result, ledger, rows = await self.exercise(response())
        self.assertTrue(result)
        self.assertEqual(ledger, {})
        self.assertEqual(sum(row["type"] == "end" for row in rows), 1)
        evidence = next(row for row in rows if row["type"] == "backend_end")
        release = next(row for row in rows if row["type"] == "release")
        self.assertEqual(release["caused_by_event_id"], evidence["event_id"])
        self.assertIsNone(evidence["payload"]["backend_actual_end_ns"])

    async def test_timeout_unknown_keeps_reservation(self):
        result, ledger, rows = await self.exercise(dict(error="timeout", status=None))
        self.assertFalse(result)
        self.assertEqual(ledger, {"r1": RESOURCES})
        self.assertEqual(sum(row["type"] == "end" for row in rows), 1)
        self.assertFalse(any(row["type"] == "release" for row in rows))
        self.assertEqual(rows[-1]["payload"]["status"], "unknown")

    async def test_request_file_failure_keeps_actual_reservation(self):
        result, ledger, rows = await self.exercise(response(), fail_save=True)
        self.assertFalse(result)
        self.assertEqual(ledger, {"r1": RESOURCES})
        self.assertEqual(rows[-1]["type"], "admitted")

    async def test_identity_capture_failure_closes_unreleased_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            with (
                patch(
                    "agent_scheduler.measurement.owned_gpu_smoke.gpu_status",
                    return_value={"temperature_c": 50, "driver_version": "fixture"},
                ),
                patch(
                    "agent_scheduler.measurement.owned_gpu_smoke.model_fingerprint",
                    return_value={"sha256": "fixture"},
                ),
                patch(
                    "agent_scheduler.measurement.owned_gpu_smoke.subprocess.run",
                    return_value=SimpleNamespace(stdout="fixture"),
                ),
                patch(
                    "agent_scheduler.measurement.owned_gpu_smoke.process_identity",
                    side_effect=OSError("proc unavailable"),
                ),
            ):
                root = Path(tmp) / "run"
                report = await run(
                    root,
                    vllm=Path(sys.executable),
                    model=Path(tmp),
                    expected_boot=identity()["boot_id"],
                    gpu_uuid="fixture",
                    port=port,
                )
            self.assertFalse(report["single_call_smoke_complete"])
            self.assertTrue(json.loads((root / "cleanup.json").read_text())["complete"])
            self.assertFalse((root / "request.json").exists())
            rows = [json.loads(x) for x in (root / "events.jsonl").read_text().splitlines()]
            self.assertEqual(rows[-1]["payload"]["ledger"], {})
            self.assertEqual(rows[-1]["payload"]["status"], "interrupted")


@unittest.skipUnless(Path("/proc/self/stat").exists(), "Linux ownership proof")
class OwnershipTests(unittest.TestCase):
    def test_gate_does_not_execute_before_identity_capture(self):
        with tempfile.TemporaryDirectory() as tmp, open(os.devnull, "wb") as sink:
            marker = Path(tmp) / "executed"
            child = launch_gated(
                [sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).touch()"],
                dict(os.environ),
                sink,
                sink,
            )
            result = stop_gated(child)
            self.assertTrue(result["complete"])
            self.assertFalse(marker.exists())

    def test_owned_cleanup_and_identity_mismatch(self):
        with open(os.devnull, "wb") as sink:
            child = launch_gated(
                [sys.executable, "-c", "import time; time.sleep(30)"], dict(os.environ), sink, sink
            )
            owner = dict(**process_identity(child.pid), boot_id=identity()["boot_id"])
            other = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"], stdout=sink, stderr=sink
            )
            try:
                wrong = dict(owner, start_ticks=owner["start_ticks"] + 1)
                with patch("agent_scheduler.measurement.owned_gpu_smoke.os.killpg") as kill:
                    result = stop_owned(child, wrong)
                    kill.assert_not_called()
                    self.assertFalse(result["complete"])
                child.stdin.write(b"1")
                child.stdin.flush()
                child.stdin.close()
                result = stop_owned(child, owner)
                self.assertTrue(result["complete"])
                self.assertIsNone(other.poll())
            finally:
                if child.returncode is None:
                    stop_owned(child, owner)
                other.terminate()
                other.wait(timeout=3)


class ResponseTests(unittest.TestCase):
    def test_unverified_and_over_cap_responses_refused(self):
        self.assertIsNone(final_response(response(finish=None), "fixture"))
        self.assertIsNone(final_response(response(model="other"), "fixture"))
        reply = response()
        value = json.loads(base64.b64decode(reply["body_base64"]))
        value["usage"]["completion_tokens"] = 9
        reply["body_base64"] = base64.b64encode(json.dumps(value).encode()).decode()
        self.assertIsNone(final_response(reply, "fixture"))


if __name__ == "__main__":
    unittest.main()
