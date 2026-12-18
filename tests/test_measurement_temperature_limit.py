import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from agent_scheduler.measurement.owned_gpu_smoke import run


class TemperatureLimitTests(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_ninety_accepted_and_higher_or_nonfinite_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            options = dict(
                vllm=root / "unused",
                model=root / "model",
                expected_boot="fixture",
                gpu_uuid="fixture",
            )
            for index, value in enumerate([90.01, float("inf"), float("nan"), 0, -1]):
                target = root / str(index)
                with self.subTest(value=value), self.assertRaises(ValueError):
                    await run(target, temperature_stop_c=value, **options)
                self.assertFalse(target.exists())
            with patch(
                "agent_scheduler.measurement.owned_gpu_smoke.identity",
                side_effect=RuntimeError("accepted_before_identity"),
            ):
                with self.assertRaisesRegex(RuntimeError, "accepted_before_identity"):
                    await run(root / "accepted", temperature_stop_c=90, **options)
