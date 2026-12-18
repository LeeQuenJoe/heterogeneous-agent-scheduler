"""Synthetic measurement fixtures."""

import asyncio
import json
import tempfile
from pathlib import Path

from agent_scheduler.measurement.resource_probe import read_sample, run


def host_fixture():
    with tempfile.TemporaryDirectory() as tmp:
        proc = Path(tmp) / "proc"
        proc.mkdir()
        (proc / "stat").write_text("cpu 10 20 30 40 50 60 70 80 10 20\n")
        (proc / "meminfo").write_text("MemTotal: 100 kB\nMemAvailable: 20 kB\n")
        output = Path(tmp) / "output"

        def probe(clock, seq):
            return read_sample(clock, seq, proc)

        asyncio.run(
            run(
                output,
                3,
                0.001,
                probe=probe,
                ident=dict(host_id="fixture", boot_id="fixture", clock_id="fixture:monotonic"),
            )
        )
        return (
            json.loads((output / "manifest.json").read_text()),
            [json.loads(line) for line in (output / "events.jsonl").read_text().splitlines()],
        )
