"""Compare metrics readers with an identical captured body. No GPU or inference."""

import argparse
import asyncio
import base64
import hashlib
import json
import statistics
import time
from pathlib import Path

from agent_scheduler.measurement.metrics_worker import MetricsClient
from agent_scheduler.measurement.owned_gpu_metrics import engine_metrics
from agent_scheduler.measurement.sampling import SamplingStats


async def run(fixture, output):
    body = base64.b64decode(json.loads(fixture.read_text())["body_base64"], validate=True)
    expected = engine_metrics(body.decode())
    if None in expected.values():
        raise ValueError("fixture missing gauges")

    async def handle(r, w):
        try:
            await r.readuntil(b"\r\n\r\n")
            w.write(f"HTTP/1.0 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
            await w.drain()
        finally:
            w.close()

    output.mkdir(exist_ok=False)
    rows = []
    async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        for i, mode in enumerate(["oneshot", "persistent", "persistent", "oneshot"]):
            stop = asyncio.Event()
            stats = SamplingStats()
            c = MetricsClient(port, "fixture", stop, lambda: True, persistent=mode == "persistent")
            stats.client = c
            times = []

            async def read():
                res = await c.read()
                content = base64.b64decode(res["body_base64"])
                if (
                    res["status"] != 200
                    or res["error"]
                    or content != body
                    or engine_metrics(content.decode()) != expected
                ):
                    raise ValueError("response mismatch")
                times.append((res["received_ns"] - res["sent_ns"]) / 1e6)
                if len(times) == 13:
                    stop.set()
                return dict(sample={"valid": True}, event_id=str(res["seq"]))

            started = time.process_time()
            try:
                await read()
                await stats.drive(read, stop)
            finally:
                await c.close()
            row = dict(
                mode=mode,
                worker_cpu_ms=c.reaped_cpu_s * 1000,
                parent_including_server_ms=(time.process_time() - started) * 1000,
                median_ms=statistics.median(times[1:]),
                first_ms=times[0],
                skipped=sum(t["status"] == "skipped" for t in stats.ticks),
                launches=len(c.exits),
            )
            print(row, flush=True)
            rows.append(row)
            (output / f"arm-{i}.json").write_text(json.dumps(stats.report(), indent=2))
    (output / "summary.json").write_text(
        json.dumps(
            dict(
                scope="loopback: 1 cold + 12 scheduled requests, CPU includes startup and teardown",
                bytes=len(body),
                sha256=hashlib.sha256(body).hexdigest(),
                arms=rows,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    asyncio.run(run(args.fixture, args.output))
