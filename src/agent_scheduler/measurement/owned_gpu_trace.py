"""Bounded loopback OTLP/HTTP receiver for the single owned smoke request."""

from __future__ import annotations

import asyncio
import importlib
import json
import math
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any


class TraceReceiver:
    def __init__(self, output: Path):
        self.output = output
        self.trace_id = secrets.token_hex(16)
        self.traceparent = f"00-{self.trace_id}-{secrets.token_hex(8)}-01"
        self.path = f"/{secrets.token_hex(16)}/v1/traces"
        self.server: asyncio.Server | None = None
        self.count = 0
        self.handlers: set[asyncio.Task[Any]] = set()

    def new_parent(self) -> str:
        return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"

    async def summary(self, python: Path, parent: str) -> dict[str, Any]:
        raw = await asyncio.to_thread(
            subprocess.check_output,
            [str(python), __file__, str(self.output), parent],
            text=True,
            timeout=10,
        )
        result: dict[str, Any] = json.loads(raw)
        return result

    async def start(self) -> str:
        self.server = await asyncio.start_server(self.receive, "127.0.0.1", 0, limit=8192)
        port = self.server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}{self.path}"

    async def receive(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.handlers.add(task)
        try:
            async with asyncio.timeout(2):
                headers = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
                method, path, _ = headers[0].split()
                fields = dict(line.lower().split(":", 1) for line in headers[1:] if line)
                size = int(fields.get("content-length", "-1"))
                if method != "POST" or path != self.path or not 0 <= size <= 1_048_576:
                    return
                if self.count >= 512:
                    return
                self.count += 1
                dest = self.output / f"otlp-{self.count:03}.pb"
                dest.write_bytes(await reader.readexactly(size))
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()
        except (
            TimeoutError,
            ValueError,
            OSError,
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
        ):
            pass
        finally:
            writer.close()
            self.handlers.discard(task)

    async def close(self, python: Path) -> None:
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        if self.handlers:
            await asyncio.gather(*self.handlers, return_exceptions=True)
        result = empty_summary(self.trace_id)
        try:
            raw = await asyncio.to_thread(
                subprocess.check_output,
                [str(python), __file__, str(self.output), self.traceparent],
                text=True,
                timeout=10,
            )
            result = json.loads(raw)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            result["error"] = str(exc)
        (self.output / "request-trace.json").write_text(json.dumps(result, indent=2) + "\n")


def empty_summary(trace_id: str) -> dict[str, Any]:
    return dict(
        trace_id=trace_id,
        matched_spans=0,
        raw_file=None,
        request_id=None,
        queue_s=None,
        prefill_s=None,
        decode_s=None,
    )


def summarize(output: Path, traceparent: str) -> dict[str, Any]:
    # Execute with the serving environment's optional protobuf bindings.
    ExportTraceServiceRequest = importlib.import_module(
        "opentelemetry.proto.collector.trace.v1.trace_service_pb2"
    ).ExportTraceServiceRequest

    _, trace_id, parent_id, _ = traceparent.split("-")
    result = empty_summary(trace_id)
    matches = []
    for path in sorted(output.glob("otlp-*.pb")):
        batch = ExportTraceServiceRequest.FromString(path.read_bytes())
        for resource in batch.resource_spans:
            for scope in resource.scope_spans:
                for span in scope.spans:
                    if (
                        span.name == "llm_request"
                        and span.trace_id.hex() == trace_id
                        and span.parent_span_id.hex() == parent_id
                    ):
                        matches.append((path, span))
    result["matched_spans"] = len(matches)
    if len(matches) == 1:
        path, span = matches[0]
        fields = {a.key: getattr(a.value, a.value.WhichOneof("value")) for a in span.attributes}
        result.update(raw_file=path.name, request_id=fields.get("gen_ai.request.id"))
        for key, attr in (
            ("queue_s", "time_in_queue"),
            ("prefill_s", "time_in_model_prefill"),
            ("decode_s", "time_in_model_decode"),
        ):
            value = fields.get("gen_ai.latency." + attr)
            if (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
                and value >= 0
            ):
                result[key] = value
    return result


if __name__ == "__main__":
    print(json.dumps(summarize(Path(sys.argv[1]), sys.argv[2])))
