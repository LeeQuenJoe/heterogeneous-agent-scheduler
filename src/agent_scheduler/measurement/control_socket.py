"""One bounded newline-delimited control request per run-owned Unix connection."""

from __future__ import annotations

import asyncio
import json
import os
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any


@asynccontextmanager
async def serve_control(
    output: Path,
    apply: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]],
) -> AsyncIterator[None]:
    path = output / "control.sock"
    tasks: set[asyncio.Task[None]] = set()
    accepting = True

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                wire = await asyncio.wait_for(reader.readuntil(b"\n"), timeout=2)
                command = json.loads(wire)
                if not isinstance(command, dict) or len(wire) > 4096:
                    raise ValueError("invalid_frame")
                if accepting:
                    receipt = await apply(command)
                else:
                    receipt = {"status": "rejected", "accepted": False, "reason": "workload_ended"}
            except (
                TimeoutError,
                ValueError,
                asyncio.IncompleteReadError,
                asyncio.LimitOverrunError,
            ):
                receipt = {"status": "rejected", "accepted": False, "reason": "invalid_frame"}
            writer.write(json.dumps(receipt, allow_nan=False).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), timeout=2)
        except (TimeoutError, ConnectionError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    def connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(handle(reader, writer))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    # Bind ourselves to avoid unlinking an existing socket, then restrict access before listen.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.bind(str(path))
        inode = path.lstat().st_ino
        try:
            os.chmod(path, 0o600)
            sock.setblocking(False)
            server = await asyncio.start_unix_server(connected, sock=sock, limit=4096)
            async with server:
                yield
        finally:
            accepting = False
            await asyncio.gather(*list(tasks), return_exceptions=True)
            if path.exists() and path.lstat().st_ino == inode:
                path.unlink()
