"""Fixed-endpoint, single-flight /metrics client for one owned service (POSIX)."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .preflight import _NoRedirect

MAX_BODY = 1 << 20
Row = dict[str, Any]


def _serve(fd: int, port: int, instance: str, generation: str) -> None:
    # Only the parent can submit work. There is no network control listener.
    url = f"http://127.0.0.1:{port}/metrics"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    with socket.socket(fileno=fd) as sock, sock.makefile("rb") as commands:
        for line in commands:
            seq, timeout = json.loads(line)
            request = urllib.request.Request(url, headers={"Content-Type": "application/json"})
            try:
                response = opener.open(request, timeout=timeout)
            except urllib.error.HTTPError as exc:
                response = exc
            with response:
                raw = response.read(MAX_BODY + 1)
                result = dict(
                    instance_id=instance,
                    generation=generation,
                    seq=seq,
                    status=response.status,
                    body_base64=base64.b64encode(raw).decode(),
                    error="oversize_response" if len(raw) > MAX_BODY else None,
                )
            try:
                sock.sendall(json.dumps(result).encode() + b"\n")
            except (BrokenPipeError, ConnectionResetError):
                return  # The supervisor abandoned this in-flight reply.


class MetricsClient:
    """Reap only our worker. Never restart or switch transport within a failed run."""

    def __init__(
        self,
        port: int,
        instance: str,
        stopped: asyncio.Event,
        owns: Callable[[], bool],
        *,
        persistent: bool,
        timeout: float = 2.0,
    ):
        self.port, self.instance, self.stopped, self.owns = port, instance, stopped, owns
        self.persistent, self.timeout = persistent, timeout
        self.process: subprocess.Popen[bytes] | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.reader: asyncio.StreamReader | None = None
        self.generation = ""
        self.seq = 0
        self.busy = False
        self.closed = False
        self.reaped_cpu_s = 0.0
        self.exits: list[Row] = []

    def cpu_s(self) -> float | None:
        # Only include the live metrics PID. wait4 supplies final user + system CPU.
        if self.process is None:
            return self.reaped_cpu_s
        try:
            fields = Path(f"/proc/{self.process.pid}/stat").read_text().rsplit(")", 1)[1].split()
            return self.reaped_cpu_s + (int(fields[11]) + int(fields[12])) / os.sysconf(
                "SC_CLK_TCK"
            )
        except (OSError, ValueError, IndexError):
            return None

    async def _start(self) -> None:
        parent, child = socket.socketpair()
        self.generation = uuid.uuid4().hex
        try:
            with child:
                self.process = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        __name__,
                        str(child.fileno()),
                        str(self.port),
                        self.instance,
                        self.generation,
                    ],
                    pass_fds=(child.fileno(),),
                    stdin=subprocess.DEVNULL,
                )
            self.reader, self.writer = await asyncio.open_connection(
                sock=parent, limit=2 * MAX_BODY
            )
        except BaseException:
            parent.close()
            raise

    def check(self) -> None:
        if self.stopped.is_set() or self.closed or not self.owns():
            self.stopped.set()
            raise RuntimeError("metrics_instance_or_stop")
        if self.reader is not None and self.reader.at_eof():
            self.stopped.set()
            raise RuntimeError("metrics_worker_exited")

    async def _request(self) -> Row:
        if self.process is None:
            await self._start()
        assert self.writer and self.reader and self.process
        self.writer.write(json.dumps([self.seq, self.timeout]).encode() + b"\n")
        await self.writer.drain()
        raw = await self.reader.readline()
        if not raw:
            raise RuntimeError("metrics_worker_exited")
        row: Row = json.loads(raw)
        if (row["instance_id"], row["generation"], row["seq"]) != (
            self.instance,
            self.generation,
            self.seq,
        ):
            raise RuntimeError("metrics_stale_reply")
        return dict(row, worker_pid=self.process.pid)

    async def read(self) -> Row:
        if self.busy:
            raise RuntimeError("metrics_already_inflight")
        self.busy = True
        start = time.monotonic_ns()
        self.seq += 1
        try:
            self.check()
            reply = asyncio.create_task(self._request())
            stop = asyncio.create_task(self.stopped.wait())
            try:
                await asyncio.wait(
                    (reply, stop), timeout=self.timeout, return_when=asyncio.FIRST_COMPLETED
                )
                if self.stopped.is_set():
                    raise RuntimeError("metrics_stopped")
                if not reply.done():
                    raise TimeoutError("metrics_deadline")
                row = reply.result()
            finally:
                stop.cancel()
                reply.cancel()
                await asyncio.gather(reply, stop, return_exceptions=True)
            if not self.persistent:
                await self._reap()
            self.check()
            end = time.monotonic_ns()
            if end - start >= self.timeout * 1e9:
                raise TimeoutError("metrics_deadline")
            return dict(
                row, sent_ns=start, received_ns=end, url=f"http://127.0.0.1:{self.port}/metrics"
            )
        except BaseException:
            self.stopped.set()
            await self.close()
            raise
        finally:
            self.busy = False

    async def _reap(self) -> None:
        proc = self.process
        if proc is None:
            return
        if self.writer is not None:
            self.writer.close()
        self.writer = self.reader = None
        # No poll()/wait() before wait4: they would consume this PID's CPU receipt.
        for stage in ("eof", "terminate", "kill"):
            if stage == "terminate":
                os.kill(proc.pid, signal.SIGTERM)
            elif stage == "kill":
                os.kill(proc.pid, signal.SIGKILL)
            deadline = time.monotonic() + (
                (0.05 if self.closed else 0.3) if stage == "eof" else 0.5
            )
            while True:
                pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
                if pid:
                    proc.returncode = os.waitstatus_to_exitcode(status)
                    self.process = None
                    cpu = usage.ru_utime + usage.ru_stime
                    self.reaped_cpu_s += cpu
                    self.exits.append(
                        dict(
                            pid=pid,
                            stage=stage,
                            code=proc.returncode,
                            cpu_s=cpu,
                            generation=self.generation,
                        )
                    )
                    if proc.returncode != 0 and not self.stopped.is_set():
                        raise RuntimeError("metrics_abnormal_exit")
                    return
                if time.monotonic() >= deadline:
                    break
                await asyncio.sleep(0.003)
        raise RuntimeError("metrics_worker_cleanup_failed")

    async def close(self) -> None:
        self.closed = True
        await self._reap()


if __name__ == "__main__":
    _serve(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4])
