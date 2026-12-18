"""Loopback-only HTTP view of a live, atomically published scheduler snapshot."""

import argparse
import json
import math
import os
import secrets
import socket
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def serve(
    source: Path, port: int = 18760, stale_after: float = 3, *, enable_controls: bool = False
) -> ThreadingHTTPServer:
    """Bind and return a server. The caller owns serve_forever/shutdown/server_close."""
    source = Path(source)
    if not source.is_absolute():
        raise ValueError("source must be an absolute path")
    if not math.isfinite(stale_after) or stale_after <= 0:
        raise ValueError("stale_after must be finite and positive")
    page = Path(__file__).with_name("dashboard.html").read_bytes()

    token = secrets.token_hex(32) if enable_controls else None

    class Handler(BaseHTTPRequestHandler):
        server: ThreadingHTTPServer

        def reply(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def valid_host(self) -> bool:
            hosts = self.headers.get_all("Host", [])
            port = self.server.server_port
            return hosts in ([f"127.0.0.1:{port}"], [f"localhost:{port}"])

        def do_GET(self) -> None:
            if not self.valid_host():
                return self.reply(403, b"Invalid Host", "text/plain")
            if self.path == "/":
                return self.reply(200, page, "text/html; charset=utf-8")
            if self.path != "/api/state":
                return self.reply(404, b"Unknown route", "text/plain")
            try:
                with source.open("rb") as stream:
                    snapshot = json.load(stream)
                    modified = os.fstat(stream.fileno()).st_mtime_ns
                if not isinstance(snapshot, dict) or snapshot.get("schema_version") != "1.0":
                    raise ValueError("unsupported snapshot schema")
                age_ms = (time.time_ns() - modified) / 1e6
                status = "live" if 0 <= age_ms <= stale_after * 1000 else "stale"
                result = dict(status=status, age_ms=age_ms, snapshot=snapshot, control_token=token)
                body = json.dumps(result, allow_nan=False).encode()
            except (OSError, ValueError, RecursionError) as exc:
                body = json.dumps(dict(status="unavailable", error=type(exc).__name__)).encode()
            self.reply(200, body, "application/json")

        do_HEAD = do_GET

        def reject_write(self) -> None:
            self.reply(405, b"Read only", "text/plain")

        def do_POST(self) -> None:
            if token is None:
                return self.reject_write()
            if self.path != "/api/max-inflight":
                return self.reply(404, b"Unknown route", "text/plain")
            origins = self.headers.get_all("Origin", [])
            if (
                not self.valid_host()
                or origins != [f"http://{self.headers['Host']}"]
                or self.headers.get_all("X-Control-Token", []) != [token]
            ):
                return self.reply(403, b"Forbidden", "text/plain")
            if self.headers.get_content_type() != "application/json":
                return self.reply(415, b"Expected JSON", "text/plain")
            try:
                lengths = self.headers.get_all("Content-Length", [])
                if self.headers.get("Transfer-Encoding") or len(lengths) != 1:
                    raise ValueError
                size = int(lengths[0])
                if not 0 < size <= 3072:
                    raise ValueError
                request = json.loads(self.rfile.read(size))
                if not isinstance(request, dict) or set(request) != {
                    "expected_version",
                    "value",
                    "request_id",
                    "run_id",
                }:
                    raise ValueError
                for key in ("run_id", "request_id"):
                    if not isinstance(request[key], str) or not request[key].strip():
                        raise ValueError
                for key, minimum in (("expected_version", 0), ("value", 1)):
                    if type(request[key]) is not int or request[key] < minimum:
                        raise ValueError
                request["knob"] = "gpu.max_inflight"
                wire = json.dumps(request, separators=(",", ":")).encode() + b"\n"
                if len(wire) > 4096:
                    raise ValueError
            except (ValueError, RecursionError):
                return self.reply(400, b"Invalid control request", "text/plain")
            try:
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout(2)
                    client.connect(str(source.parent / "control.sock"))
                    client.sendall(wire)
                    with client.makefile("rb") as stream:
                        body = stream.readline(8193)
                if len(body) > 8192 or not body.endswith(b"\n"):
                    raise ValueError
                receipt = json.loads(body)
                if not isinstance(receipt, dict) or receipt.get("status") not in (
                    "effective",
                    "no_change",
                    "rejected",
                ):
                    raise ValueError
            except (ValueError, OSError, RecursionError):
                return self.reply(503, b"Control endpoint unavailable", "text/plain")
            self.reply(409 if receipt["status"] == "rejected" else 200, body, "application/json")

        do_PUT = do_PATCH = do_DELETE = do_OPTIONS = reject_write

        def log_message(self, format: str, *args: object) -> None:
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18760)
    parser.add_argument("--stale-after", type=float, default=3)
    parser.add_argument("--enable-controls", action="store_true", help="allow GPU limit updates")
    args = parser.parse_args(argv)
    with serve(
        args.source, args.port, args.stale_after, enable_controls=args.enable_controls
    ) as server:
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
