"""Single-operator lab. Bind only on loopback behind SSH, with private TLS and bearer auth."""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import ssl
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .measurement.hardware_runtime import atomic_json
from .workflow.apps import APPS

PORT = 8911
FIELDS = ("vllm", "model", "cuda-home", "gpu-uuid", "expected-boot", "model-sha256", "port")
Row = dict[str, Any]


def validate(data: Row, count: int) -> None:
    if not isinstance(data, dict) or set(data) != {"app", "docs", "cpu", "gpu", "engine", "order"}:
        raise ValueError("fields")
    if not isinstance(data["app"], str) or data["app"] not in APPS:
        raise ValueError("application")
    if data["order"] not in ("fifo", "round_robin"):
        raise ValueError("policy")
    for k in ("cpu", "gpu", "engine"):
        if type(data[k]) is not int or data[k] not in (1, 2):
            raise ValueError("capacity")
    ids = data["docs"]
    if (
        not isinstance(ids, list)
        or not 1 <= len(ids) <= 8
        or any(type(i) is not int or not 0 <= i < count for i in ids)
        or len(ids) != len(set(ids))
    ):
        raise ValueError("inputs")


class Lab:
    def __init__(self, home: Path, config: Row):
        self.home = home
        self.config = config
        self.docs = [Path(s).resolve(strict=True) for s in config["documents"]]
        self.lock = threading.Lock()
        self.active: str | None = None
        self.token = secrets.token_urlsafe(32)
        self.host = config["host"] + f":{PORT}"

    def state(self) -> Row:
        with self.lock:
            runs = []
            for p in sorted(self.home.glob("run-*/state.json"), reverse=True)[:30]:
                row = json.loads(p.read_bytes())
                if row["id"] != self.active and row["phase"] in ("running", "checking", "stopping"):
                    row["phase"] = "interrupted"
                runs.append(row)
            return dict(
                apps={k: a.title for k, a in APPS.items()},
                docs=[d.name for d in self.docs],
                active=self.active,
                runs=runs,
            )

    def start(self, data: Row) -> str:
        validate(data, len(self.docs))
        with self.lock:
            if self.active:
                raise RuntimeError("busy")
            key = f"run-{time.time_ns()}"
            folder = self.home / key
            folder.mkdir(mode=0o700)
            row = dict(id=key, phase="running", start=time.time(), **data)
            atomic_json(folder / "state.json", row)
            self.active = key
            threading.Thread(target=self.execute, args=(folder, row), daemon=False).start()
            return key

    def stop(self, key: str) -> None:
        with self.lock:
            if not self.active or key != self.active:
                raise RuntimeError("inactive")
            p = self.home / key / "state.json"
            row = json.loads(p.read_bytes())
            if row["phase"] != "running":
                raise RuntimeError("not running")
            (p.parent / "STOP").touch(exist_ok=False)
            atomic_json(p, {**row, "phase": "stopping"})

    def execute(self, folder: Path, row: Row) -> None:
        run = folder / "raw"
        files = [self.docs[i] for i in row["docs"]]
        params = [
            str(files[0]),
            str(run),
            "--app",
            row["app"],
            "--stop-file",
            str(folder / "STOP"),
            "--cpu-slots",
            str(row["cpu"]),
            "--gpu-slots",
            str(row["gpu"]),
            "--engine-seqs",
            str(row["engine"]),
            "--order",
            row["order"],
        ]
        for path in files[1:]:
            params.extend(["--also", str(path)])
        for field in FIELDS:
            params.extend(["--" + field, str(self.config[field])])
        phase = "failed"
        with (folder / "console.log").open("xb") as log:

            def invoke(module: str, *args: str) -> None:
                subprocess.run(
                    [sys.executable, "-m", "agent_scheduler." + module, *args],
                    env={**os.environ, "VLLM_USE_FLASHINFER_SAMPLER": "0"},
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                )

            try:
                invoke("workflow", *params)
                with self.lock:
                    if (folder / "STOP").exists():
                        return
                    row["phase"] = "checking"
                    atomic_json(folder / "state.json", row)
                invoke("workflow.verify", str(run), "--model", self.config["model"])
                for action in ("project", "replay"):
                    invoke("measurement", action, str(run), str(folder / action))
                phase = "verified"
            except (OSError, subprocess.CalledProcessError) as exc:
                log.write(str(exc).encode())
            finally:
                with self.lock:
                    if (folder / "STOP").exists():
                        phase = "stop_requested"
                    atomic_json(folder / "state.json", {**row, "phase": phase, "end": time.time()})
                    self.active = None

    def result(self, key: str) -> Row:
        if not re.fullmatch(r"run-[0-9]+", key):
            raise ValueError("id")
        folder = self.home / key
        row = json.loads((folder / "state.json").read_bytes())
        if row["phase"] != "verified":
            raise RuntimeError("unverified")
        reports = []
        for i in range(len(row["docs"])):
            path = folder / "raw"
            if len(row["docs"]) > 1:
                path /= f"task-{i + 1:02}"
            reports.append((path / "report.md").read_text())
        s = json.loads((folder / "replay" / "summary.json").read_bytes())
        return dict(
            reports=reports,
            tasks=[
                t["task_id"]
                for t in json.loads((folder / "raw" / "manifest.json").read_bytes())["tasks"]
            ],
            events=s["event_count"],
            edges=len(s["dependencies"]),
            calls=[
                {k: x[k] for k in ("call_id", "kind", "ready_ns", "admitted_ns", "end_ns")}
                for x in s["attempts"]
            ],
        )


class Server(ThreadingHTTPServer):
    lab: Lab


class Handler(BaseHTTPRequestHandler):
    server: Server

    def setup(self) -> None:
        self.request.settimeout(10)
        super().setup()

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def reply(self, status: int, obj: Any = None, *, html: bool = False) -> None:
        data = obj if html else json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; frame-ancestors 'none'; "
            "style-src 'unsafe-inline'; script-src 'self'; connect-src 'self'; base-uri 'none'",
        )
        self.send_header(
            "Content-Type",
            (
                "text/javascript"
                if self.path == "/lab.js"
                else "text/html"
                if html
                else "application/json"
            )
            + "; charset=utf-8",
        )
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_request(self) -> None:
        lab = self.server.lab
        if self.headers.get_all("Host") != [lab.host]:
            return self.reply(403)
        if self.command == "GET" and self.path == "/":
            return self.reply(200, Path(__file__).with_suffix(".html").read_bytes(), html=True)
        if self.command == "GET" and self.path == "/lab.js":
            return self.reply(200, Path(__file__).with_suffix(".js").read_bytes(), html=True)
        auth = self.headers.get("Authorization", "").encode()
        if not secrets.compare_digest(auth, ("Bearer " + lab.token).encode()):
            return self.reply(401)
        try:
            if self.command == "GET":
                if self.path == "/api/state":
                    return self.reply(200, lab.state())
                if self.path.startswith("/api/result/"):
                    return self.reply(200, lab.result(self.path.removeprefix("/api/result/")))
            else:
                if (
                    self.headers.get_all("Origin") != ["https://" + lab.host]
                    or self.headers.get_content_type() != "application/json"
                    or self.headers.get("Transfer-Encoding")
                    or len(self.headers.get_all("Content-Length", [])) != 1
                ):
                    return self.reply(403)
                length = int(self.headers["Content-Length"])
                if not 0 < length <= 2048:
                    return self.reply(413)
                body = json.loads(self.rfile.read(length))
                if self.path == "/api/run":
                    return self.reply(202, dict(id=lab.start(body)))
                if self.path == "/api/stop" and isinstance(body, dict) and set(body) == {"id"}:
                    lab.stop(body["id"])
                    return self.reply(202)
            self.reply(404)
        except (ValueError, RecursionError):
            self.reply(400)
        except RuntimeError:
            self.reply(409)
        except FileNotFoundError:
            self.reply(404)

    do_GET = handle_request
    do_POST = handle_request


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("home", type=Path)
    home = p.parse_args().home.resolve(strict=True)
    os.umask(0o077)
    if home.stat().st_mode & 0o077:
        raise ValueError("private lab directory required")
    config = json.loads((home / "config.json").read_bytes())
    if not all(config.get(f) for f in FIELDS) or not re.fullmatch("[a-z0-9.-]+", config["host"]):
        raise ValueError("invalid lab configuration")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(home / "cert.pem", home / "key.pem")
    with Server(("127.0.0.1", PORT), Handler) as server:
        server.lab = Lab(home, config)
        server.socket = context.wrap_socket(
            server.socket, server_side=True, do_handshake_on_connect=False
        )
        (home / "token").write_text(server.lab.token)
        server.serve_forever()


if __name__ == "__main__":
    main()
