"""One owned vLLM process group and one bounded synthetic completion; no scheduler benchmark."""

from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import json
import math
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager, nullcontext
from pathlib import Path
from typing import Any

from agent_scheduler.hardware.contracts import PoolInfo

from .collector import Collector
from .control_socket import serve_control
from .hardware_runtime import HardwareRuntime, active, kv_capacity
from .inflight_control import InflightControl, check_limits
from .metrics_worker import MetricsClient
from .owned_gpu_metrics import engine_metrics
from .owned_gpu_trace import TraceReceiver
from .preflight import _NoRedirect
from .resource_probe import identity
from .sampling import SamplingStats
from .validate_run import validate_run

PROMPT = "Count: 1"
RESOURCES = {"kv_tokens": 1024, "gpu_slots": 1}


class GPUCapacity:
    """Count the current holder and queued requests, including lock handoffs."""

    def __init__(self) -> None:
        self.pending = 0
        self.lock = asyncio.Lock()

    @asynccontextmanager
    async def claim(self) -> AsyncIterator[None]:
        self.pending += 1
        try:
            async with self.lock:
                yield
        finally:
            self.pending -= 1


def save(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def process_identity(pid: int) -> dict[str, Any]:
    text = Path(f"/proc/{pid}/stat").read_text()
    fields = text[text.rfind(")") + 2 :].split()
    return dict(
        pid=pid,
        state=fields[0],
        ppid=int(fields[1]),
        pgid=int(fields[2]),
        session_id=int(fields[3]),
        start_ticks=int(fields[19]),
    )


def group_members(pgid: int) -> list[dict[str, Any]]:
    members = []
    for path in Path("/proc").iterdir():
        if not path.name.isdigit():
            continue
        try:
            item = process_identity(int(path.name))
            if item["pgid"] == pgid:
                members.append(item)
        except (OSError, ValueError, IndexError):
            continue
    return members


def owned_listener(port: int, owner: dict[str, Any]) -> dict[str, Any] | None:
    leader = process_identity(owner["pid"])
    if leader["start_ticks"] != owner["start_ticks"] or leader["pgid"] != owner["pid"]:
        raise RuntimeError("owned process identity changed")
    wanted = f"0100007F:{port:04X}"
    inodes = set()
    for line in Path("/proc/net/tcp").read_text().splitlines()[1:]:
        fields = line.split()
        if fields[1] == wanted and fields[3] == "0A":
            inodes.add(fields[9])
    for member in group_members(owner["pid"]):
        try:
            for fd in Path(f"/proc/{member['pid']}/fd").iterdir():
                try:
                    link = os.readlink(fd)
                except OSError:
                    continue
                if link.startswith("socket:[") and link[8:-1] in inodes:
                    return dict(
                        process=member,
                        socket_inode=link[8:-1],
                        port=port,
                        observed_ns=time.monotonic_ns(),
                    )
        except OSError:
            continue
    return None


def stop_owned(process: subprocess.Popen[bytes], owner: dict[str, Any]) -> dict[str, Any]:
    """Keep the leader unreaped until signaling is finished, preventing PID reuse."""
    result: dict[str, Any] = dict(signals=[], remaining_members=None, error=None)
    try:
        if identity()["boot_id"] != owner["boot_id"]:
            raise RuntimeError("boot mismatch; refusing cleanup signal")
        current = process_identity(process.pid)
        if (
            current["start_ticks"] != owner["start_ticks"]
            or current["pgid"] != process.pid
            or current["session_id"] != process.pid
        ):
            raise RuntimeError("ownership mismatch; refusing cleanup signal")
        for sig, wait_s in ((signal.SIGTERM, 5.0), (signal.SIGKILL, 3.0)):
            if not [m for m in group_members(process.pid) if m["state"] != "Z"]:
                break
            os.killpg(process.pid, sig)
            result["signals"].append(dict(signal=sig.name, t_ns=time.monotonic_ns()))
            deadline = time.monotonic() + wait_s
            while time.monotonic() < deadline:
                if not [m for m in group_members(process.pid) if m["state"] != "Z"]:
                    break
                time.sleep(0.1)
        result["remaining_members"] = [m for m in group_members(process.pid) if m["state"] != "Z"]
        result["exit_code"] = process.wait(timeout=1)
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        result["error"] = str(exc)
    result["complete"] = result["error"] is None and result["remaining_members"] == []
    return result


def launch_gated(
    argv: list[str], env: dict[str, str], stdout: Any, stderr: Any
) -> subprocess.Popen[bytes]:
    # No engine or descendants can start until the parent records the leader identity.
    gate = (
        "import os,sys; token=sys.stdin.buffer.read(1); "
        "sys.exit(90) if token != b'1' else os.execve(sys.argv[1],sys.argv[1:],os.environ)"
    )
    return subprocess.Popen(
        [sys.executable, "-c", gate, *argv],
        stdin=subprocess.PIPE,
        stdout=stdout,
        stderr=stderr,
        env=env,
        start_new_session=True,
    )


def stop_gated(process: subprocess.Popen[bytes]) -> dict[str, Any]:
    # This path is only used before writing the gate byte: no engine has executed.
    try:
        if process.stdin is not None:
            process.stdin.close()
        try:
            code = process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            os.kill(process.pid, signal.SIGKILL)
            code = process.wait(timeout=2)
        return dict(complete=True, gate_released=False, exit_code=code, error=None)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return dict(complete=False, gate_released=False, error=str(exc))


def gpu_status(gpu_uuid: str) -> dict[str, Any]:
    start = time.monotonic_ns()
    result = subprocess.run(
        [
            "/usr/lib/wsl/lib/nvidia-smi",
            "--id=" + gpu_uuid,
            "--query-gpu=uuid,driver_version,temperature.gpu,memory.used,memory.total",
            "--format=csv,noheader,nounits",
        ],
        capture_output=True,
        text=True,
        timeout=3,
        check=True,
    )
    rows = list(csv.reader(result.stdout.splitlines()))
    if len(rows) != 1 or len(rows[0]) != 5 or rows[0][0].strip() != gpu_uuid:
        raise ValueError("GPU status identity/shape mismatch")
    temp = float(rows[0][2])
    if not math.isfinite(temp):
        raise ValueError("GPU temperature unavailable")
    return dict(
        collect_start_ns=start,
        collect_end_ns=time.monotonic_ns(),
        raw_stdout=result.stdout,
        raw_stderr=result.stderr,
        uuid=gpu_uuid,
        driver_version=rows[0][1].strip(),
        temperature_c=temp,
        memory_used_mib=int(rows[0][3]),
        memory_total_mib=int(rows[0][4]),
    )


def model_fingerprint(model: Path) -> dict[str, Any]:
    if not model.is_dir():
        raise ValueError("model directory missing")
    files = []
    for path in sorted(model.rglob("*")):
        if path.is_file():
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            files.append(
                dict(
                    path=str(path.relative_to(model)),
                    bytes=path.stat().st_size,
                    sha256=digest.hexdigest(),
                )
            )
    if not files or not (model / "config.json").is_file():
        raise ValueError("model config/files missing")
    key = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    return dict(path=str(model.resolve()), files=files, sha256=key)


def prepare_environment(
    inherited: dict[str, str], gpu_uuid: str, cuda_home: Path | None, vllm: Path | None = None
) -> tuple[dict[str, str], dict[str, Any] | None]:
    """Return an independent child environment; never modify os.environ or toolkit files."""
    env = dict(
        inherited, CUDA_VISIBLE_DEVICES=gpu_uuid, HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1"
    )
    if vllm is not None:
        bindir = vllm.absolute().parent
        env["PATH"] = str(bindir) + os.pathsep + env.get("PATH", os.defpath)
    if cuda_home is None:
        return env, None
    home = cuda_home.resolve(strict=True)
    nvcc = home / "bin/nvcc"
    if not nvcc.is_file() or not os.access(nvcc, os.X_OK):
        raise ValueError("cuda-home requires executable bin/nvcc")
    if not (home / "include").is_dir() or not (home / "lib").is_dir():
        raise ValueError("cuda-home requires include and lib directories")
    env["CUDA_HOME"] = str(home)
    env["PATH"] = str(home / "bin") + os.pathsep + env.get("PATH", os.defpath)
    result = subprocess.run(
        [str(nvcc), "--version"], capture_output=True, text=True, check=True, timeout=10, env=env
    )
    digest = hashlib.sha256()
    with nvcc.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    toolchain = dict(
        cuda_home=str(home),
        nvcc_path=str(nvcc),
        nvcc_sha256=digest.hexdigest(),
        nvcc_version_stdout=result.stdout,
        nvcc_version_stderr=result.stderr,
        include_path=str(home / "include"),
        lib_path=str(home / "lib"),
    )
    if vllm is not None:
        ninja = shutil.which("ninja", path=env["PATH"])
        if ninja is None:
            raise ValueError("CUDA JIT requires ninja on child PATH")
        toolchain["ninja_path"] = ninja
        toolchain["ninja_version"] = subprocess.check_output(
            [ninja, "--version"], env=env, text=True, timeout=10
        ).strip()
    return env, toolchain


def deployment_fingerprint(configuration: dict[str, Any]) -> str:
    normalized = dict(configuration)
    if "argv" in normalized:
        argv = list(normalized["argv"])
        # The exact endpoints and random model alias remain in the instance receipt.
        for flag in ("--served-model-name", "--port", "--otlp-traces-endpoint"):
            if flag in argv:
                argv[argv.index(flag) + 1] = "<run-specific>"
        normalized["argv"] = argv
    return hashlib.sha256(json.dumps(normalized, sort_keys=True).encode()).hexdigest()


def command(vllm: Path, model: Path, name: str, port: int) -> list[str]:
    return [
        str(vllm),
        "serve",
        str(model),
        "--served-model-name",
        name,
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--max-model-len",
        "1024",
        "--max-num-seqs",
        "1",
        "--gpu-memory-utilization",
        "0.80",
        "--kv-cache-memory-bytes",
        "201326592",
        "--max-num-batched-tokens",
        "1024",
        "--block-size",
        "16",
        "--no-enable-prefix-caching",
        "--enable-chunked-prefill",
    ]


def _http_child(
    pipe: Any, url: str, body: bytes | None, timeout: float, traceparent: str | None
) -> None:
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        request = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}
        )
        if traceparent:
            request.add_header("traceparent", traceparent)
        try:
            response = opener.open(request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            raw = response.read(1_048_577)
            result = dict(
                status=response.status,
                body_base64=base64.b64encode(raw).decode(),
                error="oversize_response" if len(raw) > 1_048_576 else None,
            )
    except (OSError, ValueError) as exc:
        result = dict(status=None, body_base64=None, error=str(exc))
    try:
        pipe.send(result)
    finally:
        pipe.close()


async def exchange(
    url: str,
    body: bytes | None,
    timeout: float,
    stopped: asyncio.Event,
    traceparent: str | None = None,
) -> dict[str, Any]:
    start = time.monotonic_ns()
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    child = context.Process(target=_http_child, args=(sender, url, body, timeout, traceparent))
    result: dict[str, Any] = dict(status=None, body_base64=None, error="request_timeout")
    try:
        child.start()
        sender.close()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if stopped.is_set():
                result["error"] = "safety_monitor_stopped"
                break
            if receiver.poll():
                try:
                    result = receiver.recv()
                except EOFError:
                    result["error"] = "http_worker_exited"
                break
            await asyncio.sleep(0.05)
    finally:
        if child.pid is not None:
            if child.is_alive():
                child.terminate()
            await asyncio.to_thread(child.join, 0.5)
            if child.is_alive():
                child.kill()
                await asyncio.to_thread(child.join, 0.5)
            if child.is_alive():
                result["error"] = "http_worker_cleanup_failed"
            else:
                child.close()
        sender.close()
        receiver.close()
    return dict(sent_ns=start, received_ns=time.monotonic_ns(), url=url, **result)


def final_response(
    response: dict[str, Any], served_name: str, input_tokens: int = 1016, max_tokens: int = 8
) -> dict[str, Any] | None:
    if response["error"] is not None or response["status"] != 200:
        return None
    try:
        value = json.loads(base64.b64decode(response["body_base64"]).decode())
        choices = value["choices"]
        if (
            value["model"] != served_name
            or len(choices) != 1
            or choices[0]["finish_reason"] not in ("stop", "length")
            or not isinstance(choices[0]["text"], str)
        ):
            return None
        usage = value.get("usage")
        if (
            not isinstance(usage, dict)
            or any(
                type(usage.get(k)) is not int
                for k in ("prompt_tokens", "completion_tokens", "total_tokens")
            )
            or not 0 < usage["prompt_tokens"] <= input_tokens
            or not 0 <= usage["completion_tokens"] <= max_tokens
            or usage["total_tokens"] != usage["prompt_tokens"] + usage["completion_tokens"]
        ):
            return None
        return dict(
            finish_reason=choices[0]["finish_reason"], usage=usage, response_id=value.get("id")
        )
    except (ValueError, TypeError, KeyError, IndexError):
        return None


def kv_reservation(input_tokens: int, output_tokens: int, block_tokens: int) -> int:
    if block_tokens <= 0 or input_tokens < 0 or output_tokens <= 0:
        raise ValueError("invalid KV reservation dimensions")
    return ((input_tokens + output_tokens + block_tokens - 1) // block_tokens) * block_tokens


def gpu_reservation_id(task_id: str, call_id: str, input_tokens: int | None) -> str:
    if (task_id, call_id, input_tokens) == ("smoke-task", "smoke-call", None):
        return "r1"
    return "gpu:" + json.dumps([task_id, call_id], separators=(",", ":"))


async def record_call(
    collector: Collector,
    clock: str,
    output: Path,
    served_name: str,
    port: int,
    stopped: asyncio.Event,
    timeout: float,
    ledger: dict[str, Any] | None = None,
    traceparent: str | None = None,
    *,
    task_id: str = "smoke-task",
    call_id: str = "smoke-call",
    deps: list[str] | None = None,
    resolved_parent_attempts: list[dict[str, Any]] | None = None,
    sample_engine: Callable[[], Awaitable[dict[str, Any]]] | None = None,
    control_version: int = 0,
    input_tokens: int | None = None,
    max_tokens: int = 8,
    kv_block_tokens: int = 1,  # Simulated fixtures use single-token blocks.
    receipts: list[dict[str, Any]] | None = None,
    ready_emitted: bool = False,
    release_receipt: dict[str, Any] | None = None,
    gate: InflightControl | None = None,
    prompt_ids: tuple[int, ...] | None = None,
    completion: dict[str, Any] | None = None,
) -> bool:
    if prompt_ids is not None and (
        not prompt_ids
        or len(prompt_ids) != input_tokens
        or any(type(i) is not int or i < 0 for i in prompt_ids)
    ):
        raise ValueError("invalid token IDs")
    reservation = gpu_reservation_id(task_id, call_id, input_tokens)
    prefix = "" if reservation == "r1" else f"{uuid.uuid4().hex}-"
    declared = 1016 if input_tokens is None else input_tokens
    resources = {"kv_tokens": kv_reservation(declared, max_tokens, kv_block_tokens), "gpu_slots": 1}
    if receipts is not None:
        receipts.append(
            dict(
                task_id=task_id,
                call_id=call_id,
                request_file=prefix + "request.json",
                response_file=prefix + "response.json",
            )
        )
    balance = {} if ledger is None else ledger
    c = dict(task_id=task_id, call_id=call_id, attempt_id=0, control_version=control_version)

    async def emit(kind: str, payload: dict[str, Any], **fields: Any) -> Any:
        return await collector.emit(
            dict(
                type=kind, clock_id=clock, t_ns=time.monotonic_ns(), payload=payload, **c, **fields
            )
        )

    if not ready_emitted:
        await emit(
            "ready",
            dict(
                kind="gpu",
                input_tokens_declared=declared,
                input_tokens_declared_basis="conservative_context_ceiling"
                if input_tokens is None
                else "token_id_prompt",
                input_tokens_actual=None,
                max_output_tokens_declared=max_tokens,
                deps=deps or [],
                resolved_parent_attempts=resolved_parent_attempts or [],
            ),
        )
    admission = gate.admission(resources["kv_tokens"], c) if gate else nullcontext(control_version)
    async with admission as admitted_version:
        c["control_version"] = admitted_version
        engine = await sample_engine() if sample_engine else None
        if stopped.is_set():
            raise RuntimeError("safety_monitor_stopped")
        keys = set(resources).union(*balance.values())
        before = {k: sum(v.get(k, 0) for v in balance.values()) for k in keys}
        balance[reservation] = dict(resources)
        await emit(
            "reserve",
            dict(resources=resources, ledger_before=before),
            reservation_id=reservation,
        )
        await emit(
            "admitted",
            dict(
                max_output_tokens_applied=max_tokens,
                max_tokens_control_version=0,
                request_parameters_frozen=True,
                sample_event_ids=[] if engine is None else [engine["event_id"]],
                admission_snapshot=dict(
                    ledger=dict(
                        **{k: v for k, v in before.items() if k not in resources},
                        kv_reserved_tokens=before["kv_tokens"],
                        inflight_gpu=before["gpu_slots"],
                    ),
                    engine=None
                    if engine is None
                    else dict(
                        sample_event_id=engine["event_id"],
                        sample_age_ns=time.monotonic_ns() - engine["sample"]["collect_end_ns"],
                        **engine["sample"]["metrics"],
                    ),
                ),
            ),
            reservation_id=reservation,
        )
    request = dict(
        model=served_name,
        prompt=list(prompt_ids)
        if prompt_ids is not None
        else PROMPT
        if input_tokens is None
        else [16] * input_tokens,
        max_tokens=max_tokens,
        temperature=0,
        stream=False,
        n=1,
    )
    save(output / (prefix + "request.json"), request)

    async def on_send() -> None:
        await emit(
            "sent",
            dict(
                max_output_tokens_applied=max_tokens,
                input_tokens_actual=None,
                request_file=(prefix + "request.json"),
                first_output_ns=None,
            ),
        )
        await collector.flush()

    runtime = active.get()
    if runtime is None:
        await on_send()
        response = await exchange(
            f"http://127.0.0.1:{port}/v1/completions",
            json.dumps(request).encode(),
            timeout,
            stopped,
            traceparent,
        )
    else:
        response = await runtime.gpu(
            request, task_id, call_id, declared, timeout, stopped, port, traceparent, on_send
        )
    save(output / (prefix + "response.json"), response)
    if (
        response.get("execution_status") == "rejected"
        and response.get("terminal_known") is True
        and response.get("sent_ns") is None
    ):
        evidence = await emit(
            "end",
            dict(
                status="rejected",
                terminal_known=True,
                source="execution_port_pre_dispatch",
                error={"code": response["error"]},
                cancel_confirmed=None,
            ),
        )
        receipt = await emit(
            "release",
            dict(resources=resources),
            reservation_id=reservation,
            caused_by_event_id=evidence["event_id"],
        )
        if release_receipt is not None:
            release_receipt.update(receipt)
        balance.pop(reservation)
        return False
    terminal = final_response(response, served_name, declared, max_tokens)
    if terminal is None or (
        input_tokens is not None and terminal["usage"]["prompt_tokens"] != declared
    ):
        await emit(
            "unknown",
            dict(terminal_known=False, evidence_file=(prefix + "response.json")),
            reason=response.get("error") or "incomplete_or_unverified_http_terminal",
            reservation_id=reservation,
        )
        await emit(
            "end",
            dict(
                status="unknown",
                terminal_known=False,
                cancel_confirmed=None,
                error={"code": "http_terminal_unknown"},
            ),
        )
        return False
    evidence = await emit(
        "backend_end",
        dict(
            status="ok",
            terminal_known=True,
            source="complete_nonstreaming_http_response",
            evidence_file=(prefix + "response.json"),
            backend_actual_end_ns=None,
            backend_confirmed_ns=response["received_ns"],
            backend_confirmed_clock_id=clock,
            **terminal,
        ),
    )
    end_receipt = await emit(
        "end",
        dict(
            status="ok",
            terminal_known=True,
            error=None,
            cancel_confirmed=None,
            usage=terminal["usage"],
        ),
    )
    receipt = await emit(
        "release",
        dict(resources=resources),
        reservation_id=reservation,
        caused_by_event_id=evidence["event_id"],
    )
    if release_receipt is not None:
        release_receipt.update(receipt)
    balance.pop(reservation)
    if completion is not None:
        completion.update(
            end_event_id=end_receipt["event_id"],
            text=json.loads(base64.b64decode(response["body_base64"]))["choices"][0]["text"],
            finish_reason=terminal["finish_reason"],
        )
    return True


def check_port_available(port: int) -> None:
    """Permit closed-server TIME_WAIT sockets but never share an active listener."""
    with socket.socket() as check:
        check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        check.bind(("127.0.0.1", port))


async def watch_temperature(
    output: Path,
    gpu_uuid: str,
    limit: float,
    stopped: asyncio.Event,
    done: asyncio.Event,
    emit: Callable[..., Awaitable[Any]],
    enabled: bool,
    clock_id: str,
) -> None:
    """Set the stop signal before attempting any failure-path log write."""
    seq = 0
    try:
        with (output / "gpu-status.jsonl").open("a") as stream:
            while not done.is_set():
                sample = await asyncio.wait_for(asyncio.to_thread(gpu_status, gpu_uuid), timeout=4)
                hot = sample["temperature_c"] >= limit
                if hot:
                    stopped.set()
                stream.write(json.dumps(sample) + "\n")
                stream.flush()
                if hot:
                    raise RuntimeError("temperature_stop")
                seq += 1
                if enabled:
                    metrics = {
                        k: sample[k]
                        for k in ("temperature_c", "memory_used_mib", "memory_total_mib")
                    }
                    await emit(
                        "sample_collected",
                        dict(
                            sample=dict(
                                pool_id=gpu_uuid,
                                instance_id=None,
                                clock_id=clock_id,
                                scope="gpu_device",
                                collection_seq=seq,
                                collect_start_ns=sample["collect_start_ns"],
                                collect_end_ns=sample["collect_end_ns"],
                                source_observed_ns=None,
                                source_seq=None,
                                metrics=metrics,
                                metric_validity={k: True for k in metrics},
                                valid=True,
                                errors=[],
                            )
                        ),
                    )
                try:
                    await asyncio.wait_for(done.wait(), timeout=1)
                except TimeoutError:
                    pass
    except BaseException:
        stopped.set()
        raise


async def run(
    output: Path,
    *,
    vllm: Path,
    model: Path,
    expected_boot: str,
    gpu_uuid: str,
    port: int = 18081,
    startup_timeout: float = 180,
    request_timeout: float = 30,
    cuda_home: Path | None = None,
    request_tracing: bool = False,
    workload: Callable[..., Awaitable[bool]] | None = None,
    manifest_calls: list[dict[str, Any]] | None = None,
    scope: str = "single_call_smoke",
    task_id: str = "smoke-task",
    instrumentation: bool = True,
    workload_tasks: bool = False,
    warmup_requests: int = 0,
    manifest_metadata: dict[str, Any] | None = None,
    temperature_stop_c: float = 90,
    enable_controls: bool = False,
    initial_gpu_max_inflight: int = 1,
    external_stop: asyncio.Event | None = None,
    document_cpu_slots: int = 1,
    document_engine_seqs: int = 1,
    document_order: str = "fifo",
    gpu_max_inflight_ceiling: int = 4,
    metrics_mode: str = "legacy",
    sampling_stats: SamplingStats | None = None,
) -> dict[str, Any]:
    if metrics_mode not in ("legacy", "oneshot", "persistent"):
        raise ValueError("invalid metrics_mode")
    if metrics_mode != "legacy" and (not instrumentation or not workload_tasks):
        raise ValueError("OBS-01 requires instrumented template workloads")
    if not 1024 <= port <= 65535 or not 0 < startup_timeout <= 600 or not 0 < request_timeout <= 60:
        raise ValueError("invalid port or bounded timeout")
    if workload is not None and (not manifest_calls or scope == "single_call_smoke"):
        raise ValueError("custom workload requires manifest_calls and a distinct scope")
    if not math.isfinite(temperature_stop_c) or not 0 < temperature_stop_c <= 90:
        raise ValueError("temperature_stop_c must be finite and within (0, 90]")
    check_limits(initial_gpu_max_inflight, gpu_max_inflight_ceiling)
    if enable_controls and not instrumentation:
        raise ValueError("runtime controls require instrumentation")
    output.mkdir(parents=True, exist_ok=False)
    ident = identity()
    dynamic = scope in {"langgraph_document_v1", "langgraph_document_batch_v1"}
    run_id = ("doc-" if dynamic else "gpu-smoke-") + str(uuid.uuid4())
    served_name = "measurement-smoke-" + str(uuid.uuid4())
    manifest = dict(
        run_id=run_id,
        provenance="real_document_workflow" if dynamic else "real_owned_gpu_smoke",
        identity=ident,
        calls=manifest_calls
        or [dict(task_id=task_id, call_id="smoke-call", attempt_id=0, kind="gpu", deps=[])],
        scope=scope,
        scheduler_policy=None,
        admission_mode="conservative_budget",
        performance_evidence=False,
        metrics_mode=metrics_mode,
        expected_boot=expected_boot,
        gpu_uuid=gpu_uuid,
        startup_timeout_s=startup_timeout,
        request_timeout_s=request_timeout,
        temperature_stop_c=temperature_stop_c,
        prompt=None if dynamic else PROMPT,
        max_tokens=None if dynamic else 8,
        request_tracing=request_tracing,
        cuda_home_requested=None if cuda_home is None else str(cuda_home),
    )
    if not 0 <= warmup_requests <= 1:
        raise ValueError("warmup_requests must be zero or one")
    if manifest_metadata:
        if set(manifest_metadata) & set(manifest):
            raise ValueError("manifest metadata conflicts with reserved keys")
        manifest.update(manifest_metadata)
    manifest.update(warmup_requests=warmup_requests, instrumentation=instrumentation)
    controls = {
        "version": 0,
        "gpu.max_inflight": initial_gpu_max_inflight,
        "gpu.kv_budget_tokens": 2048 if workload_tasks else 1024,
    }
    rotation: tuple[str, ...] = ()
    if dynamic:
        if document_engine_seqs not in (1, 2):
            raise ValueError("unsupported engine sequence count")
        manifest["engine_max_num_seqs"] = document_engine_seqs
        if document_cpu_slots not in (1, 2) or document_order not in ("fifo", "round_robin"):
            raise ValueError("invalid document policy")
        controls["cpu.max_inflight"] = document_cpu_slots
        manifest["scheduler_policy"] = document_order
        if document_order == "round_robin":
            rotation = tuple(t["task_id"] for t in manifest["tasks"])
    manifest["runtime_control"] = dict(enabled=enable_controls, ceiling=gpu_max_inflight_ceiling)
    manifest["initial_controls"] = controls
    save(output / "manifest.json", manifest)
    collector = None
    if instrumentation:
        collector = await Collector(output / "events.jsonl", run_id, ident["clock_id"]).start()

    runtime = HardwareRuntime(output, run_id, ident["clock_id"], controls, instrumentation)
    runtime.controls.update(enabled=enable_controls, ceiling=gpu_max_inflight_ceiling)
    runtime_token = active.set(runtime)
    sampler = None
    stats = sampling_stats or SamplingStats()
    client: MetricsClient | None = None
    if collector is not None:
        original_emit = collector.emit

        async def observe(event: dict[str, Any]) -> Any:
            receipt = await original_emit(event)
            runtime.observe(event, receipt)
            return receipt

        collector.emit = observe
        runtime.writer = asyncio.create_task(runtime.publish())

    async def emit(kind: str, payload: dict[str, Any], **fields: Any) -> Any:
        if collector is None:
            return {}
        return await collector.emit(
            dict(
                type=kind,
                t_ns=time.monotonic_ns(),
                clock_id=ident["clock_id"],
                payload=payload,
                **fields,
            )
        )

    stopped = external_stop if external_stop is not None else asyncio.Event()
    monitoring_done = asyncio.Event()
    monitor_failure: list[str] = []
    process = None
    owner = None
    trace = TraceReceiver(output) if request_tracing and instrumentation else None
    monitor = None
    completed = False
    ledger: dict[str, Any] = {}
    cleanup: dict[str, Any] | None = None
    receipts: list[dict[str, Any]] = []
    trace_drain_ns = 0
    collector_close_ns = 0
    successful = set()
    failure = None
    await emit("run_started", dict(config=manifest, initial_controls=controls))

    async def monitor_gpu() -> None:
        try:
            await watch_temperature(
                output,
                gpu_uuid,
                temperature_stop_c,
                stopped,
                monitoring_done,
                emit,
                instrumentation,
                ident["clock_id"],
            )
        except BaseException as exc:
            stopped.set()
            monitor_failure.append(str(exc) or type(exc).__name__)

    try:
        if ident["boot_id"] != expected_boot:
            raise RuntimeError("boot_mismatch")
        initial = await asyncio.to_thread(gpu_status, gpu_uuid)
        save(output / "gpu-before.json", initial)
        if initial["temperature_c"] >= 80:
            raise RuntimeError("temperature_stop_before_start")
        check_port_available(port)
        fingerprints = await asyncio.to_thread(model_fingerprint, model)
        save(output / "model-files.json", fingerprints)
        argv = command(vllm, model, served_name, port)
        env, toolchain = await asyncio.to_thread(
            prepare_environment, dict(os.environ), gpu_uuid, cuda_home, vllm
        )
        if workload_tasks:
            argv[argv.index("--max-model-len") + 1] = "2048"
        if dynamic:
            argv[argv.index("--max-num-seqs") + 1] = str(document_engine_seqs)
        if trace:
            argv.extend(["--otlp-traces-endpoint", await trace.start()])
            env.update(
                OTEL_EXPORTER_OTLP_TRACES_PROTOCOL="http/protobuf",
                OTEL_BSP_SCHEDULE_DELAY="100",
                OTEL_EXPORTER_OTLP_TRACES_COMPRESSION="none",
            )
        effective_environment = {
            key: env.get(key)
            for key in (
                "VLLM_USE_FLASHINFER_SAMPLER",
                "CUDA_HOME",
                "PATH",
                "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
                "OTEL_BSP_SCHEDULE_DELAY",
                "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION",
                "CUDA_VISIBLE_DEVICES",
                "HF_HUB_OFFLINE",
                "TRANSFORMERS_OFFLINE",
            )
        }
        save(
            output / "toolchain.json",
            dict(toolchain=toolchain, child_environment=effective_environment),
        )
        version = await asyncio.to_thread(
            subprocess.run,
            [
                str(vllm.parent / "python"),
                "-c",
                "import importlib.metadata; print(importlib.metadata.version('vllm'))",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        block_tokens = int(argv[argv.index("--block-size") + 1])
        if block_tokens <= 0:
            raise ValueError("invalid owned engine KV block size")
        deployment = dict(
            kv_block_tokens=block_tokens,
            boot_id=ident["boot_id"],
            gpu_uuid=gpu_uuid,
            driver_version=initial["driver_version"],
            vllm_version=version.stdout.strip(),
            model_sha256=fingerprints["sha256"],
            fingerprint_version=2,
            argv=argv,
            cuda_toolchain=toolchain,
            child_environment=effective_environment,
        )
        deployment_key = deployment_fingerprint(deployment)
        save(
            output / "deployment.json",
            dict(run_id=run_id, deployment_key=deployment_key, **deployment),
        )
        with (
            (output / "vllm-stdout.log").open("wb") as stdout,
            (output / "vllm-stderr.log").open("wb") as stderr,
        ):
            process = launch_gated(argv, env, stdout, stderr)
        owner = dict(
            **process_identity(process.pid),
            run_id=run_id,
            boot_id=ident["boot_id"],
            gpu_uuid=gpu_uuid,
            model_sha256=fingerprints["sha256"],
            argv=argv,
            served_name=served_name,
            cuda_visible_devices=gpu_uuid,
            deployment_key=deployment_key,
        )
        owner["instance_id"] = hashlib.sha256(
            json.dumps(owner, sort_keys=True).encode()
        ).hexdigest()
        save(output / "owned-instance.json", owner)
        assert process.stdin is not None
        process.stdin.write(b"1")
        process.stdin.flush()
        process.stdin.close()
        monitor = asyncio.create_task(monitor_gpu())
        deadline = time.monotonic() + startup_timeout
        with (output / "readiness.jsonl").open("w") as readiness:
            while time.monotonic() < deadline:
                if stopped.is_set():
                    raise RuntimeError("safety_monitor_stopped")
                if process_identity(process.pid)["state"] == "Z":
                    raise RuntimeError("owned_service_exited_during_startup")
                listener = owned_listener(port, owner)
                if listener is not None:
                    health = await exchange(f"http://127.0.0.1:{port}/health", None, 2, stopped)
                    models = await exchange(f"http://127.0.0.1:{port}/v1/models", None, 2, stopped)
                    readiness.write(
                        json.dumps(dict(listener=listener, health=health, models=models)) + "\n"
                    )
                    readiness.flush()
                    if (
                        health["status"] == 200
                        and health["error"] is None
                        and models["status"] == 200
                        and models["error"] is None
                    ):
                        document = json.loads(base64.b64decode(models["body_base64"]))
                        if served_name in [item["id"] for item in document["data"]]:
                            break
                await asyncio.sleep(0.5)
            else:
                raise RuntimeError("startup_timeout")
        if stopped.is_set() or owned_listener(port, owner) is None:
            raise RuntimeError("ownership_or_safety_check_failed")
        if not workload_tasks:
            await emit(
                "task_arrived",
                dict(
                    template="synthetic_single_gpu_smoke" if workload is None else scope,
                    deployment_key=deployment_key,
                    instance_id=owner["instance_id"],
                ),
                task_id=task_id,
            )
        capacity_tokens = kv_capacity(output)
        if capacity_tokens is None or capacity_tokens <= 0:
            raise RuntimeError("owned engine KV capacity unavailable")
        cpu_owner = process_identity(os.getpid())
        cpu_instance = f"{ident['boot_id']}:{os.getpid()}:{cpu_owner['start_ticks']}"
        runtime.register(
            PoolInfo(
                pool_id="llm-main",
                kind="llm",
                device_ids=(gpu_uuid,),
                model_id=str(model.resolve()),
                max_context_tokens=int(argv[argv.index("--max-model-len") + 1]),
            ),
            owner["instance_id"],
            deployment_key,
            dict(
                kv_capacity_tokens=capacity_tokens,
                kv_block_tokens=block_tokens,
            ),
        )
        runtime.register(
            PoolInfo(pool_id="cpu-main", kind="cpu", device_ids=("cpu-local",)),
            cpu_instance,
            None,
            {},
        )
        if metrics_mode != "legacy":

            def owns_engine() -> bool:
                return (
                    owned_listener(port, owner) is not None
                    and runtime.view.get_state("llm-main").instance_id == owner["instance_id"]
                )

            client = MetricsClient(
                port,
                owner["instance_id"],
                stopped,
                owns_engine,
                persistent=metrics_mode == "persistent",
            )
            stats.client = client
        engine_seq = 0

        async def sample_engine() -> dict[str, Any]:
            nonlocal engine_seq
            if client is None and (stopped.is_set() or owned_listener(port, owner) is None):
                raise RuntimeError("ownership_or_safety_check_failed")
            engine_seq += 1
            seq = engine_seq
            if client is None:
                raw = await exchange(f"http://127.0.0.1:{port}/metrics", None, 2, stopped)
            else:
                raw = await client.read()
            save(output / f"engine-metrics-{seq}.json", raw)
            text = ""
            if raw["status"] == 200 and not raw["error"]:
                text = base64.b64decode(raw["body_base64"]).decode(errors="replace")
            values = engine_metrics(text)
            errors = [
                dict(metric=k, error="missing_or_invalid_gauge")
                for k, v in values.items()
                if v is None
            ]
            sample = dict(
                pool_id=gpu_uuid,
                instance_id=owner["instance_id"],
                clock_id=ident["clock_id"],
                scope="engine",
                collection_seq=seq,
                collect_start_ns=raw["sent_ns"],
                collect_end_ns=raw["received_ns"],
                source_observed_ns=None,
                source_seq=None,
                metrics=values,
                metric_validity={k: v is not None for k, v in values.items()},
                valid=not errors,
                errors=errors,
            )
            if client is not None:
                client.check()
                if time.monotonic_ns() - raw["sent_ns"] >= 2_000_000_000:
                    stopped.set()
                    raise TimeoutError("metrics_publish_deadline")
            receipt: dict[str, Any] = await emit("sample_collected", dict(sample=sample))
            runtime.catalog.update_metrics(
                "llm-main",
                owner["instance_id"],
                values,
                sample["collect_end_ns"],
                ident["clock_id"],
                receipt["event_id"],
            )
            return dict(event_id=receipt["event_id"], sample=sample)

        if warmup_requests:
            request = dict(
                model=served_name, prompt=[16] * 16, max_tokens=16, temperature=0, stream=False, n=1
            )
            response = await exchange(
                f"http://127.0.0.1:{port}/v1/completions",
                json.dumps(request).encode(),
                request_timeout,
                stopped,
            )
            save(output / "warmup-response.json", response)
            terminal = final_response(response, served_name, 16, 16)
            if not terminal or terminal["usage"]["prompt_tokens"] != 16:
                raise RuntimeError("warmup_terminal_unknown")
        latest = await sample_engine() if instrumentation else None

        cpu_seq = 0

        async def refresh_cpu() -> None:
            nonlocal cpu_seq
            start = time.monotonic_ns()
            metrics = {"affinity_cores": len(os.sched_getaffinity(0))}
            end = time.monotonic_ns()
            cpu_seq += 1
            receipt = await emit(
                "sample_collected",
                dict(
                    sample=dict(
                        pool_id="cpu-main",
                        instance_id=cpu_instance,
                        clock_id=ident["clock_id"],
                        scope="cpu_executor",
                        collection_seq=cpu_seq,
                        collect_start_ns=start,
                        collect_end_ns=end,
                        source_observed_ns=None,
                        source_seq=None,
                        metrics=metrics,
                        metric_validity={"affinity_cores": True},
                        valid=True,
                        errors=[],
                    )
                ),
            )
            runtime.catalog.update_metrics(
                "cpu-main", cpu_instance, metrics, end, ident["clock_id"], receipt.get("event_id")
            )

        async def tick() -> dict[str, Any]:
            nonlocal latest
            await refresh_cpu()
            latest = await sample_engine()
            return latest

        async def refresh() -> None:
            nonlocal latest
            try:
                if client is not None:
                    await stats.drive(tick, stopped)
                    return
                while True:
                    await asyncio.sleep(0.2)
                    if stopped.is_set():
                        return
                    await refresh_cpu()
                    if instrumentation:
                        latest = await sample_engine()
                    elif owned_listener(port, owner) is not None:
                        runtime.catalog.update_metrics(
                            "llm-main",
                            owner["instance_id"],
                            {},
                            time.monotonic_ns(),
                            ident["clock_id"],
                        )
                    else:
                        raise RuntimeError("ownership_or_safety_check_failed")
            except Exception as exc:
                monitor_failure.append(str(exc))
                stopped.set()

        async def visible_engine() -> dict[str, Any]:
            if client is not None:
                client.check()
            elif owned_listener(port, owner) is None:
                stopped.set()
                raise RuntimeError("ownership_or_safety_check_failed")
            assert latest is not None
            return latest

        await refresh_cpu()
        sampler = asyncio.create_task(refresh())
        attempted = set()
        parents = {}
        gpu_success = True
        gate = InflightControl(
            run_id,
            initial_gpu_max_inflight,
            gpu_max_inflight_ceiling,
            min(controls["gpu.kv_budget_tokens"], capacity_tokens),
            ledger,
            emit,
            stopped,
            rotation=rotation,
        )

        async def submit_gpu(
            *,
            call_id: str = "smoke-call",
            deps: list[str] | None = None,
            resolved_parent_attempts: list[dict[str, Any]] | None = None,
            control_version: int = 0,
            task_id: str = task_id,
            input_tokens: int | None = None,
            max_tokens: int = 8,
            prompt_ids: tuple[int, ...] | None = None,
            completion: dict[str, Any] | None = None,
        ) -> bool:
            nonlocal attempted, gpu_success
            if prompt_ids is not None and not instrumentation:
                raise ValueError("workflow requires instrumentation")
            if (task_id, call_id) in attempted:
                raise RuntimeError("single owned GPU call already attempted")
            attempted.add((task_id, call_id))
            if stopped.is_set() or owned_listener(port, owner) is None:
                raise RuntimeError("ownership_or_safety_check_failed")
            if input_tokens is not None and not (
                input_tokens > 0 and max_tokens > 0 and input_tokens + max_tokens <= 2048
            ):
                raise ValueError("invalid request length")
            declared = input_tokens if input_tokens is not None else 1016
            reserved_tokens = kv_reservation(declared, max_tokens, block_tokens)
            if reserved_tokens > min(controls["gpu.kv_budget_tokens"], capacity_tokens):
                raise ValueError("GPU call exceeds admission budget")
            fields = dict(
                task_id=task_id, call_id=call_id, attempt_id=0, control_version=control_version
            )
            fields["control_version"] = gate.version
            release_receipt: dict[str, Any] = {}
            if instrumentation:
                await emit(
                    "ready",
                    dict(
                        kind="gpu",
                        input_tokens_declared=declared,
                        input_tokens_declared_basis="token_id_prompt"
                        if input_tokens is not None
                        else "conservative_context_ceiling",
                        input_tokens_actual=None,
                        max_output_tokens_declared=max_tokens,
                        deps=deps or [],
                        resolved_parent_attempts=resolved_parent_attempts or [],
                    ),
                    **fields,
                )
            if not instrumentation:
                reservation = gpu_reservation_id(task_id, call_id, input_tokens)
                async with gate.admission(reserved_tokens, fields):
                    if owned_listener(port, owner) is None:
                        stopped.set()
                        raise RuntimeError("ownership_or_safety_check_failed")
                    ledger[reservation] = {"kv_tokens": reserved_tokens, "gpu_slots": 1}
                prefix = uuid.uuid4().hex + "-"
                request = dict(
                    model=served_name,
                    prompt=PROMPT if input_tokens is None else [16] * input_tokens,
                    max_tokens=max_tokens,
                    temperature=0,
                    stream=False,
                    n=1,
                )
                receipts.append(
                    dict(
                        task_id=task_id,
                        call_id=call_id,
                        request_file=prefix + "request.json",
                        response_file=prefix + "response.json",
                    )
                )
                save(output / (prefix + "request.json"), request)
                response = await runtime.gpu(
                    request, task_id, call_id, declared, request_timeout, stopped, port, None
                )
                terminal = final_response(response, served_name, input_tokens or 1016, max_tokens)
                call_success = bool(
                    terminal
                    and (input_tokens is None or terminal["usage"]["prompt_tokens"] == input_tokens)
                )
                save(output / (prefix + "response.json"), response)
                gpu_success = gpu_success and call_success
                if call_success or (
                    response.get("execution_status") == "rejected"
                    and response.get("terminal_known") is True
                    and response.get("sent_ns") is None
                ):
                    del ledger[reservation]
                if not call_success:
                    stopped.set()
                if reservation not in ledger:
                    await gate.released(None)
                return call_success
            parent = None
            if trace:
                parent = trace.new_parent() if workload_tasks else trace.traceparent
                parents[(task_id, call_id)] = parent
            assert collector is not None
            call_success = await record_call(
                collector,
                ident["clock_id"],
                output,
                served_name,
                port,
                stopped,
                request_timeout,
                ledger,
                parent,
                task_id=task_id,
                call_id=call_id,
                deps=deps,
                resolved_parent_attempts=resolved_parent_attempts,
                sample_engine=visible_engine,
                control_version=control_version,
                input_tokens=input_tokens,
                max_tokens=max_tokens,
                kv_block_tokens=block_tokens,
                receipts=receipts,
                ready_emitted=True,
                release_receipt=release_receipt,
                gate=gate,
                prompt_ids=prompt_ids,
                completion=completion,
            )
            if call_success:
                successful.add((task_id, call_id))
            gpu_success = gpu_success and call_success
            if not call_success:
                stopped.set()
            if release_receipt:
                await gate.released(release_receipt["event_id"])
            return call_success

        async def gpu_call(**kwargs: Any) -> bool:
            try:
                return await submit_gpu(**kwargs)
            except BaseException:
                # Stop pending admissions even if the failed attempt still owns its reservation.
                stopped.set()
                raise

        async with AsyncExitStack() as stack:
            if enable_controls:
                await stack.enter_async_context(serve_control(output, gate.apply))
            stopper = asyncio.create_task(gate.wake_on_stop())
            try:
                if workload is None:
                    completed = await gpu_call()
                else:
                    completed = (
                        await workload(collector, ident["clock_id"], gpu_call, stopped, ledger)
                        and bool(attempted)
                        and gpu_success
                    )
            finally:
                stopper.cancel()
                await asyncio.gather(stopper, return_exceptions=True)
        if trace and completed and not stopped.is_set():
            try:
                await asyncio.wait_for(stopped.wait(), timeout=1)
            except TimeoutError:
                pass
        if not workload_tasks:
            await emit("task_ended", dict(status="ok" if completed else "unknown"), task_id=task_id)
    except Exception as exc:
        failure = str(exc)
        save(
            output / "failure.json",
            dict(error=type(exc).__name__, message=str(exc), t_ns=time.monotonic_ns()),
        )
    finally:
        if sampler is not None:
            sampler.cancel()
            await asyncio.gather(sampler, return_exceptions=True)
        if client is not None:
            try:
                await client.close()
                save(output / "metrics-sampling.json", stats.report())
            except Exception as exc:
                monitor_failure.append(f"metrics_cleanup: {exc}")
                stopped.set()
        if process is not None and owner is not None:
            cleanup = await asyncio.to_thread(stop_owned, process, owner)
            save(output / "cleanup.json", cleanup)
        elif process is not None:
            cleanup = await asyncio.to_thread(stop_gated, process)
            save(output / "cleanup.json", cleanup)
        save(output / "gpu-receipts.json", receipts)
        if trace:
            drain_start = time.monotonic_ns()
            try:
                await trace.close(vllm.parent / "python")
                if successful:
                    for seq, call in enumerate(
                        (
                            c
                            for c in manifest["calls"]
                            if c["kind"] == "gpu" and (c["task_id"], c["call_id"]) in successful
                        ),
                        1,
                    ):
                        trace_start = time.monotonic_ns()
                        summary = (
                            await trace.summary(
                                vllm.parent / "python", parents[(call["task_id"], call["call_id"])]
                            )
                            if workload_tasks
                            else json.loads((output / "request-trace.json").read_text())
                        )
                        if workload_tasks:
                            save(
                                output / f"request-trace-{seq:03}.json",
                                dict(
                                    call=call,
                                    traceparent=parents[(call["task_id"], call["call_id"])],
                                    **summary,
                                ),
                            )
                        if not isinstance(summary, dict):
                            raise ValueError("trace summary must be an object")
                        for field in ("request_id", "raw_file", "trace_id"):
                            if not isinstance(summary.get(field), str) or not summary[field]:
                                raise ValueError(f"trace summary missing {field}")
                        values = {
                            key: summary.get(key) for key in ("queue_s", "prefill_s", "decode_s")
                        }
                        trace_valid = summary.get("matched_spans") == 1 and all(
                            isinstance(value, (float, int))
                            and not isinstance(value, bool)
                            and math.isfinite(value)
                            and value >= 0
                            for value in values.values()
                        )
                        if not trace_valid:
                            failure = "request_trace_not_uniquely_observed"
                        else:
                            await emit(
                                "sample_collected",
                                {
                                    "sample": {
                                        "clock_id": ident["clock_id"],
                                        "collection_seq": seq,
                                        "scope": "engine_request_timing",
                                        "pool_id": gpu_uuid,
                                        "instance_id": owner["instance_id"] if owner else None,
                                        "collect_start_ns": trace_start,
                                        "collect_end_ns": time.monotonic_ns(),
                                        "source_observed_ns": None,
                                        "source_seq": None,
                                        "metrics": values,
                                        "metric_validity": {key: True for key in values},
                                        "valid": True,
                                        "errors": [],
                                        "trace_id": summary["trace_id"],
                                        "request_id": summary["request_id"],
                                        "raw_file": summary["raw_file"],
                                        "timing_semantics": (
                                            "engine_phase_elapsed_seconds_not_gpu_exclusive"
                                        ),
                                    }
                                },
                                task_id=call["task_id"],
                                call_id=call["call_id"],
                                attempt_id=call["attempt_id"],
                            )
            except (OSError, ValueError, KeyError, TypeError) as trace_error:
                failure = f"request_trace_invalid: {trace_error}"
            trace_drain_ns = time.monotonic_ns() - drain_start
        monitoring_done.set()
        if monitor is not None:
            await monitor
        valid = (
            completed
            and failure is None
            and not monitor_failure
            and cleanup is not None
            and cleanup["complete"]
        )
        await emit(
            "run_ended",
            dict(
                status="complete" if valid else "interrupted",
                ledger=ledger,
                failure=failure,
                monitor_failure=monitor_failure,
                cleanup_complete=None if cleanup is None else cleanup["complete"],
            ),
        )
        if cleanup and cleanup["complete"] and "llm-main" in runtime.instances:
            from dataclasses import replace

            state = runtime.view.get_state("llm-main")
            runtime.catalog.set_instance(
                replace(state, health="unavailable"),
                state.observed_ns or time.monotonic_ns(),
                ident["clock_id"],
            )
        active.reset(runtime_token)
        await runtime.close()
        if collector is not None:
            close_start = time.monotonic_ns()
            await collector.close()
            collector_close_ns = time.monotonic_ns() - close_start
    result: dict[str, Any] = (
        validate_run(output)
        if instrumentation
        else dict(status="completed_without_instrumentation" if valid else "interrupted")
    )
    result.update(trace_drain_ns=trace_drain_ns, collector_close_ns=collector_close_ns)
    result["single_call_smoke_complete"] = valid and workload is None
    result["owned_workload_complete"] = valid
    result["actual_backend_end_time_available"] = False
    save(output / "validation.json", result)
    return result
