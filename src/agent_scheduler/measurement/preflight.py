"""Read-only deployment observations; HTTP health/model names cannot identify an instance."""

from __future__ import annotations

import base64
import csv
import hashlib
import json
import math
import multiprocessing
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .resource_probe import identity

MAX_RESPONSE_BYTES = 1_048_576


def normalize_url(value: str) -> str:
    """Restrict probes to explicit loopback IPs, without credentials or redirects."""
    parsed = urlsplit(value)
    if (
        parsed.scheme != "http"
        or parsed.hostname not in ("127.0.0.1", "::1")
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("base_url must be an HTTP loopback IP origin without credentials")
    port = parsed.port
    if port is not None and not 1 <= port <= 65535:
        raise ValueError("invalid port")
    return value.rstrip("/")


def make_spec(
    base_url: str,
    expected_boot_id: str,
    expected_gpu_uuid: str,
    expected_model: str,
    engine_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    for value in (expected_boot_id, expected_gpu_uuid, expected_model):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("nonempty boot, GPU and model expectations required")
    config = {} if engine_config is None else engine_config
    if not isinstance(config, dict) or any(not isinstance(k, str) for k in config):
        raise ValueError("engine_config must be a JSON object")
    # JSON configuration is declared intent, never proof of actual engine startup arguments.
    serialized = json.dumps(config, allow_nan=False, sort_keys=True)
    return dict(
        schema_version="preflight-1",
        base_url=normalize_url(base_url),
        expected_boot_id=expected_boot_id,
        expected_gpu_uuid=expected_gpu_uuid,
        expected_model=expected_model,
        engine_config_declared=json.loads(serialized),
    )


def validate_spec(spec: dict[str, Any]) -> dict[str, Any]:
    keys = {
        "schema_version",
        "base_url",
        "expected_boot_id",
        "expected_gpu_uuid",
        "expected_model",
        "engine_config_declared",
    }
    if not isinstance(spec, dict) or set(spec) != keys or spec["schema_version"] != "preflight-1":
        raise ValueError("invalid preflight specification")
    if not isinstance(spec["base_url"], str):
        raise ValueError("base_url must be a string")
    return make_spec(
        spec["base_url"],
        spec["expected_boot_id"],
        spec["expected_gpu_uuid"],
        spec["expected_model"],
        spec["engine_config_declared"],
    )


def configuration_key(spec: dict[str, Any]) -> str:
    canonical = json.dumps(spec, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self, req: Any, fp: Any, code: Any, msg: Any, headers: Any, newurl: Any
    ) -> None:
        return None


def _http_worker(connection: Any, url: str, timeout: float, max_bytes: int) -> None:
    """Child isolation lets the parent enforce a total deadline, including slow headers."""
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        with opener.open(url, timeout=timeout) as response:
            body = response.read(max_bytes + 1)
            if len(body) > max_bytes:
                result = dict(
                    http_status=response.status, body_base64=None, error="response_too_large"
                )
            else:
                result = dict(
                    http_status=response.status,
                    body_base64=base64.b64encode(body).decode("ascii"),
                    error=None,
                )
    except urllib.error.HTTPError as exc:
        result = dict(http_status=exc.code, body_base64=None, error="http_error")
    except (OSError, ValueError) as exc:
        result = dict(
            http_status=None, body_base64=None, error=type(exc).__name__, error_detail=str(exc)
        )
    try:
        connection.send(result)
    finally:
        connection.close()


def fetch_endpoint(url: str, *, timeout: float, max_bytes: int) -> dict[str, Any]:
    if not math.isfinite(timeout) or not 0 < timeout <= 60:
        raise ValueError("timeout must be in (0, 60] seconds")
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_RESPONSE_BYTES:
        raise ValueError("max_bytes must be an integer in [1, 1048576]")
    endpoint = urlsplit(url)
    normalize_url(f"{endpoint.scheme}://{endpoint.netloc}")
    if endpoint.query or endpoint.fragment:
        raise ValueError("endpoint query/fragment not supported")
    start = time.monotonic_ns()
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    child = context.Process(target=_http_worker, args=(sender, url, timeout, max_bytes))
    result: dict[str, Any] = dict(http_status=None, body_base64=None, error="total_timeout")
    try:
        child.start()
        sender.close()
        if receiver.poll(timeout):
            try:
                result = receiver.recv()
            except EOFError:
                result["error"] = "probe_worker_exited"
    finally:
        if child.pid is not None:
            if child.is_alive():
                child.terminate()  # Only the dedicated read-only HTTP probe child.
            child.join(timeout=0.25)
            if child.is_alive():
                child.kill()
                child.join(timeout=0.25)
            if child.is_alive():
                result["error"] = "probe_worker_cleanup_failed"
            else:
                child.close()
        sender.close()
        receiver.close()
    return dict(url=url, collect_start_ns=start, collect_end_ns=time.monotonic_ns(), **result)


def observe_gpu(timeout: float) -> dict[str, Any]:
    start = time.monotonic_ns()
    binary = shutil.which("nvidia-smi")
    if binary is None and Path("/usr/lib/wsl/lib/nvidia-smi").is_file():
        binary = "/usr/lib/wsl/lib/nvidia-smi"
    result: dict[str, Any] = dict(gpus=None, error=None, binary=binary)
    if binary is None:
        result["error"] = "nvidia_smi_not_found"
    else:
        try:
            process = subprocess.run(
                [binary, "--query-gpu=uuid,name,driver_version", "--format=csv,noheader,nounits"],
                capture_output=True,
                text=True,
                timeout=timeout,
                check=True,
            )
            rows = list(csv.reader(process.stdout.splitlines()))
            if not rows or any(len(row) != 3 or any(not x.strip() for x in row) for row in rows):
                raise ValueError("invalid GPU query response")
            result["gpus"] = [
                dict(zip(("uuid", "name", "driver_version"), (v.strip() for v in row), strict=True))
                for row in rows
            ]
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            result["error"] = type(exc).__name__
    return dict(collect_start_ns=start, collect_end_ns=time.monotonic_ns(), **result)


def observe(spec: dict[str, Any], *, timeout: float, max_bytes: int) -> dict[str, Any]:
    spec = validate_spec(spec)
    start = time.monotonic_ns()
    host = None
    host_error = None
    try:
        host = identity()
    except (OSError, ValueError) as exc:
        host_error = type(exc).__name__
    host_end = time.monotonic_ns()
    gpu = observe_gpu(timeout)
    health = fetch_endpoint(spec["base_url"] + "/health", timeout=timeout, max_bytes=max_bytes)
    models = fetch_endpoint(spec["base_url"] + "/v1/models", timeout=timeout, max_bytes=max_bytes)
    return dict(
        clock_id=None if host is None else host["clock_id"],
        host=dict(identity=host, error=host_error, collect_start_ns=start, collect_end_ns=host_end),
        gpu=gpu,
        health=health,
        models=models,
        collect_end_ns=time.monotonic_ns(),
    )


def evaluate(spec: dict[str, Any], observations: dict[str, Any]) -> dict[str, Any]:
    issues: list[str] = []
    host = observations["host"]["identity"]
    boot_match = None if host is None else host["boot_id"] == spec["expected_boot_id"]
    if boot_match is not True:
        issues.append("boot_unavailable" if boot_match is None else "boot_mismatch")
    gpus = observations["gpu"]["gpus"]
    gpu_match = None if gpus is None else any(g["uuid"] == spec["expected_gpu_uuid"] for g in gpus)
    if gpu_match is not True:
        issues.append("gpu_unavailable" if gpu_match is None else "gpu_mismatch")
    health = observations["health"]
    healthy = health["error"] is None and health["http_status"] == 200
    if not healthy:
        issues.append("service_unhealthy_or_unavailable")
    models = observations["models"]
    model_ids = None
    if models["error"] is None and models["http_status"] == 200:
        try:
            document = json.loads(base64.b64decode(models["body_base64"]).decode("utf-8"))
            data = document["data"]
            if not isinstance(data, list) or any(
                not isinstance(item, dict) or not isinstance(item.get("id"), str) or not item["id"]
                for item in data
            ):
                raise ValueError("invalid models data")
            model_ids = [item["id"] for item in data]
        except (ValueError, TypeError, KeyError, UnicodeError):
            issues.append("models_response_invalid")
    model_match = None if model_ids is None else spec["expected_model"] in model_ids
    if model_match is not True:
        issues.append("model_unavailable" if model_match is None else "model_mismatch")
    # A model name and a healthy endpoint do not bind a process/startup domain to this GPU.
    issues.append("instance_identity_unverified")
    return dict(
        schema_version="preflight-1",
        status="not_ready",
        execution_ready=False,
        binding_matches=all(v is True for v in (boot_match, gpu_match, model_match)),
        bindings=dict(boot_matches=boot_match, gpu_matches=gpu_match, model_matches=model_match),
        service_healthy=healthy,
        observed_model_ids=model_ids,
        declared_configuration_key=configuration_key(spec),
        deployment_key=None,
        instance_id=None,
        engine_config_observed=None,
        issues=issues,
        scope="read_only_host_gpu_http_deployment_preflight",
        not_checked=[
            "service_process_identity",
            "engine_startup_configuration",
            "gpu_service_binding",
            "cpu_pool",
            "admission_gate",
            "backend_execution",
            "collection_overhead",
        ],
    )


def require_ready(report: dict[str, Any]) -> None:
    """Fail closed for this version: verified service-instance binding is not implemented."""
    raise RuntimeError("deployment not ready: service-instance binding is not implemented")


def run(
    output: Path, spec: dict[str, Any], *, timeout: float = 2.0, max_bytes: int = 65536
) -> dict[str, Any]:
    # Validate collection policy before creating an output directory or touching the endpoint.
    if not math.isfinite(timeout) or not 0 < timeout <= 60:
        raise ValueError("timeout must be in (0, 60] seconds")
    if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_RESPONSE_BYTES:
        raise ValueError("max_bytes must be an integer in [1, 1048576]")
    spec = validate_spec(spec)
    output.mkdir(parents=True, exist_ok=False)
    (output / "requested-deployment.json").write_text(json.dumps(spec, indent=2) + "\n")
    observations = observe(spec, timeout=timeout, max_bytes=max_bytes)
    report = evaluate(spec, observations)
    (output / "observations.json").write_text(json.dumps(observations, indent=2) + "\n")
    report.update(collection_policy=dict(timeout_s=timeout, max_response_bytes=max_bytes))
    (output / "preflight.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
