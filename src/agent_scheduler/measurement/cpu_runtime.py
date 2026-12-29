"""Bounded CPU workloads in a fresh user-systemd service and verified cgroup v2."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from .collector import Collector
from .resource_probe import identity
from .validate_run import validate_run

MODES = ("ok", "error", "cancel", "freeze")
CGROUP = Path("/sys/fs/cgroup")
MEMORY_BYTES = 128 * 1024**2


def read_cgroup_sample(group: Path, clock_id: str, sequence: int) -> dict[str, Any]:
    start = time.monotonic_ns()
    metrics: dict[str, int | None] = {}
    errors = []
    contents: dict[str, str] = {}
    for name, source, field in (
        ("cpu_usage_usec", "cpu.stat", "usage_usec"),
        ("cpu_throttled_usec", "cpu.stat", "throttled_usec"),
        ("cpu_user_usec", "cpu.stat", "user_usec"),
        ("cpu_system_usec", "cpu.stat", "system_usec"),
        ("cpu_periods", "cpu.stat", "nr_periods"),
        ("cpu_throttled_periods", "cpu.stat", "nr_throttled"),
        ("memory_current_bytes", "memory.current", None),
        ("memory_peak_bytes", "memory.peak", None),
        ("frozen", "cgroup.events", "frozen"),
        ("populated", "cgroup.events", "populated"),
    ):
        try:
            if source not in contents:
                contents[source] = (group / source).read_text()
            raw = contents[source]
            if field:
                raw = dict(line.split() for line in raw.splitlines())[field]
            value = int(raw)
            if value < 0:
                raise ValueError("negative cgroup counter")
            metrics[name] = value
        except (OSError, ValueError, KeyError) as exc:
            metrics[name] = None
            errors.append(dict(source=source, metric=name, error=str(exc)))
    return dict(
        clock_id=clock_id,
        collection_seq=sequence,
        pool_id=group.name,
        instance_id=None,
        scope="cpu_cgroup",
        collect_start_ns=start,
        collect_end_ns=time.monotonic_ns(),
        source_observed_ns=None,
        source_seq=None,
        metrics=metrics,
        metric_validity={k: v is not None for k, v in metrics.items()},
        valid=not errors,
        errors=errors,
    )


async def _systemctl(action: str, unit: str) -> None:
    p = await asyncio.create_subprocess_exec(
        "systemctl",
        "--user",
        action,
        unit,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, err = await asyncio.wait_for(p.communicate(), 4)
    finally:
        if p.returncode is None:
            p.kill()
            await p.wait()
    if p.returncode:
        raise RuntimeError(f"{action} {unit}: {err.decode().strip()}")


async def run_cpu_attempt(
    emit: Any,
    *,
    clock_id: str,
    task_id: str,
    call_id: str,
    attempt_id: int = 0,
    mode: str = "ok",
    work: str = "bounded_loop",
    document: str | None = None,
    corpus: str | None = None,
    cpu_quota: int = 50,
    control_version: int = 0,
) -> dict[str, Any]:
    """Emit after admission. Caller owns reservation, release and the task/run envelope.

    emit takes a complete event dict and returns a collector receipt with event_id.
    On adapter errors the caller must retain the reservation pending reconciliation.
    """
    if mode not in MODES or clock_id != identity()["clock_id"]:
        raise ValueError("local monotonic clock and a supported CPU mode required")
    if (document is not None) != (work == "document") or (
        document is not None and (not document.strip() or len(document.encode()) > 12000)
    ):
        raise ValueError("invalid document input")
    if corpus is not None and (document is None or len(corpus.encode()) > 256000):
        raise ValueError("expected a bounded reference corpus for document analysis")
    if work not in ("bounded_loop", "compile_test", "parse", "document") or cpu_quota not in (
        50,
        100,
    ):
        raise ValueError("unsupported CPU workload or quota")
    unit = f"measurement-cpu-{uuid.uuid4().hex}.service"
    sequence = 0

    async def event(
        kind: str, payload: dict[str, Any], stamp: int | None = None, cause: str | None = None
    ) -> Any:
        if emit is None:
            return {"event_id": None}
        return await emit(
            dict(
                type=kind,
                payload=payload,
                t_ns=time.monotonic_ns() if stamp is None else stamp,
                clock_id=clock_id,
                task_id=task_id,
                call_id=call_id,
                attempt_id=attempt_id,
                control_version=control_version,
                caused_by_event_id=cause,
            )
        )

    dispatch_ns = time.monotonic_ns()
    proc = await asyncio.create_subprocess_exec(
        "systemd-run",
        "--user",
        "--quiet",
        "--pipe",
        "--wait",
        "--collect",
        f"--unit={unit}",
        "-p",
        f"CPUQuota={cpu_quota}%",
        "-p",
        "CPUQuotaPeriodSec=100ms",
        "-p",
        "MemoryMax=128M",
        "-p",
        "RuntimeMaxSec=12s",
        sys.executable,
        "-I",
        "-S",
        str(Path(__file__).with_name("cpu_tools.py").resolve()),
        {"error": "23", "cancel": "cancel"}.get(mode, "0"),
        work,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdin and proc.stdout and proc.stderr
    err_reader = proc.stderr
    reader = proc.stdout
    writer = proc.stdin

    async def receipt(phase: str) -> dict[str, Any]:
        line = await reader.readline()
        if not line:
            raise RuntimeError(
                f"missing CPU worker {phase} receipt: " + (await err_reader.read()).decode().strip()
            )
        data: dict[str, Any] = json.loads(line)
        if data["phase"] != phase or not dispatch_ns <= data["t_ns"] <= time.monotonic_ns():
            raise ValueError("invalid CPU worker receipt")
        return data

    sample_event_id: str | None = None

    async def sample() -> dict[str, Any]:
        nonlocal sequence, sample_event_id
        sequence += 1
        data = await asyncio.to_thread(read_cgroup_sample, group, clock_id, sequence)
        snapshot_receipt = await event("sample_collected", {"sample": data}, data["collect_end_ns"])
        sample_event_id = snapshot_receipt["event_id"]
        if not data["valid"]:
            raise RuntimeError(f"invalid cgroup sample: {data['errors']}")
        return data

    async def control(action: str, expected: int) -> None:
        nonlocal control_version
        control_version += 1
        payload = dict(action=action, unit=unit, pid=pid, request_id=f"{unit}:{control_version}")
        requested = await event("control_requested", payload)
        await _systemctl("freeze" if expected else "thaw", unit)
        accepted = await event("control_accepted", payload, cause=requested["event_id"])
        observed = await sample()
        if observed["metrics"]["frozen"] != expected or observed["metrics"]["populated"] != 1:
            raise RuntimeError("kernel freeze state disagrees with request")
        await event(
            "control_effective",
            dict(**payload, frozen=expected, sample_seq=sequence),
            cause=accepted["event_id"],
        )

    try:
        async with asyncio.timeout(10):
            attached = await receipt("attached")
            pid = int(attached["pid"])
            records = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
            relative = next(line[3:] for line in records if line.startswith("0::/"))
            group = CGROUP / relative.lstrip("/")
            if group.name != unit or str(pid) not in (group / "cgroup.procs").read_text().split():
                raise RuntimeError("CPU worker membership mismatch")
            cpu_max = (group / "cpu.max").read_text().split()
            memory_max = int((group / "memory.max").read_text())
            if cpu_max != [str(cpu_quota * 1000), "100000"] or memory_max != MEMORY_BYTES:
                raise RuntimeError("CPU worker limits mismatch")
            await event(
                "sent",
                dict(
                    unit=unit,
                    pid=pid,
                    cgroup_path=relative,
                    cpu_max=" ".join(cpu_max),
                    memory_max_bytes=memory_max,
                    worker_receipt_ns=attached["t_ns"],
                    membership_verified=True,
                ),
                dispatch_ns,
            )
            initial = await sample() if emit is not None else None
            writer.write(b"go\n")
            if document is not None:
                raw = document if corpus is None else dict(document=document, corpus=corpus)
                writer.write((json.dumps(raw, ensure_ascii=False) + "\n").encode())
            await writer.drain()
            running = await receipt("running")
            work_result = None
            if mode == "freeze":
                await control("freeze", 1)
                await control("resume", 0)
            if mode == "cancel":
                control_version += 1
                requested = await event(
                    "control_requested",
                    dict(action="cancel", pid=pid, request_id=f"{unit}:{control_version}"),
                )
                await _systemctl("kill", unit)
                cancelled = await receipt("sigterm_received")
                accepted = await event(
                    "control_accepted",
                    dict(action="cancel", pid=pid, request_id=f"{unit}:{control_version}"),
                    cause=requested["event_id"],
                )
            else:
                computed = await receipt("computed")
                work_result = computed["work_result"]
                if document is not None:
                    ends = work_result.get("ends")
                    if not (
                        isinstance(ends, list)
                        and 1 <= len(ends) <= 8
                        and ends[-1] == len(document)
                        and all(
                            type(x) is int and 0 < x - y <= 480 for y, x in zip([0, *ends], ends)
                        )
                    ):
                        raise RuntimeError("CPU document offsets mismatch")
                    expected_result: dict[str, Any] = dict(
                        ends=ends, sha256=hashlib.sha256(document.encode()).hexdigest()
                    )
                    if corpus is not None:
                        related = work_result.get("related")
                        if not isinstance(related, list) or len(related) != len(ends):
                            raise RuntimeError("reference count mismatch")
                        expected_result["related"] = related
                else:
                    expected_result = {
                        "parse": {"pages": 1500, "scheduling_count": 36000},
                        "compile_test": {"assertions_passed": 3},
                        "bounded_loop": {},
                    }[work]
                if computed["pid"] != pid or work_result != expected_result:
                    raise RuntimeError("CPU worker result mismatch")
            # The worker is blocked on finish, so the dedicated cgroup still exists.
            # Include worker startup and descendants, excluding final teardown.
            accounting: dict[str, Any] = {}
            if initial is not None:
                final = await sample()
                counters = final["metrics"]
                if counters["populated"] != 1 or counters["frozen"] != 0:
                    raise RuntimeError("unexpected worker state at pre-exit sample")
                initial_metrics = initial["metrics"]
                delta = {}
                for metric in (
                    "cpu_usage_usec",
                    "cpu_user_usec",
                    "cpu_system_usec",
                    "cpu_throttled_usec",
                    "cpu_periods",
                    "cpu_throttled_periods",
                ):
                    delta[metric] = counters[metric] - initial_metrics[metric]
                    if delta[metric] < 0:
                        raise RuntimeError("cgroup counter regressed")
                accounting = dict(
                    cpu_usage_us=counters["cpu_usage_usec"],
                    mem_peak_bytes=counters["memory_peak_bytes"],
                    cpu_accounting=dict(
                        scope="cgroup_through_pre_exit",
                        sample_seq=sequence,
                        sample_event_id=sample_event_id,
                        initial_sample_seq=initial["collection_seq"],
                        clock_id=clock_id,
                        collect_start_ns=final["collect_start_ns"],
                        collect_end_ns=final["collect_end_ns"],
                        counters=counters,
                        go_to_pre_exit_delta=delta,
                    ),
                )
            writer.write(b"finish\n")
            await writer.drain()
            code = await proc.wait()
            while group.exists():
                await asyncio.sleep(0.01)
            expected_exit = {"ok": (0,), "freeze": (0,), "error": (23,), "cancel": (42,)}[mode]
            if code not in expected_exit:
                raise RuntimeError(f"unexpected systemd-run exit code {code} for {mode}")
            status = {"cancel": "cancelled", "error": "error"}.get(mode, "ok")
            if mode == "cancel":
                await event(
                    "control_effective",
                    dict(
                        action="cancel",
                        request_id=f"{unit}:{control_version}",
                        pid=pid,
                        launcher_exit_code=code,
                        worker_signal_receipt_ns=cancelled["t_ns"],
                    ),
                    cause=accepted["event_id"],
                )
            confirmed_ns = time.monotonic_ns()
            evidence = await event(
                "backend_end",
                dict(
                    status=status,
                    terminal_known=True,
                    source="systemd_run_wait",
                    backend_actual_end_ns=None,
                    backend_actual_end_clock_id=None,
                    confirmation_received_ns=confirmed_ns,
                    confirmation_clock_id=clock_id,
                    launcher_exit_code=code,
                    cgroup_removed=True,
                    unit=unit,
                    pid=pid,
                    work=work,
                    work_result=work_result,
                    worker_started_ns=running["t_ns"],
                    **(
                        {"worker_computed_ns": computed["t_ns"]}
                        if corpus is not None and mode != "cancel"
                        else {}
                    ),
                    **accounting,
                ),
            )
            end = await event(
                "end",
                dict(
                    status=status,
                    terminal_known=True,
                    error={"code": "worker_exit_23"} if mode == "error" else None,
                    cancel_confirmed=True if mode == "cancel" else None,
                ),
                cause=evidence["event_id"],
            )
            return dict(
                status=status,
                event_id=evidence["event_id"],
                work_result=work_result,
                end_event_id=end["event_id"],
                unit=unit,
                pid=pid,
                cgroup_path=relative,
                confirmed_ns=confirmed_ns,
                control_version=control_version,
                **accounting,
            )
    finally:
        writer.close()
        if proc.returncode is None:
            try:
                await _systemctl("stop", unit)
            finally:
                if proc.returncode is None:
                    try:
                        await asyncio.wait_for(proc.wait(), 2)
                    except TimeoutError:
                        proc.kill()
                        await proc.wait()


async def run(output: Path, mode: str = "ok") -> dict[str, Any]:
    if mode not in MODES:
        raise ValueError("unsupported mode")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    ident = identity()
    clock = ident["clock_id"]
    run_id = f"cpu-{uuid.uuid4().hex}"
    attempt: dict[str, Any] = dict(task_id="t1", call_id="c1", attempt_id=0)
    manifest = dict(
        run_id=run_id,
        clock_id=clock,
        identity=ident,
        provenance="real_cpu_cgroup",
        mode=mode,
        calls=[dict(**attempt, kind="cpu", deps=[])],
        performance_evidence=False,
    )
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    collector = await Collector(output / "events.jsonl", run_id, clock).start()

    async def emit(kind: str, payload: dict[str, Any], **fields: Any) -> Any:
        return await collector.emit(
            dict(type=kind, t_ns=time.monotonic_ns(), clock_id=clock, payload=payload, **fields)
        )

    resources = {"cpu_slots": 1}
    try:
        await emit("run_started", dict(config=manifest, initial_controls={"version": 0}))
        await emit("task_arrived", dict(template="bounded_cpu"), task_id="t1")
        await emit("ready", dict(kind="cpu", deps=[]), **attempt, control_version=0)
        await emit(
            "reserve",
            dict(resources=resources, ledger_before={"cpu_slots": 0}),
            **attempt,
            reservation_id="r1",
            control_version=0,
        )
        await emit("admitted", {}, **attempt, reservation_id="r1", control_version=0)
        result = await run_cpu_attempt(collector.emit, clock_id=clock, mode=mode, **attempt)
        await emit(
            "release",
            dict(resources=resources),
            reservation_id="r1",
            **attempt,
            control_version=result["control_version"],
            caused_by_event_id=result["event_id"],
        )
        await emit("task_ended", {"status": result["status"]}, task_id="t1")
        await emit("run_ended", dict(status="complete", ledger={}))
    finally:
        await collector.close()
    return dict(validate_run(output), output=str(output))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--mode", choices=MODES, default="ok")
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.output, args.mode)), indent=2))
