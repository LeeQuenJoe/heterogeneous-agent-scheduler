"""Materialize observed fields using the seven-table v1 projection contract."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .contracts import TABLE_SCHEMA, validate_tables
from .projection_evidence import apply_evidence

Record = dict[str, Any]
Attempt = tuple[str, str | int]


VERSION = "1.0.0"
METADATA = {"run_id", "schema_version", "provenance", "missing_reasons"}
FIELDS = {
    table: [field for field in schema["items"]["required"] if field not in METADATA]
    for table, schema in TABLE_SCHEMA["properties"].items()
    if table != "events"
}


def project_tables(
    manifest: Record, events: list[Record], *, directory: Path | None = None
) -> dict[str, list[Record]]:
    run = manifest["run_id"]
    tables: dict[str, list[Record]] = {name: [] for name in (*FIELDS, "events")}

    def source(file: str, line: int | None = None) -> Record:
        return dict(
            file=file, line=line, conversion_version="1.0.1", origin=manifest.get("provenance")
        )

    def new(table: str, raw: Record, provenance: Record) -> Record:
        row = {name: raw.get(name) for name in FIELDS[table]}
        row.update(run_id=run, schema_version=VERSION, provenance=[provenance])
        tables[table].append(row)
        return row

    manifest_source = source("manifest.json")
    identity = manifest.get("identity") or {}
    run_row = new("runs", {**identity, **manifest}, manifest_source)
    run_row.update(start_ns=None, end_ns=None, status=None)
    tasks: dict[str, Record] = {}
    calls: dict[Attempt, Record] = {}
    controls: dict[str, Record] = {}
    edges: set[Attempt] = set()
    reservations: dict[str, tuple[Attempt, Record]] = {}

    def observe(row: Record, name: str, value: Any) -> None:
        if value is None:
            return
        if name == "self_reserved_tokens" and (type(value) is not int or value < 0):
            raise ValueError("invalid_reserved_tokens")
        if row.get(name) is not None and row[name] != value:
            raise ValueError(f"conflicting_observation:{name}")
        row[name] = value

    def task(tid: str | None, provenance: Record) -> Record:
        if tid is None:
            raise ValueError("missing_task_identity")
        if tid not in tasks:
            tasks[tid] = new("tasks", dict(task_id=tid), provenance)
        return tasks[tid]

    for declaration in manifest.get("tasks", []):
        declared_task = new("tasks", declaration, manifest_source)
        declared_task.update(arrival_ns=None, end_ns=None, status=None)
        tasks[declaration["task_id"]] = declared_task
    for decl in manifest.get("calls", []):
        if decl.get("task_id") is not None:
            task(decl["task_id"], manifest_source)
        key = (decl["call_id"], decl["attempt_id"])
        if key in calls:
            raise ValueError("duplicate_declared_attempt")
        declarations = {
            field: decl[field]
            for field in (
                "call_id",
                "attempt_id",
                "task_id",
                "step_id",
                "kind",
                "pool_id",
                "instance_id",
                "input_tokens_declared",
                "max_output_tokens_declared",
                "cores_declared",
                "mem_bytes_declared",
                "io_ms_declared",
                "cpu_work",
            )
            if field in decl
        }
        calls[key] = new("calls", declarations, manifest_source)
        for parent in decl.get("deps", []):
            edge = (parent, key[0])
            if edge not in edges:
                edges.add(edge)
                new(
                    "edges",
                    dict(
                        from_call=parent,
                        to_call=key[0],
                        origin="manifest",
                        dependency_condition="success",
                    ),
                    manifest_source,
                )
    for number, event in enumerate(events, 1):
        if event["run_id"] != run:
            raise ValueError("manifest_event_run_mismatch")
        src = source("events.jsonl", number)
        tables["events"].append(
            {
                **event,
                "envelope_version": event["schema_version"],
                "schema_version": VERSION,
                "provenance": [src],
            }
        )
        data = event["payload"]
        kind = event["type"]
        stamp = event["t_ns"]
        target: dict[str, Any]
        if kind in ("run_started", "run_ended"):
            target = run_row
            if kind == "run_started":
                target.update(start_ns=stamp, initial_controls=data.get("initial_controls"))
            else:
                target.update(end_ns=stamp, status=data.get("status"))
        elif kind in ("task_arrived", "task_ended"):
            target = task(event["task_id"], src)
            target["arrival_ns" if kind == "task_arrived" else "end_ns"] = stamp
            for name in ("template", "logical_trace_id", "trace_id", "arrival_target_ns", "status"):
                if name in data:
                    target[name] = data[name]
        elif kind == "sample_collected":
            new(
                "samples",
                {
                    **data["sample"],
                    **{field: event.get(field) for field in ("task_id", "call_id", "attempt_id")},
                },
                src,
            )
            continue
        elif kind.startswith("control_"):
            request = data.get("request_id")
            if not isinstance(request, str) or not request:
                raise ValueError("missing_control_request_id")
            if request not in controls:
                controls[request] = new("controls", {"request_id": request}, src)
            target = controls[request]
            for field in ("domain", "knob", "old", "new", "version_before", "version_after"):
                if field in data:
                    target[field] = data[field]
            if event.get("reason") is not None:
                target["reason"] = event["reason"]
            if kind in ("control_accepted", "control_rejected"):
                target["accepted"] = kind == "control_accepted"
            if kind != "control_rejected":
                target[kind.removeprefix("control_") + "_ns"] = stamp
        elif event.get("call_id") is not None:
            key = (event["call_id"], event["attempt_id"])
            if key not in calls:
                calls[key] = new("calls", event, src)
            target = calls[key]
            observe(target, "task_id", event.get("task_id"))
            rid = event.get("reservation_id")
            if kind == "reserve":
                if not isinstance(rid, str) or not rid or rid in reservations:
                    raise ValueError("invalid_or_duplicate_reservation")
                reservations[rid] = (key, data)
                observe(target, "self_reserved_tokens", data["resources"].get("kv_tokens"))
            elif kind in ("admitted", "release") and rid is not None:
                if rid not in reservations or reservations[rid][0] != key:
                    raise ValueError("reservation_attempt_mismatch")
                reserved = reservations[rid][1]
                if kind == "admitted" and target["kind"] == "cpu":
                    before = reserved.get("ledger_before")
                    observed = data.get("ledger_before")
                    if observed is not None and before is not None and observed != before:
                        raise ValueError("conflicting_cpu_ledger")
                    ledger = observed if observed is not None else before
                    if ledger is not None:
                        observe(target, "admission_snapshot", {"ledger": ledger})
            for field in (
                "input_tokens_declared max_output_tokens_declared max_output_tokens_applied "
                "input_tokens_actual output_tokens_actual cores_declared mem_bytes_declared "
                "cpu_work cpu_usage_us mem_peak_bytes io_ms_declared max_tokens_control_version"
            ).split():
                if field in data:
                    target[field] = data[field]
            for field in (
                "kind",
                "pool_id",
                "instance_id",
                "admission_snapshot",
                "self_reserved_tokens",
                "self_reserved_cores",
                "self_reserved_mem_bytes",
            ):
                observe(target, field, data.get(field))
            usage = data.get("usage")
            if isinstance(usage, dict):
                for usage_source, field in (
                    ("prompt_tokens", "input_tokens_actual"),
                    ("completion_tokens", "output_tokens_actual"),
                ):
                    value = usage.get(usage_source)
                    if type(value) is int and value >= 0:
                        target[field] = value
            times = target["timestamp_sources"] or {}
            if kind in ("ready", "admitted", "sent", "first_output", "end", "reconcile"):
                field = "reconciled_ns" if kind == "reconcile" else kind + "_ns"
                target[field] = stamp
                times[field] = dict(clock_id=event["clock_id"], event_id=event["event_id"])
            if kind in ("backend_end", "end", "reconcile") and data.get("terminal_known") is True:
                for field, clock_field, projected in (
                    ("confirmation_received_ns", "confirmation_clock_id", "backend_confirmed_ns"),
                    ("backend_confirmed_ns", "backend_confirmed_clock_id", "backend_confirmed_ns"),
                    ("backend_actual_end_ns", "backend_actual_end_clock_id", "backend_end_ns"),
                    ("backend_end_ns", "backend_end_clock_id", "backend_end_ns"),
                ):
                    observed = data.get(field)
                    domain = data.get(clock_field)
                    if (
                        field == "backend_confirmed_ns"
                        and domain is None
                        and data.get("source") == "complete_nonstreaming_http_response"
                    ):
                        domain = event["clock_id"]
                    if observed is not None and domain:
                        target[projected] = observed
                        times[projected] = dict(
                            clock_id=domain, event_id=event["event_id"], source=field
                        )
            if times:
                target["timestamp_sources"] = times
            if kind == "end":
                target.update(
                    status=data.get("status"),
                    error=data.get("error"),
                    cancel_confirmed=data.get("cancel_confirmed"),
                )
            if kind == "reconcile":
                target["reconciled_status"] = data.get("status")
            if kind == "unknown":
                target["terminal_known"] = False
            elif "terminal_known" in data:
                target["terminal_known"] = data["terminal_known"]
            if kind == "admitted":
                target["control_version"] = event.get("control_version")
        else:
            continue
        if src not in target["provenance"]:
            target["provenance"].append(src)
    if run_row["end_ns"] is None:
        run_row["status"] = "interrupted"
    apply_evidence(tables, manifest, directory)
    for name, rows in tables.items():
        if name != "events":
            for row in rows:
                row["missing_reasons"] = {
                    field: "no_recorded_value" for field, value in row.items() if value is None
                }
    errors = validate_tables(tables)
    if errors:
        raise ValueError(", ".join(errors))
    return tables


def project_run(directory: Path | str) -> dict[str, list[Record]]:
    directory = Path(directory)
    rows = []
    with (directory / "events.jsonl").open("rb") as stream:
        for line in stream:
            if not line.endswith(b"\n"):
                raise ValueError("incomplete_event_tail")
            rows.append(json.loads(line))
    return project_tables(
        json.loads((directory / "manifest.json").read_text()), rows, directory=directory
    )
