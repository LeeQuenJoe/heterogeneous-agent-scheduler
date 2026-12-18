"""Offline reconstruction of observed collector lifecycles and Perfetto tracks."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

from .projection import project_tables
from .validate_events import validate_decisions, validate_events

Row = dict[str, Any]


def reconstruct(
    manifest: Row, rows: list[Row], *, directory: Path | None = None
) -> tuple[Row, Row]:
    tables = project_tables(manifest, rows, directory=directory)
    clock = (manifest.get("identity") or {}).get("clock_id")
    if clock is None and rows:
        clock = rows[0]["clock_id"]
    indexed = {e["event_id"]: e for e in rows}
    if len(indexed) != len(rows):
        raise ValueError("duplicate event_id")
    trace: list[Row] = []
    tids: dict[str, int] = {}
    gaps: list[Row] = []
    waits: dict[str, Row] = {}
    balances: dict[str, dict[str, float]] = {}
    totals: dict[str, float] = defaultdict(float)
    ledger: list[Row] = []
    samples: list[Row] = []
    controls: list[Row] = []
    dependencies: list[Row] = []
    arrivals: dict[str, Row] = {}
    dispatched: dict[tuple[str, Any], Row] = {}
    observed_waits: dict[str, Row] = {}
    unknown: dict[tuple[str, Any], str] = {}
    successful: dict[tuple[str, Any], str] = {}
    decls = manifest.get("calls", [])
    declared = {(d["call_id"], d["attempt_id"]): d for d in decls}
    trace.append(dict(name="process_name", ph="M", pid=1, tid=0, args={"name": "Collector"}))

    def gap(reason: str, **detail: Any) -> None:
        gaps.append(dict(reason=reason, **detail))

    def lane(label: str) -> int:
        if label not in tids:
            tids[label] = len(tids) + 1
            trace.append(
                dict(name="thread_name", ph="M", pid=1, tid=tids[label], args={"name": label})
            )
        return tids[label]

    def track(e: Row) -> str:
        if e.get("call_id") is not None:
            return f"{e['task_id']} / {e['call_id']} [{e['attempt_id']}]"
        return str(e.get("task_id") or "Run")

    def emit(e: Row, name: str, tid: str, phase: str, args: Row, **extra: Any) -> None:
        if e["clock_id"] == clock and clock is not None:
            trace.append(
                dict(
                    name=name,
                    ph=phase,
                    pid=1,
                    tid=lane(tid),
                    ts=e["t_ns"] / 1000,
                    args=args,
                    **extra,
                )
            )

    def interval(a: Row, b: Row, name: str, label: str) -> int | None:
        if not a["clock_id"] or a["clock_id"] != b["clock_id"] or b["t_ns"] < a["t_ns"]:
            gap("incomparable_interval", start=a["event_id"], end=b["event_id"])
            return None
        duration = int(b["t_ns"] - a["t_ns"])
        emit(
            a,
            name,
            label,
            "X",
            dict(start=a["event_id"], end=b["event_id"]),
            dur=duration / 1000,
            cat="lifecycle",
        )
        return duration

    flow_id = 0

    def flow(a: Row, b: Row, name: str) -> None:
        nonlocal flow_id
        if a["clock_id"] != b["clock_id"] or a["t_ns"] > b["t_ns"]:
            return
        flow_id += 1
        args = dict(source=a["event_id"], target=b["event_id"])
        emit(a, name, track(a), "s", args, cat=name, id=flow_id)
        emit(b, name, track(b), "f", args, cat=name, id=flow_id, bp="e")

    def counter(e: Row, name: str, value: float) -> None:
        # Chrome counters are grouped by process and name, independent of tid.
        emit(e, name, "Counters", "C", {"value": value}, cat="measurement")

    for e in rows:
        typ, p, eid = e["type"], e["payload"], e["event_id"]
        key = (e["call_id"], e["attempt_id"])
        args = dict(
            event_id=eid,
            seq=e["seq"],
            reason=e.get("reason"),
            reservation_id=e.get("reservation_id"),
            caused_by=e.get("caused_by_event_id"),
        )
        if e["clock_id"] != clock:
            gap("event_outside_trace_clock", event_id=eid, clock_id=e["clock_id"])
        if typ == "run_started":
            initial = p.get("initial_controls") or {}
            for knob, value in initial.items():
                if isinstance(value, (int, float)):
                    counter(e, f"control / {knob}", value)
        if typ != "sample_collected":
            emit(e, typ, track(e), "i", {**args, **p}, s="t", cat="journal")
        if typ == "task_arrived":
            arrivals[e["task_id"]] = e
        elif typ == "task_ended" and e["task_id"] in arrivals:
            interval(arrivals[e["task_id"]], e, f"Task {e['task_id']}", track(e))
        elif typ == "sent":
            dispatched[key] = e
        elif typ == "end" and key in dispatched:
            interval(dispatched[key], e, f"{key[0]} / dispatch to client end", track(e))
        if typ in {"unknown", "reconcile", "end"}:
            if typ == "unknown":
                unknown[key] = eid
            if typ == "reconcile":
                proof_id = p.get("evidence_event_id")
                proof = indexed.get(proof_id)
                substantiated = bool(
                    unknown.get(key)
                    and unknown[key] == e.get("caused_by_event_id")
                    and (p.get("evidence") or p.get("evidence_file") or proof_id)
                )
                if proof_id:
                    substantiated = bool(
                        substantiated
                        and proof
                        and indexed[unknown[key]]["seq"] < proof["seq"] < e["seq"]
                        and (proof["call_id"], proof["attempt_id"]) == key
                        and proof["type"] == "backend_end"
                        and proof["payload"].get("terminal_known") is True
                        and proof["payload"].get("status") == p.get("status")
                        and proof["emitted_clock_id"] == e["emitted_clock_id"] == e["clock_id"]
                        and proof["emitted_ns"] <= min(e["emitted_ns"], e["t_ns"])
                    )
                if substantiated and p.get("terminal_known") is True:
                    unknown.pop(key)
                else:
                    gap("unsubstantiated_reconciliation", event_id=eid)
                    unknown.setdefault(key, eid)
            if key not in unknown and p.get("terminal_known") is True and p.get("status") == "ok":
                successful[key] = eid
            else:
                successful.pop(key, None)
        if typ == "wait":
            observed_waits[eid] = e
            waits[eid] = dict(
                wait_event_id=eid,
                task_id=e["task_id"],
                call_id=key[0],
                attempt_id=key[1],
                reason=e.get("reason"),
                wake_event_id=None,
                duration_ns=None,
                cause_event_id=None,
                deps=p.get("deps"),
            )
        elif typ == "wake":
            wait_id = p.get("wait_event_id")
            start = observed_waits.get(wait_id)
            if (
                start
                and (start["task_id"], start["call_id"], start["attempt_id"])
                == (e["task_id"], *key)
                and waits[wait_id]["wake_event_id"] is None
            ):
                duration = interval(start, e, f"Wait / {start.get('reason')}", track(e))
                cause_id = e.get("caused_by_event_id")
                waits[wait_id].update(
                    wake_event_id=eid,
                    wake_reason=e.get("reason"),
                    duration_ns=duration,
                    cause_event_id=cause_id,
                )
                cause = indexed.get(cause_id)
                if cause and cause["seq"] < e["seq"]:
                    flow(cause, e, "wake cause")
                else:
                    gap("wake_cause_unavailable", event_id=eid)
            else:
                gap("unmatched_wake", event_id=eid)
        elif typ == "ready":
            refs = p.get("resolved_parent_attempts") or []
            for parent in declared.get(key, {}).get("deps", p.get("deps", [])):
                ref: Row = next((r for r in refs if r.get("call_id") == parent), {})
                proof = indexed.get(ref.get("evidence_event_id"))
                valid = bool(
                    proof
                    and successful.get((parent, ref.get("attempt_id"))) == proof["event_id"]
                    and proof["emitted_clock_id"] == e["emitted_clock_id"] == e["clock_id"]
                    and proof["emitted_ns"] <= min(e["emitted_ns"], e["t_ns"])
                )
                dependencies.append(
                    dict(
                        parent=parent,
                        parent_attempt=ref.get("attempt_id"),
                        evidence_event_id=ref.get("evidence_event_id"),
                        child=key[0],
                        child_attempt=key[1],
                        ready_event_id=eid,
                        verified=valid,
                    )
                )
                if valid and proof:
                    flow(proof, e, "parent success")
                else:
                    gap("dependency_proof_unavailable", child=key[0], parent=parent, event_id=eid)
        elif typ in {"reserve", "release"}:
            rid = e["reservation_id"]
            amounts = p["resources"]
            if typ == "reserve":
                if rid in balances:
                    raise ValueError(f"duplicate reservation {rid}")
                balances[rid] = {}
            if rid not in balances:
                gap("release_without_reserve", event_id=eid)
                continue
            for resource, amount in amounts.items():
                delta = amount if typ == "reserve" else -amount
                owned = balances[rid].get(resource, 0) + delta
                if owned < 0:
                    raise ValueError(f"negative balance for {rid}/{resource}")
                balances[rid][resource] = owned
                totals[resource] += delta
                counter(e, f"ledger / {resource}", totals[resource])
            ledger.append(
                dict(
                    event_id=eid,
                    t_ns=e["t_ns"],
                    clock_id=e["clock_id"],
                    action=typ,
                    reservation_id=rid,
                    resources=amounts,
                    balance=dict(totals),
                    call_id=key[0],
                    attempt_id=key[1],
                )
            )
        elif typ == "sample_collected":
            sample = p["sample"]
            samples.append(dict(**sample, event_id=eid, call_id=key[0], attempt_id=key[1]))
            stamp = dict(e, clock_id=sample["clock_id"], t_ns=sample["collect_end_ns"])
            if sample["clock_id"] != clock:
                gap("sample_outside_trace_clock", event_id=eid)
            if sample["scope"] == "engine_request_timing":
                emit(
                    stamp,
                    "OTLP phase durations received",
                    track(e),
                    "i",
                    {**args, **sample},
                    s="t",
                    cat="duration observation",
                )
            else:
                for metric, value in sample["metrics"].items():
                    if isinstance(value, (int, float)) and sample.get("metric_validity", {}).get(
                        metric, sample.get("valid")
                    ):
                        label = " / ".join(
                            str(v)
                            for v in (
                                sample["scope"],
                                sample.get("pool_id"),
                                sample.get("instance_id"),
                                metric,
                            )
                            if v
                        )
                        counter(stamp, label, value)
        elif typ.startswith("control_"):
            controls.append(
                dict(
                    event_id=eid,
                    type=typ,
                    t_ns=e["t_ns"],
                    clock_id=e["clock_id"],
                    control_version=e.get("control_version"),
                    **p,
                )
            )
            if typ == "control_effective":
                for field, value in (("version", e.get("control_version")), (p["knob"], p["new"])):
                    if isinstance(value, (int, float)):
                        counter(e, f"control / {field}", value)

    for wait in waits.values():
        cause = indexed.get(wait["cause_event_id"])
        if cause:
            wait["cause"] = {
                k: cause[k]
                for k in ("event_id", "type", "task_id", "call_id", "attempt_id", "reason")
            }
            wait["cause"]["status"] = cause["payload"].get("status")
        if wait["wake_event_id"] is None:
            gap("open_wait", event_id=wait["wait_event_id"])
    for call in tables["calls"]:
        key = (call["call_id"], call["attempt_id"])
        for name in ("backend_end_ns", "end_ns"):
            if call[name] is None:
                gap("unobserved_" + name, call_id=key[0], attempt_id=key[1])
    for task in tables["tasks"]:
        if task["end_ns"] is None:
            gap("unobserved_task_end", task_id=task["task_id"])
    for rid, balance in balances.items():
        if any(balance.values()):
            gap("open_reservation", reservation_id=rid, balance=balance)
    run = tables["runs"][0]
    if run["end_ns"] is None:
        gap("unobserved_run_end")
    # Engine values represent scrape observations, including zero values before/after calls.
    for call in tables["calls"]:
        if call["kind"] != "gpu" or call["sent_ns"] is None or call["end_ns"] is None:
            continue
        sources = call["timestamp_sources"]
        domain = sources["sent_ns"]["clock_id"]
        if domain != sources["end_ns"]["clock_id"]:
            continue
        samples_in_call = [
            sample["event_id"]
            for sample in samples
            if sample["scope"] == "engine"
            and sample["clock_id"] == domain
            and call["sent_ns"]
            <= sample["collect_start_ns"]
            <= sample["collect_end_ns"]
            <= call["end_ns"]
            and sample["metric_validity"].get("kv_usage_fraction")
            and (call["instance_id"] is None or sample["instance_id"] == call["instance_id"])
            and (
                call["pool_id"] is None
                or sample["pool_id"] == call["pool_id"]
                or (
                    call["instance_id"] is not None
                    and manifest.get("gpu_uuid")
                    and sample["pool_id"] == manifest["gpu_uuid"]
                    and any(
                        src["file"] == "hardware-execution-records.json"
                        for src in call["provenance"]
                    )
                )
            )
        ]
        call["engine_kv_sample_ids_within_client_interval"] = samples_in_call
        if not samples_in_call:
            gap(
                "no_engine_kv_scrape_within_client_interval",
                call_id=call["call_id"],
                attempt_id=call["attempt_id"],
            )
    core = validate_events(rows, expected_attempts=list(declared))
    decision_errors = validate_decisions(rows, decls)
    for error in decision_errors:
        gap("decision_validation", detail=error)
    summary = dict(
        run=run,
        trace_clock_id=clock,
        lifecycle_validation=core,
        tasks=tables["tasks"],
        attempts=tables["calls"],
        declared_edges=tables["edges"],
        dependencies=dependencies,
        waits=list(waits.values()),
        ledger=ledger,
        samples=samples,
        controls=controls,
        coverage_gaps=gaps,
        event_count=len(rows),
        event_source="events.jsonl",
    )
    return summary, dict(traceEvents=trace, displayTimeUnit="ms")


def export_run(input_dir: Path | str, output_dir: Path | str) -> Row:
    source, output = Path(input_dir), Path(output_dir)
    manifest = json.loads((source / "manifest.json").read_text())
    rows = []
    incomplete_tail = False
    with (source / "events.jsonl").open("rb") as stream:
        for line in stream:
            if not line.endswith(b"\n"):
                incomplete_tail = True
                break
            rows.append(json.loads(line))
    summary, trace = reconstruct(manifest, rows, directory=source)
    if incomplete_tail:
        summary["coverage_gaps"].append(dict(reason="incomplete_event_tail", line=len(rows) + 1))
    output.mkdir(parents=True, exist_ok=True)
    for name, document in (("summary.json", summary), ("trace.json", trace)):
        (output / name).write_text(json.dumps(document, indent=2, allow_nan=False) + "\n")
    return summary
