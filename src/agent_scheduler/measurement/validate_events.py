"""Core lifecycle/ledger validation; deliberately not a full schema or gate audit."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

Record = dict[str, Any]
Attempt = tuple[str, str | int]


def validate_events(rows: Any, *, expected_attempts: Any = None) -> Any:
    errors = []
    if not isinstance(rows, list) or any(not isinstance(r, dict) for r in rows):
        return {
            "status": "invalid",
            "errors": ["non_object_event"],
            "scope": "core_lifecycle_ledger",
        }
    seqs = [r.get("seq") for r in rows]
    if any(type(s) is not int for s in seqs) or seqs != list(range(1, len(rows) + 1)):
        errors.append("sequence_gap_or_duplicate")
    ids = [r.get("event_id") for r in rows]
    if any(not isinstance(x, str) or not x for x in ids) or len(set(str(x) for x in ids)) != len(
        ids
    ):
        errors.append("invalid_or_duplicate_event_id")
    if (
        any(not isinstance(r.get("run_id"), str) or not r.get("run_id") for r in rows)
        or len({str(r.get("run_id")) for r in rows}) != 1
    ):
        errors.append("mixed_or_missing_run")
    if not rows or rows[0].get("type") != "run_started":
        errors.append("missing_run_started")
    ended = bool(rows and rows[-1].get("type") == "run_ended")
    if sum(r.get("type") == "run_started" for r in rows) != 1:
        errors.append("run_started_count")
    if sum(r.get("type") == "run_ended" for r in rows) > 1 or any(
        r.get("type") == "run_ended" for r in rows[:-1]
    ):
        errors.append("run_ended_not_unique_last")
    calls: dict[Any, Any] = {}
    reserves: dict[str, Any] = {}
    evidence: dict[str, Any] = {}
    phase_order = ("ready", "admitted", "sent", "first_output", "backend_end")

    def state(key: Any) -> Any:
        return calls.setdefault(
            key,
            {
                "ends": 0,
                "ready": False,
                "known": False,
                "unknown": False,
                "times": {},
                "last_phase": -1,
                "backend_status": None,
                "last_unknown_position": -1,
            },
        )

    for position, row in enumerate(rows):
        typ, payload = row.get("type"), row.get("payload", {})
        if not isinstance(payload, dict):
            errors.append("payload_not_object")
            continue
        if typ == "collector_overflow":
            errors.append("collector_overflow")
        call_id = row.get("call_id")
        if call_id is None:
            if typ in (*phase_order, "end", "unknown", "reconcile", "reserve", "release"):
                errors.append("call_event_missing_call_id")
            continue
        attempt = row.get("attempt_id")
        if not isinstance(call_id, str) or attempt is None or type(attempt) not in (str, int):
            errors.append("invalid_call_identity")
            continue
        key = (call_id, attempt)
        s = state(key)
        clock, t = row.get("clock_id"), row.get("t_ns")
        if not isinstance(clock, str) or not clock or type(t) is not int or t < 0:
            errors.append(f"invalid_time:{key}")
            continue
        if s["ends"] and typ in (
            "ready",
            "admitted",
            "sent",
            "first_output",
            "io_started",
            "reserve",
        ):
            errors.append(f"execution_after_end:{key}:{typ}")
        if typ == "ready":
            if s["ready"]:
                errors.append(f"duplicate_ready:{key}")
            s["ready"] = True
        elif typ in (*phase_order[1:], "reserve", "unknown", "end") and not s["ready"]:
            errors.append(f"before_ready:{key}:{typ}")
        if typ in phase_order:
            phase = phase_order.index(typ)
            if phase < s["last_phase"]:
                errors.append(f"phase_receipt_order:{key}:{typ}")
            s["last_phase"] = max(s["last_phase"], phase)
            if typ in s["times"]:
                errors.append(f"duplicate_phase:{key}:{typ}")
            for prior in phase_order[: phase_order.index(typ)]:
                if prior in s["times"]:
                    pc, pt = s["times"][prior]
                    if pc == clock and pt > t:
                        errors.append(f"time_order:{key}:{prior}:{typ}")
            s["times"][typ] = (clock, t)
        if typ == "backend_end":
            if payload.get("terminal_known") is not True or payload.get("status") not in (
                "ok",
                "error",
                "cancelled",
                "rejected",
            ):
                errors.append(f"invalid_backend_confirmation:{key}")
            elif not s["unknown"]:
                s["known"] = True
                s["backend_status"] = payload["status"]
        if typ == "unknown":
            s["unknown"] = True
            s["known"] = False
            s["last_unknown_position"] = position
        if typ == "reconcile":
            if not s["unknown"]:
                errors.append(f"reconcile_without_unknown:{key}")
            if payload.get("terminal_known") is True:
                if payload.get("status") not in ("ok", "error", "cancelled", "rejected"):
                    errors.append(f"invalid_reconcile_status:{key}")
                else:
                    s["known"] = True
                    s["unknown"] = False
            else:
                s["known"] = False
        if typ == "end":
            s["ends"] += 1
            if s["ends"] > 1:
                errors.append(f"duplicate_end:{key}")
            status = payload.get("status")
            known = payload.get("terminal_known")
            if (
                status not in ("ok", "error", "cancelled", "rejected", "unknown")
                or type(known) is not bool
            ):
                errors.append(f"invalid_end:{key}")
            if (status == "unknown") != (known is False):
                errors.append(f"end_knowledge_status_mismatch:{key}")
            if s["backend_status"] is not None and known is True and s["backend_status"] != status:
                errors.append(f"conflicting_terminal_status:{key}")
            if known is True and status != "unknown" and not s["unknown"]:
                s["known"] = True
            elif known is False or status == "unknown":
                s["known"] = False
                s["unknown"] = True
                s["last_unknown_position"] = position
            else:
                errors.append(f"end_claims_unknown_resolved_without_reconcile:{key}")
            for phase, (pc, pt) in s["times"].items():
                if pc == clock and pt > t:
                    errors.append(f"time_order:{key}:{phase}:end")
        if (
            typ in ("backend_end", "end", "reconcile")
            and s["known"]
            and payload.get("terminal_known") is True
        ):
            eid = row.get("event_id")
            if isinstance(eid, str):
                evidence[eid] = {
                    "owner": key,
                    "position": position,
                    "clock_id": clock,
                    "t_ns": t,
                    "receipt_clock": row.get("emitted_clock_id"),
                    "receipt": row.get("emitted_ns"),
                }
        if typ in ("reserve", "release"):
            rid, resources = row.get("reservation_id"), payload.get("resources")
            if (
                not isinstance(rid, str)
                or not rid
                or not isinstance(resources, dict)
                or not resources
            ):
                errors.append(f"invalid_reservation:{key}")
                continue
            if any(
                not isinstance(n, str)
                or type(v) not in (int, float)
                or not (type(v) is int or math.isfinite(v))
                or v < 0
                for n, v in resources.items()
            ):
                errors.append(f"invalid_resource_amount:{key}")
                continue
            if typ == "reserve":
                if rid in reserves:
                    errors.append(f"duplicate_reservation:{rid}")
                else:
                    reserves[rid] = {"owner": key, "balance": dict(resources)}
            else:
                r = reserves.get(rid)
                if r is None:
                    errors.append(f"release_without_reserve:{rid}")
                    continue
                if r["owner"] != key:
                    errors.append(f"wrong_reservation_owner:{rid}")
                    continue
                if not s["known"]:
                    errors.append(f"release_before_terminal_confirmation:{rid}")
                cause = row.get("caused_by_event_id")
                proof = evidence.get(cause) if isinstance(cause, str) else None
                if proof is None:
                    errors.append(f"release_missing_prior_terminal_evidence:{rid}")
                elif proof["owner"] != key:
                    errors.append(f"release_evidence_wrong_attempt:{rid}")
                elif proof["position"] <= s["last_unknown_position"]:
                    errors.append(f"release_evidence_predates_unknown:{rid}")
                elif (
                    proof["receipt"] is not None
                    and row.get("emitted_ns") is not None
                    and (
                        proof["receipt_clock"] != row.get("emitted_clock_id")
                        or proof["receipt"] > row["emitted_ns"]
                        or (proof["receipt_clock"] == clock and proof["receipt"] > t)
                    )
                ):
                    errors.append(f"release_before_evidence_receipt:{rid}")
                elif proof["clock_id"] == clock and proof["t_ns"] > t:
                    errors.append(f"release_before_evidence_time:{rid}")
                for name, amount in resources.items():
                    if name not in r["balance"] or amount > r["balance"].get(name, 0):
                        errors.append(f"over_release:{rid}:{name}")
                    else:
                        r["balance"][name] -= amount
    pending = [list(k) for k, s in calls.items() if s["ends"] != 1 or not s["known"]]
    balances = {
        rid: r["balance"]
        for rid, r in reserves.items()
        if any(v != 0 for v in r["balance"].values())
    }
    missing = []
    if expected_attempts is not None:
        missing = [list(k) for k in expected_attempts if tuple(k) not in calls]
        if ended and missing:
            errors.append("missing_declared_attempts")
    if ended and pending:
        errors.append("unresolved_calls_at_run_end")
    if ended and balances:
        errors.append("unreleased_resources_at_run_end")
    return {
        "status": "invalid" if errors else ("passed_core" if ended else "interrupted"),
        "scope": "core_lifecycle_ledger",
        "errors": errors,
        "event_count": len(rows),
        "call_count": len(calls),
        "unresolved_attempts": pending,
        "remaining_reservations": balances,
        "missing_declared_attempts": missing,
        "not_checked": [
            "full_schema",
            "dependency_edges",
            "admission_snapshots",
            "control_versions",
            "fcfs",
            "cpu_freeze_resume",
            "real_backend",
        ],
    }


def validate_file(path: Any) -> Any:
    from .collector import inspect_log

    structural = inspect_log(path)
    rows = []
    for line in Path(path).read_bytes().splitlines(keepends=True):
        if not line.endswith(b"\n"):
            break
        try:
            rows.append(json.loads(line))
        except (ValueError, UnicodeDecodeError):
            pass
    result = validate_events(rows)
    if structural["errors"]:
        result["errors"] += structural["errors"]
        result["status"] = "invalid"
    result["structural"] = structural
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    result = validate_file(args.path)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(0 if result["status"] == "passed_core" else 1)


def validate_decisions(rows: list[Record], declarations: list[Record]) -> list[str]:
    """Replay evidence visible before each decision in the collector receipt clock."""
    errors: list[str] = []
    deps: dict[Attempt, list[str]] = {}
    owners: dict[str, list[Attempt]] = {}
    for call in declarations:
        key = (call["call_id"], call["attempt_id"])
        owners.setdefault(key[0], []).append(key)
        deps[key] = call.get("deps", [])
    parents: dict[Attempt, list[str]] = {}
    graph: dict[str, set[str]] = {}
    for key, declared in deps.items():
        parents[key] = []
        graph.setdefault(key[0], set())
        if not isinstance(declared, list):
            errors.append("dependencies_not_list")
            continue
        for dep in declared:
            if not isinstance(dep, str) or dep not in owners or dep in parents[key]:
                errors.append(f"invalid_dependency:{key}")
                continue
            parents[key].append(dep)
            graph[key[0]].add(dep)
    from graphlib import CycleError, TopologicalSorter

    try:
        tuple(TopologicalSorter(graph).static_order())
    except CycleError:
        errors.append("manifest_dependency_cycle")
    task_for = {(item["call_id"], item["attempt_id"]): item.get("task_id") for item in declarations}

    def visible(proof: Record, decision: Record) -> bool:
        return bool(
            proof["emitted_clock_id"] == decision["emitted_clock_id"]
            and proof["emitted_ns"] <= decision["emitted_ns"]
            and proof["emitted_clock_id"] == decision["clock_id"]
            and proof["emitted_ns"] <= decision["t_ns"]
        )

    prior_events: dict[str, Record] = {}
    last_unknown_event: dict[Attempt, str] = {}
    successes: dict[Attempt, Record] = {}
    unknown: set[Attempt] = set()
    samples: dict[str, Record] = {}
    ledger: dict[str, Record] = {}
    resource_limits: dict[str, int] = {}
    caps: dict[Attempt, int] = {}
    effective = None
    effective_receipt = None
    token_cap = None
    declared_caps = {}
    cap_version = None
    requested: dict[str, Record] = {}
    accepted = set()
    inflight_changed = False
    pending_inflight: set[str] = set()
    rejected = set()
    applied = set()
    for row in rows:
        kind, payload = row["type"], row["payload"]
        key = (row["call_id"], row["attempt_id"])
        rid = row["reservation_id"]
        if key in task_for and task_for[key] is not None and row.get("task_id") != task_for[key]:
            errors.append(f"manifest_task_owner_mismatch:{key}")
        if kind == "ready":
            if any(attempt[0] == key[0] and attempt != key for attempt in unknown):
                errors.append(f"retry_while_unknown:{key}")
            declared_caps[key] = payload.get("max_output_tokens_declared")
            refs = payload.get("resolved_parent_attempts")
            expected = parents.get(key, [])
            if "deps" in payload and payload["deps"] != expected:
                errors.append(f"ready_manifest_dependency_mismatch:{key}")
            if expected and (not isinstance(refs, list) or len(refs) != len(expected)):
                errors.append(f"dependency_evidence_missing:{key}")
            resolved = set()
            for ref in refs if isinstance(refs, list) else []:
                if (
                    not isinstance(ref, dict)
                    or not isinstance(ref.get("call_id"), str)
                    or type(ref.get("attempt_id")) not in (int, str)
                ):
                    errors.append(f"invalid_parent_attempt:{key}")
                    continue
                parent = (ref["call_id"], ref["attempt_id"])
                proof = successes.get(parent)
                if (
                    parent[0] not in expected
                    or parent[0] in resolved
                    or proof is None
                    or proof["event_id"] != ref.get("evidence_event_id")
                    or not visible(proof, row)
                    or (
                        proof["emitted_clock_id"] == row["clock_id"]
                        and proof["emitted_ns"] > row["t_ns"]
                    )
                ):
                    errors.append(f"dependency_success_not_visible:{key}:{parent}")
                resolved.add(parent[0])
        if kind in ("end", "reconcile", "unknown"):
            if kind == "unknown" or payload.get("terminal_known") is False:
                unknown.add(key)
            if kind == "unknown":
                last_unknown_event[key] = row["event_id"]
            if kind == "reconcile" and payload.get("terminal_known") is True:
                if (
                    key not in last_unknown_event
                    or row.get("caused_by_event_id") != last_unknown_event[key]
                    or not any(
                        payload.get(field)
                        for field in ("evidence", "evidence_file", "evidence_event_id")
                    )
                ):
                    errors.append(f"unsubstantiated_reconciliation:{key}")
                reference = payload.get("evidence_event_id")
                if reference is not None:
                    proof = prior_events.get(reference) if isinstance(reference, str) else None
                    unknown_row = prior_events.get(last_unknown_event.get(key, ""))
                    if (
                        proof is None
                        or unknown_row is None
                        or proof["seq"] <= unknown_row["seq"]
                        or (proof["call_id"], proof["attempt_id"]) != key
                        or proof["type"] != "backend_end"
                        or not visible(proof, row)
                        or proof["payload"].get("terminal_known") is not True
                        or proof["payload"].get("status") != payload.get("status")
                    ):
                        errors.append(f"invalid_reconciliation_evidence_reference:{key}")
                unknown.discard(key)
            if (
                key not in unknown
                and payload.get("status") == "ok"
                and payload.get("terminal_known") is True
            ):
                successes[key] = row
            else:
                successes.pop(key, None)
        if kind == "sample_collected":
            samples[row["event_id"]] = row
        if kind in ("admitted", "reserve"):
            if "ledger_before" in payload:
                snapshot = payload["ledger_before"]
                totals: dict[str, float] = {}
                for reservation, balance in ledger.items():
                    if reservation != rid:
                        for name, amount in balance.items():
                            totals[name] = totals.get(name, 0) + amount
                if (
                    not isinstance(snapshot, dict)
                    or any(
                        type(v) not in (float, int) or v != totals.get(n, 0)
                        for n, v in snapshot.items()
                    )
                    or any(v and n not in snapshot for n, v in totals.items())
                ):
                    errors.append(f"ledger_before_mismatch:{key}")
            detail = payload.get("admission_snapshot")
            if detail is not None:
                if not isinstance(detail, dict):
                    errors.append("admission_snapshot_not_object")
                else:
                    mapping = {
                        "kv_reserved_tokens": "kv_tokens",
                        "inflight_gpu": "gpu_slots",
                        "cpu_reserved_cores": "cpu_cores",
                        "cpu_reserved_mem_bytes": "cpu_mem_bytes",
                        "inflight_cpu": "cpu_slots",
                    }
                    snap = detail.get("ledger")
                    if snap is not None and not isinstance(snap, dict):
                        errors.append("snapshot_ledger_not_object")
                    if isinstance(snap, dict):
                        for field, resource in mapping.items():
                            value = snap.get(field)
                            if value is not None and (
                                type(value) not in (float, int)
                                or value
                                != sum(b.get(resource, 0) for r, b in ledger.items() if r != rid)
                            ):
                                errors.append(f"snapshot_ledger_mismatch:{field}")
                    engine = detail.get("engine")
                    if engine is not None and not isinstance(engine, dict):
                        errors.append("snapshot_engine_not_object")
                    if isinstance(engine, dict) and engine.get("sample_event_id") is not None:
                        ref = engine["sample_event_id"]
                        if (
                            not isinstance(ref, str)
                            or ref not in samples
                            or not visible(samples[ref], row)
                        ):
                            errors.append(f"sample_not_visible:{key}")
                        else:
                            sample = samples[ref]["payload"]["sample"]
                            stream_id = (sample["pool_id"], sample["instance_id"])
                            for candidate in reversed(samples.values()):
                                rec = candidate["payload"]["sample"]
                                if (rec["pool_id"], rec["instance_id"]) == stream_id and visible(
                                    candidate, row
                                ):
                                    if candidate["event_id"] != ref:
                                        errors.append("outdated_engine_sample_reference")
                                    break
                            age = engine.get("obs_age_ms")
                            if age is not None and (
                                sample["clock_id"] != row["clock_id"]
                                or type(age) not in (int, float)
                                or age != (row["t_ns"] - sample["collect_end_ns"]) / 1e6
                            ):
                                errors.append("invalid_observation_age")
            if "sample_event_ids" in payload:
                refs = payload["sample_event_ids"]
                if not isinstance(refs, list) or any(
                    not isinstance(ref, str) or ref not in samples or not visible(samples[ref], row)
                    for ref in refs
                ):
                    errors.append(f"sample_not_visible:{key}")
        if kind in ("reserve", "release"):
            amounts = payload.get("resources")
            if isinstance(amounts, dict) and all(type(x) in (int, float) for x in amounts.values()):
                if kind == "reserve":
                    if inflight_changed and amounts.get("gpu_slots", 0) > 0:
                        if row["control_version"] != effective:
                            errors.append(f"stale_reservation_control:{key}")
                        if effective_receipt is not None and not visible(effective_receipt, row):
                            errors.append(f"control_not_visible:{key}")
                    ledger[rid] = dict(amounts)
                    for resource, limit in resource_limits.items():
                        if amounts.get(resource, 0) <= 0:
                            continue
                        total = sum(balance.get(resource, 0) for balance in ledger.values())
                        if total > limit:
                            errors.append(f"admission_limit_exceeded:{resource}:{total}>{limit}")
                elif rid in ledger:
                    for name, value in amounts.items():
                        ledger[rid][name] = ledger[rid].get(name, 0) - value
        if kind == "run_started":
            initial = payload.get("initial_controls")
            if isinstance(initial, dict):
                for knob, resource in (
                    ("gpu.max_inflight", "gpu_slots"),
                    ("cpu.max_inflight", "cpu_slots"),
                    ("gpu.kv_budget_tokens", "kv_tokens"),
                ):
                    if knob in initial:
                        value = initial[knob]
                        if type(value) is not int or value < 1:
                            errors.append(f"invalid_admission_limit:{knob}")
                        else:
                            resource_limits[resource] = value
                effective = initial.get("version")
                token_cap = initial.get("request.max_tokens_cap")
                cap_version = effective
        if kind.startswith("control_"):
            request = payload.get("request_id")
            if not isinstance(request, str) or not request:
                errors.append("invalid_control_request_id")
                continue
            original = requested[request] if request in requested else payload
            if "gpu.max_inflight" in (original.get("knob"), payload.get("knob")):
                used_slots = sum(balance.get("gpu_slots", 0) for balance in ledger.values())
                if type(payload.get("inflight")) is not int or payload["inflight"] != used_slots:
                    errors.append("inflight_control_ledger_mismatch")
                if kind != "control_effective" and (
                    payload.get("version_before") != effective
                    or row["control_version"] != effective
                ):
                    errors.append("inflight_control_version_mismatch")
                if kind != "control_requested":
                    cause = row.get("caused_by_event_id")
                    proof = prior_events.get(cause) if isinstance(cause, str) else None
                    expected_kind = (
                        "control_accepted" if kind == "control_effective" else "control_requested"
                    )
                    if (
                        proof is None
                        or proof["type"] != expected_kind
                        or proof["payload"].get("request_id") != request
                        or not visible(proof, row)
                    ):
                        errors.append("inflight_control_cause_mismatch")
                    target = payload.get("old" if kind == "control_rejected" else "new")
                    if type(target) is int and payload.get("draining") is not (used_slots > target):
                        errors.append("inflight_control_drain_mismatch")
                if kind != "control_requested" and any(
                    payload.get(field) != original.get(field)
                    for field in ("knob", "old", "new", "expected_version", "version_before")
                ):
                    errors.append("inflight_control_request_mismatch")
                if kind in ("control_accepted", "control_effective"):
                    old, new = payload.get("old"), payload.get("new")
                    before, after = payload.get("version_before"), payload.get("version_after")
                    if (
                        type(old) is not int
                        or old != resource_limits.get("gpu_slots")
                        or type(new) is not int
                        or new < 1
                        or type(before) is not int
                        or before != effective
                        or type(after) is not int
                        or after != before + int(old != new)
                        or row["control_version"]
                        != (after if kind == "control_effective" else before)
                        or (
                            payload.get("expected_version") is not None
                            and payload["expected_version"] != before
                        )
                    ):
                        errors.append("inflight_control_transition_mismatch")
                    if kind == "control_accepted" and old != new:
                        pending_inflight.add(request)
                    if kind == "control_effective":
                        if request not in pending_inflight:
                            errors.append("inflight_control_not_pending")
                        pending_inflight.discard(request)
            if kind == "control_requested":
                if request in requested:
                    errors.append("duplicate_control_request")
                requested[request] = payload
            elif request not in requested:
                errors.append("control_without_request")
            elif kind == "control_accepted":
                if request in accepted or request in rejected:
                    errors.append("duplicate_control_acceptance")
                accepted.add(request)
            elif kind == "control_rejected":
                if request in accepted or request in rejected:
                    errors.append("conflicting_control_decision")
                rejected.add(request)
            if (
                kind in ("control_rejected", "control_accepted")
                and "version_before" in payload
                and "version_after" in payload
            ):
                if (kind == "control_rejected" or row.get("reason") == "no_change") and payload[
                    "version_before"
                ] != payload["version_after"]:
                    errors.append("unchanged_control_advanced_version")
        if kind == "control_effective":
            version = row["control_version"]
            if type(version) is not int or (
                effective is not None and (type(effective) is not int or version != effective + 1)
            ):
                errors.append("control_version_not_increasing")
            if request not in accepted or request in applied:
                errors.append("effective_without_unique_acceptance")
            applied.add(request)
            change = {**requested.get(request, {}), **payload}
            if "old" in change and "new" in change and change["old"] == change["new"]:
                errors.append("no_change_advanced_version")
            if change.get("knob") == "gpu.max_inflight":
                new_limit = change.get("new")
                if type(new_limit) is int and new_limit >= 1:
                    resource_limits["gpu_slots"] = new_limit
                    inflight_changed = True
            if change.get("knob") in ("request.max_tokens_cap", "max_tokens_cap"):
                token_cap = change.get("new")
                if token_cap is not None and (type(token_cap) is not int or token_cap < 1):
                    errors.append("invalid_max_tokens_cap")
                cap_version = version
            effective = version
            effective_receipt = row
        if kind == "admitted":
            version = row["control_version"]
            gpu_admission = ledger.get(rid, {}).get("gpu_slots", 0) > 0
            if inflight_changed and gpu_admission and "max_tokens_control_version" not in payload:
                errors.append(f"cap_control_version_missing:{key}")
            if (
                effective is not None
                and (version is not None or (inflight_changed and gpu_admission))
                and version != effective
            ):
                errors.append(f"stale_admission_control:{key}")
            if effective_receipt is not None and not visible(effective_receipt, row):
                errors.append(f"control_not_visible:{key}")
            if (
                "max_tokens_control_version" in payload
                and cap_version is not None
                and payload["max_tokens_control_version"] != cap_version
            ):
                errors.append(f"cap_control_version_mismatch:{key}")
            if "max_output_tokens_applied" in payload:
                cap = payload["max_output_tokens_applied"]
                if type(cap) is not int or cap < 1:
                    errors.append(f"invalid_output_cap:{key}")
                else:
                    caps[key] = cap
                    declared_cap = declared_caps.get(key)
                    if type(declared_cap) is int and (token_cap is None or type(token_cap) is int):
                        expected_cap = (
                            declared_cap if token_cap is None else min(token_cap, declared_cap)
                        )
                        if cap != expected_cap:
                            errors.append(f"output_cap_not_applied:{key}")
        if kind == "sent" and key in caps and "max_output_tokens_applied" in payload:
            cap = payload["max_output_tokens_applied"]
            if type(cap) is not int or cap != caps[key]:
                errors.append(f"output_cap_changed:{key}")
        prior_events[row["event_id"]] = row
    if pending_inflight and rows and rows[-1]["type"] == "run_ended":
        errors.append("inflight_control_missing_effective")
    return errors
