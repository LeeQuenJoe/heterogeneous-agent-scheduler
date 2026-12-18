"""Offline run-directory acceptance: contracts, manifest, core ledger and samples.

Passing this scope does not certify full seven-table schema, gate or real backend.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from .collector import inspect_log
from .contracts import validate_event
from .validate_events import validate_decisions, validate_events

NOT_CHECKED = [
    "full_instrumentation_coverage",
    "unrecorded_dependencies",
    "unrecorded_admission_snapshots",
    "unrecorded_sample_visibility",
    "unrecorded_control_versions",
    "fcfs",
    "cpu_freeze_resume",
    "real_backend",
    "collection_overhead",
]


def _read_json(text: Any) -> Any:
    def reject(value: Any) -> Any:
        raise ValueError("nonfinite JSON constant: " + value)

    return json.loads(text, parse_constant=reject)


def validate_run(directory: Any) -> Any:
    directory = Path(directory)
    errors, rows, expected = [], [], []
    manifest = None
    try:
        manifest = _read_json((directory / "manifest.json").read_text())
    except (OSError, ValueError) as exc:
        errors.append("manifest_unreadable:" + str(exc))
    if not isinstance(manifest, dict):
        errors.append("manifest_not_object")
        manifest = {}
    if not isinstance(manifest.get("run_id"), str) or not manifest.get("run_id"):
        errors.append("manifest_run_id_invalid")
    calls = manifest.get("calls")
    if not isinstance(calls, list):
        errors.append("manifest_calls_not_list")
        calls = []
    for call in calls:
        if (
            not isinstance(call, dict)
            or not isinstance(call.get("call_id"), str)
            or not call.get("call_id")
            or type(call.get("attempt_id")) not in (str, int)
            or call.get("attempt_id") == ""
            or (type(call.get("attempt_id")) is int and call["attempt_id"] < 0)
        ):
            errors.append("manifest_attempt_invalid")
            continue
        if "task_id" in call and (not isinstance(call["task_id"], str) or not call["task_id"]):
            errors.append("manifest_task_id_invalid")
        key = (call["call_id"], call["attempt_id"])
        if key in expected:
            errors.append("manifest_duplicate_attempt:" + str(key))
        expected.append(key)
    declared_tasks = manifest.get("tasks")
    if declared_tasks is not None:
        if not isinstance(declared_tasks, list) or any(
            not isinstance(task, dict)
            or not isinstance(task.get("task_id"), str)
            or not task["task_id"]
            for task in declared_tasks
        ):
            errors.append("manifest_tasks_invalid")
        else:
            ids = [task["task_id"] for task in declared_tasks]
            if len(ids) != len(set(ids)):
                errors.append("manifest_duplicate_task")
            if any(isinstance(call, dict) and call.get("task_id") not in ids for call in calls):
                errors.append("manifest_undeclared_task")
    structural = None
    try:
        structural = inspect_log(directory / "events.jsonl")
        errors.extend(structural["errors"])
        for number, line in enumerate(
            (directory / "events.jsonl").read_bytes().splitlines(keepends=True), 1
        ):
            if not line.endswith(b"\n"):
                break
            try:
                row = _read_json(line)
            except (ValueError, UnicodeDecodeError):
                errors.append(f"event_json_invalid:{number}")
                continue
            rows.append(row)
    except OSError as exc:
        errors.append("events_unreadable:" + str(exc))
    contract_errors: list[str] = []
    for number, row in enumerate(rows, 1):
        contract_errors.extend(f"event:{number}:{e}" for e in validate_event(row))
    errors.extend(contract_errors)
    objects = [r for r in rows if isinstance(r, dict)]
    if any(r.get("run_id") != manifest.get("run_id") for r in objects):
        errors.append("manifest_event_run_mismatch")
    observed = {
        (r["call_id"], r["attempt_id"])
        for r in objects
        if isinstance(r.get("call_id"), str) and type(r.get("attempt_id")) in (str, int)
    }
    missing = [list(k) for k in expected if k not in observed]
    if observed - set(expected):
        errors.append("undeclared_attempts")
    declared_status = None
    if objects and objects[-1].get("type") == "run_ended":
        payload = objects[-1].get("payload")
        declared_status = payload.get("status") if isinstance(payload, dict) else None
        if declared_status not in ("complete", "invalid", "interrupted"):
            errors.append("run_end_status_invalid")
        if declared_status == "invalid":
            errors.append("run_declared_invalid")
    invalid_samples = []
    for r in objects:
        if r.get("type") != "sample_collected":
            continue
        payload = r.get("payload")
        sample = payload.get("sample") if isinstance(payload, dict) else None
        if (
            not isinstance(sample, dict)
            or sample.get("valid") is not True
            or sample.get("errors") != []
        ):
            invalid_samples.append(r.get("event_id"))
    if manifest.get("provenance") == "real_host_probe":
        count = manifest.get("count")
        samples = [
            r.get("payload", {}).get("sample")
            for r in objects
            if r.get("type") == "sample_collected" and isinstance(r.get("payload"), dict)
        ]
        if type(count) is not int or count < 1:
            errors.append("host_probe_count_invalid")
        elif declared_status == "complete" and len(samples) != count:
            errors.append("host_probe_sample_count_mismatch")
        seqs = [s.get("collection_seq") if isinstance(s, dict) else None for s in samples]
        if any(type(n) is not int for n in seqs) or seqs != list(range(1, len(samples) + 1)):
            errors.append("host_probe_collection_sequence_invalid")
        required = ("cpu_total_ticks", "cpu_idle_ticks", "mem_total_bytes", "mem_available_bytes")
        for sample in samples:
            metrics = sample.get("metrics", {}) if isinstance(sample, dict) else {}
            validity = sample.get("metric_validity", {}) if isinstance(sample, dict) else {}
            if (
                not isinstance(metrics, dict)
                or not isinstance(validity, dict)
                or any(
                    type(metrics.get(k)) is not int or metrics[k] < 0 or validity.get(k) is not True
                    for k in required
                )
            ):
                errors.append("host_probe_required_metrics_invalid")
    if invalid_samples:
        errors.append("invalid_resource_samples")
    core = None
    # Malformed envelopes never reach the older core validator's assumptions.
    if not contract_errors:
        core = validate_events(rows, expected_attempts=expected)
        errors.extend(
            validate_decisions(
                rows,
                [
                    call
                    for call in calls
                    if isinstance(call, dict)
                    and isinstance(call.get("call_id"), str)
                    and type(call.get("attempt_id")) in (str, int)
                ],
            )
        )
        core_errors = core["errors"]
        if declared_status == "interrupted":
            core_errors = [
                e
                for e in core_errors
                if e
                not in (
                    "missing_declared_attempts",
                    "unresolved_calls_at_run_end",
                    "unreleased_resources_at_run_end",
                )
            ]
        errors.extend(core_errors)
    if not errors:
        from .projection import project_tables

        try:
            project_tables(manifest, rows, directory=directory)
        except (ValueError, TypeError, KeyError) as exc:
            errors.append(f"projection_invalid:{exc}")
    interrupted = (
        declared_status == "interrupted" or not objects or objects[-1].get("type") != "run_ended"
    )
    return dict(
        status="invalid" if errors else ("interrupted" if interrupted else "passed_checks"),
        scope="manifest_event_contract_ledger_observed_decisions_seven_table_projection",
        errors=errors,
        declared_status=declared_status,
        missing_declared_attempts=missing,
        unresolved_attempts=(core or {}).get("unresolved_attempts", []),
        invalid_samples=invalid_samples,
        core=core,
        structural=structural,
        not_checked=NOT_CHECKED,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    result = validate_run(parser.parse_args().directory)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(0 if result["status"] == "passed_checks" else 1)
