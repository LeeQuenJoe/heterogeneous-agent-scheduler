"""Summarize observed scheduler intervals and matched task latency in a frozen matrix."""

import argparse
import json
from collections import defaultdict
from pathlib import Path

from complex_templates_v1 import digest, read


def lines(path, *, tolerate_partial=False):
    if path.exists():
        with path.open() as stream:
            for line in stream:
                try:
                    yield json.loads(line)
                except ValueError:
                    if not tolerate_partial:
                        raise


def intersection_ms(intervals):
    changes = defaultdict(lambda: [0, 0])
    for kind, start, end in intervals:
        axis = {"cpu": 0, "gpu": 1}[kind]
        changes[start][axis] += 1
        changes[end][axis] -= 1
    previous = 0
    active = [0, 0]
    overlap = 0
    for t, delta in sorted(changes.items()):
        if all(active):
            overlap += t - previous
        active = [a + b for a, b in zip(active, delta)]
        previous = t
    return overlap / 1e6


def confirmed_interval(kind, sent, end):
    """Use the collector's same-clock backend confirmation payload."""
    time_key, clock_key = {
        "cpu": ("confirmation_received_ns", "confirmation_clock_id"),
        "gpu": ("backend_confirmed_ns", "backend_confirmed_clock_id"),
    }[kind]
    payload = end["payload"]
    confirmed = payload[time_key]
    if not (
        sent["clock_id"] == end["clock_id"] == payload[clock_key]
        and sent["t_ns"] <= confirmed <= end["t_ns"]
    ):
        raise ValueError("inconsistent confirmation clock or timestamps")
    return sent["t_ns"], confirmed


def summarize(directory, plan_path, entry):
    manifest = read(directory / "manifest.json")
    deployment = read(directory / "deployment.json")
    validation = read(directory / "validation.json")
    if validation["status"] != "passed_checks" or not validation["owned_workload_complete"]:
        raise ValueError("incomplete validation")
    p = read(plan_path)
    tasks = p["traces"][str(entry["seed"])]
    if (
        manifest["tasks"] != tasks
        or manifest["matrix_cell"] != entry
        or digest(plan_path.read_bytes()) != manifest["plan_sha256"]
        or manifest["logical_trace_id"] != digest(json.dumps(tasks, sort_keys=True).encode())
        or not read(directory / "cleanup.json")["complete"]
    ):
        raise ValueError("plan or cleanup mismatch")
    argv = deployment["argv"]
    if (
        deployment["boot_id"] != p["options"]["expected_boot"]
        or deployment["gpu_uuid"] != p["options"]["gpu_uuid"]
        or argv[argv.index("--max-num-seqs") + 1] != str(p["max_num_seqs"])
        or manifest["initial_controls"]["gpu.max_inflight"] != entry["slots"]
        or manifest["temperature_stop_c"] != p["temperature_stop_c"]
    ):
        raise ValueError("runtime configuration mismatch")
    ev = list(lines(directory / "events.jsonl"))
    ids = {r["event_id"]: r for r in ev}
    by_call = defaultdict(list)
    bounds = defaultdict(dict)
    for r in ev:
        by_call[r["call_id"]].append(r)
        if r["type"] in ("task_arrived", "task_ended"):
            bounds[r["task_id"]][r["type"]] = r["t_ns"]
    calls, task_rows, spans = {}, {}, []
    for task in tasks:
        tid = task["task_id"]
        start, end = (bounds[tid][k] for k in ("task_arrived", "task_ended"))
        task_rows[tid] = dict(template=task["template"], latency_ms=(end - start) / 1e6)
        for row in task["calls"]:
            cid, kind = row["call_id"], row["kind"]
            rows = by_call[cid]
            events = {r["type"]: r for r in rows}
            if events["end"]["payload"]["status"] != "ok":
                raise ValueError("unsuccessful call " + cid)
            times = {k: r["t_ns"] for k, r in events.items()}
            waits = defaultdict(float)
            for r in rows:
                if r["type"] == "wake":
                    waiting = ids[r["payload"]["wait_event_id"]]
                    waits[waiting["reason"]] += (r["t_ns"] - waiting["t_ns"]) / 1e6
            backend = events["backend_end"]["payload"]
            parents = row["deps"]
            calls[cid] = dict(
                kind=kind,
                task_id=tid,
                deps=parents,
                waits_ms=dict(waits),
                ready_to_end_ms=(times["end"] - times["ready"]) / 1e6,
                ready_to_admitted_ms=(times["admitted"] - times["ready"]) / 1e6,
                sent_event_to_backend_end_event_ms=(times["backend_end"] - times["sent"]) / 1e6,
                usage=backend.get("usage"),
            )
            if kind in ("cpu", "gpu"):
                sent, confirmed = confirmed_interval(kind, events["sent"], events["backend_end"])
                spans.append((kind, sent, confirmed))
                calls[cid]["sent_event_to_payload_confirmation_ms"] = (confirmed - sent) / 1e6
            if kind == "gpu":
                response = read(directory / backend["evidence_file"])
                start_ns = response["sent_ns"]
                end_ns = response["received_ns"]
                if not (sent <= start_ns <= end_ns == confirmed):
                    raise ValueError("HTTP exchange timestamps disagree with confirmation")
                # exchange() includes worker/adapter setup and completion overhead.
                calls[cid]["client_http_exchange_ms"] = (end_ns - start_ns) / 1e6
            if kind == "cpu":
                samples = [
                    r["payload"]["sample"]
                    for r in rows
                    if r["type"] == "sample_collected"
                    and r["payload"]["sample"].get("scope") == "cpu_cgroup"
                ]
                calls[cid]["peak_cgroup_memory_bytes"] = max(
                    (
                        sample["metrics"]["memory_current_bytes"]
                        for sample in samples
                        if sample["metric_validity"].get("memory_current_bytes")
                    ),
                    default=None,
                )
            if len(parents) > 1:
                confirmations = [
                    next(x["t_ns"] for x in by_call[parent] if x["type"] == "end")
                    for parent in parents
                ]
                calls[cid]["parent_end_spread_ms"] = (max(confirmations) - min(confirmations)) / 1e6
                calls[cid]["latest_parent_end_to_ready_ms"] = (
                    times["ready"] - max(confirmations)
                ) / 1e6
    for trace_path in directory.glob("request-trace-[0-9]*.json"):
        trace = read(trace_path)
        if trace.get("matched_spans") == 1:
            calls[trace["call"]["call_id"]]["engine_phase_seconds"] = {
                k: trace.get(k) for k in ("queue_s", "prefill_s", "decode_s")
            }
    first = min(v["task_arrived"] for v in bounds.values())
    last = max(v["task_ended"] for v in bounds.values())
    engine = [
        r["payload"]["sample"]
        for r in ev
        if r["type"] == "sample_collected"
        and r["payload"]["sample"].get("scope") == "engine"
        and first <= r["payload"]["sample"]["collect_end_ns"] <= last
    ]
    peaks = {
        k: max((s["metrics"][k] for s in engine if s["metric_validity"].get(k)), default=None)
        for k in ("running", "waiting", "kv_usage_fraction")
    }
    gpu_samples = list(lines(directory / "gpu-status.jsonl"))
    footprint = [s for s in gpu_samples if first <= s["collect_end_ns"] <= last]
    reservations = [r["payload"] for r in ev if r["type"] == "reserve"]
    return dict(
        status="valid",
        tasks=task_rows,
        calls=calls,
        run_id=manifest["run_id"],
        deployment_key=deployment["deployment_key"],
        boot=deployment["boot_id"],
        gpu_uuid=deployment["gpu_uuid"],
        model_sha256=deployment["model_sha256"],
        makespan_ms=(last - first) / 1e6,
        cpu_gpu_sent_event_to_payload_confirmation_overlap_ms=intersection_ms(spans),
        engine_samples=len(engine),
        engine_peaks=peaks,
        peak_reserved_kv_tokens=max(
            (
                v["ledger_before"].get("kv_tokens", 0) + v["resources"].get("kv_tokens", 0)
                for v in reservations
            ),
            default=0,
        ),
        peak_workload_gpu_memory_mib=max((s["memory_used_mib"] for s in footprint), default=None),
        peak_run_temperature_c=max((s["temperature_c"] for s in gpu_samples), default=None),
    )


def analyze(folder):
    plan_path = folder / "plan.json"
    plan = read(plan_path)
    runs, paired = {}, []
    for entry in plan["runs"]:
        name = entry["id"]
        directory = folder / name
        try:
            runs[name] = summarize(directory, plan_path, entry)
        except (KeyError, ValueError, OSError, StopIteration) as err:
            status = "invalid" if directory.exists() else "missing"
            if (folder / (name + "-skipped.json")).exists():
                status = "skipped"
            temps = [
                s.get("temperature_c")
                for s in lines(directory / "gpu-status.jsonl", tolerate_partial=True)
            ]
            final = [
                e["payload"]
                for e in lines(directory / "events.jsonl", tolerate_partial=True)
                if e["type"] == "run_ended"
            ]
            runs[name] = dict(
                status=status,
                error=str(err),
                run_ended=final,
                peak_run_temperature_c=max((x for x in temps if x is not None), default=None),
            )
    for e in plan["runs"]:
        if not e["mode"].startswith("mixed"):
            continue
        mixed = runs[e["id"]]
        iso = runs[f"{e['seed']}-isolated{e['slots']}"]
        if any(r["status"] != "valid" for r in [iso, mixed]):
            continue
        if iso["run_id"] == mixed["run_id"] or any(
            iso[k] != mixed[k] for k in ["deployment_key", "boot", "gpu_uuid", "model_sha256"]
        ):
            continue
        for tid, task in mixed["tasks"].items():
            base = iso["tasks"][tid]["latency_ms"]
            paired.append(
                dict(
                    seed=e["seed"],
                    slots=e["slots"],
                    task_id=tid,
                    template=task["template"],
                    isolated_ms=base,
                    mixed_ms=task["latency_ms"],
                    slowdown=task["latency_ms"] / base,
                )
            )
    return dict(runs=runs, paired_tasks=paired)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(json.dumps(analyze(parser.parse_args().directory), indent=2, allow_nan=False))
