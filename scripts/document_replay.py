"""Build a portable timeline from complete document runs and their replay exports."""

import argparse
import hashlib
import json
from pathlib import Path
from statistics import median


def require(test, reason):
    if not test:
        raise ValueError(reason)


def overlap_ms(cpu, gpu):
    """Union of intersections. Two concurrent calls must not double-count wall time."""
    spans = sorted((max(a, c), min(b, d)) for a, b in cpu for c, d in gpu if max(a, c) < min(b, d))
    end = 0.0
    total = 0.0
    for left, right in spans:
        total += max(0, right - max(left, end))
        end = max(end, right)
    return round(total, 4)


def verify_order(events, ids, policy):
    queue = []
    cursor = 0
    for e in events:
        if e["type"] == "ready" and e["payload"]["kind"] == "gpu":
            queue.append((e["task_id"], e["call_id"]))
        if e["type"] != "reserve" or not e["payload"]["resources"].get("gpu_slots"):
            continue
        require(queue, "missing ready before reservation")
        if policy == "round_robin":
            next_call = min(queue, key=lambda x: (ids.index(x[0]) - cursor) % len(ids))
            cursor = (ids.index(next_call[0]) + 1) % len(ids)
        else:
            next_call = queue[0]
        require(next_call == (e["task_id"], e["call_id"]), "unexpected admission order")
        queue.remove(next_call)
    require(not queue, "unserved calls")


def timeline(directory, replay):
    def read(path):
        return json.loads(path.read_text(encoding="utf8"))

    s = read(replay / "summary.json")
    m = read(directory / "manifest.json")
    events = [json.loads(line) for line in (directory / "events.jsonl").read_text().splitlines()]
    require(
        s["run"]["run_id"] == m["run_id"]
        and s["run"]["status"] == "complete"
        and s["event_count"] == len(events)
        and s["lifecycle_validation"]["status"] == "passed_core"
        and read(directory / "validation.json")["status"] == "passed_checks"
        and read(directory / "cleanup.json")["complete"],
        "incomplete or mismatched export",
    )
    require(
        all(e["clock_id"] == s["trace_clock_id"] and e["run_id"] == m["run_id"] for e in events),
        "unknown clock or run",
    )
    require(
        len(s["dependencies"]) == len(s["declared_edges"])
        and all(d["verified"] for d in s["dependencies"]),
        "unverified dependency",
    )
    require(
        m["scope"] in ("langgraph_document_v1", "langgraph_document_batch_v1"),
        "expected a document workflow",
    )
    byid = {e["event_id"]: e for e in events}
    require(all(t["status"] == "ok" for t in s["tasks"]), "failed task")
    ids = [t["task_id"] for t in m["tasks"]]
    deployment = read(directory / "deployment.json")
    argv = deployment["argv"]
    engine = int(argv[argv.index("--max-num-seqs") + 1])
    require(
        deployment["run_id"] == m["run_id"]
        and deployment["deployment_key"] == s["run"]["deployment_key"]
        and engine == m.get("engine_max_num_seqs", 1),
        "engine mismatch",
    )
    controls = m["initial_controls"]
    require(
        controls == s["run"]["initial_controls"] == events[0]["payload"]["initial_controls"],
        "controls mismatch",
    )
    cpu_slots = controls.get("cpu.max_inflight", 1)
    gpu_slots = controls["gpu.max_inflight"]
    policy = m.get("scheduler_policy") or "fifo"
    require(
        policy in ("fifo", "round_robin")
        and cpu_slots in (1, 2)
        and gpu_slots in (1, 2)
        and controls["gpu.kv_budget_tokens"] == 2048,
        "unknown admission settings",
    )
    require((s["run"].get("scheduler_policy") or "fifo") == policy, "policy mismatch")
    verify_order(events, ids, policy)
    zero = min(t["arrival_ns"] for t in s["tasks"])

    def ms(ns):
        return round((ns - zero) / 1e6, 4)

    def label(cid):
        task, node = cid.split(".")
        return (
            "文"
            + str(1 + ids.index(task))
            + " · "
            + (
                "解析"
                if node == "parse"
                else "汇总"
                if node == "report"
                else "条件审阅"
                if node == "review"
                else "摘要 " + str(int(node.removeprefix("chunk_")) + 1)
                if node.startswith("chunk_")
                else node
            )
        )

    tasks = []
    for i, t in enumerate(ids):
        [row] = [x for x in s["tasks"] if x["task_id"] == t]
        name = m["inputs"][i]["name"] if "inputs" in m else "source.md"
        tasks.append(dict(name=name, start=ms(row["arrival_ns"]), end=ms(row["end_ns"])))
    waits = {w["call_id"]: w for w in s["waits"]}
    require(len(waits) == len(s["waits"]), "multiple waits per operation unsupported")
    timings = {
        x["call_id"]: x["metrics"]
        for x in s["samples"]
        if x["scope"] == "engine_request_timing" and x["valid"]
    }
    ops = []
    for a in s["attempts"]:
        cid = a["call_id"]
        ledger = [x for x in s["ledger"] if x["call_id"] == cid]
        require([x["action"] for x in ledger] == ["reserve", "release"], "open reservation")
        for x in ledger:
            b = x["balance"]
            require(
                0 <= b.get("cpu_slots", 0) <= cpu_slots
                and 0 <= b.get("gpu_slots", 0) <= gpu_slots
                and 0 <= b.get("kv_tokens", 0) <= 2048,
                "outside admission limits",
            )
        row = dict(
            name=label(cid),
            task=ids.index(a["task_id"]),
            kind=a["kind"],
            ready=ms(a["ready_ns"]),
            admit=ms(a["admitted_ns"]),
            sent=ms(a["sent_ns"]),
            confirm=ms(a["backend_confirmed_ns"]),
            end=ms(a["end_ns"]),
            reserve=ms(ledger[0]["t_ns"]),
            release=ms(ledger[1]["t_ns"]),
            kv=a["self_reserved_tokens"],
            cpu_us=a["cpu_usage_us"],
            parents=[label(x["parent"]) for x in s["dependencies"] if x["child"] == cid],
            seq={
                e["type"]: e["seq"]
                for e in events
                if e.get("call_id") == cid and e["type"] != "sample_collected"
            },
        )
        if a["kind"] == "cpu":
            [terminal] = [
                e["payload"]
                for e in events
                if e.get("call_id") == cid and e["type"] == "backend_end"
            ]
            row["cpu_delta_us"] = terminal["cpu_accounting"]["go_to_pre_exit_delta"][
                "cpu_usage_usec"
            ]
            if "worker_computed_ns" in terminal:
                row["worker"] = [
                    ms(terminal["worker_started_ns"]),
                    ms(terminal["worker_computed_ns"]),
                ]
                require(
                    row["sent"] <= row["worker"][0] <= row["worker"][1] <= row["confirm"],
                    "invalid worker window",
                )
        if cid in waits:
            w = waits[cid]
            start, wake, cause = [
                byid[w[k]] for k in ("wait_event_id", "wake_event_id", "cause_event_id")
            ]
            require(
                start["seq"] < cause["seq"] < wake["seq"]
                and cause["type"] == "release"
                and wake["caused_by_event_id"] == cause["event_id"]
                and start["call_id"] == wake["call_id"] == cid
                and cause["payload"]["resources"].get(a["kind"] + "_slots") == 1
                and wake["t_ns"] - start["t_ns"] == w["duration_ns"],
                "wrong wake evidence",
            )
            row.update(
                wait=ms(start["t_ns"]),
                wake=ms(wake["t_ns"]),
                cause=label(cause["call_id"]),
                cause_seq=cause["seq"],
            )
        if a["kind"] == "gpu":
            row["input"] = a["input_tokens_actual"]
            row["output"] = a["output_tokens_actual"]
            row["timing"] = {
                k.removesuffix("_s") + "_ms": round(v * 1000, 4) for k, v in timings[cid].items()
            }
        ops.append(row)
    cpu = [o for o in ops if o["kind"] == "cpu"]
    gpu = [o for o in ops if o["kind"] == "gpu"]
    windows = [o["worker"] for o in cpu if "worker" in o]
    inflight = [(o["sent"], o["confirm"]) for o in gpu]
    samples = []
    for x in s["samples"]:
        if (
            x["scope"] != "engine"
            or not x["valid"]
            or x["clock_id"] != s["trace_clock_id"]
            or any(x["metrics"].get(k) is None for k in ("running", "waiting"))
        ):
            continue
        # Keep collection time separate from the moment the collector received the sample.
        event = byid[x["event_id"]]
        if event["emitted_clock_id"] != s["trace_clock_id"]:
            continue
        received = event["emitted_ns"]
        if zero <= received <= max(t["end_ns"] for t in s["tasks"]):
            samples.append(
                [
                    ms(received),
                    int(x["metrics"]["running"]),
                    int(x["metrics"]["waiting"]),
                    ms(x["collect_end_ns"]),
                ]
            )
    samples.sort()
    return dict(
        samples=samples,
        engine=engine,
        generated=sum(o["output"] for o in gpu)
        if all(o["output"] is not None for o in gpu)
        else None,
        slots=[cpu_slots, gpu_slots],
        dual=round(
            sum(
                max(0, min(a[1], b[1]) - max(a[0], b[0]))
                for i, a in enumerate(inflight)
                for b in inflight[i + 1 :]
            ),
            4,
        ),
        policy=policy,
        overlap=overlap_ms(windows, inflight) if len(windows) == len(cpu) else None,
        queue_ms=median(x["timing"]["queue_ms"] for x in gpu) if gpu else None,
        wait_ms=median(x.get("wake", 0) - x.get("wait", 0) for x in gpu) if gpu else None,
        cpu_ms=sum(o["cpu_delta_us"] for o in cpu) / 1000,
        peak_running=max((x[1] for x in samples), default=None),
        cpu_peak=max(x["balance"].get("cpu_slots", 0) for x in s["ledger"]),
        gpu_peak=max(x["balance"].get("gpu_slots", 0) for x in s["ledger"]),
        peak_kv=max(x["balance"].get("kv_tokens", 0) for x in s["ledger"]),
        tasks=tasks,
        ops=sorted(ops, key=lambda x: x["sent"]),
        duration=max(t["end"] for t in tasks),
        edges=len(s["dependencies"]),
    )


def check_matrix(pairs, data):
    """Keep cohort comparisons separate from arbitrary one-off replays."""
    arms = [([1, 1], "fifo"), ([1, 2], "fifo"), ([2, 2], "fifo"), ([2, 2], "round_robin")]
    signatures = set()
    deployments = {}
    for (directory, _), row in zip(pairs, data, strict=True):
        manifest = json.loads((directory / "manifest.json").read_bytes())
        deployment = json.loads((directory / "deployment.json").read_bytes())
        ref = hashlib.sha256((directory / "references.json").read_bytes()).hexdigest()
        require(ref == manifest.get("reference_sha256"), "reference digest mismatch")
        inputs = manifest["inputs"]
        require(len(inputs) == 3 and all(t["offset_ms"] == 0 for t in inputs), "batch mismatch")
        for i, t in enumerate(inputs, 1):
            source = (directory / f"task-{i:02}" / "source.md").read_bytes()
            require(
                hashlib.sha256(source).hexdigest() == t["source_sha256"], "document digest mismatch"
            )
        signatures.add(
            (
                tuple(t["source_sha256"] for t in inputs),
                manifest.get("application", "document-v1"),
                ref,
                manifest["warmup_requests"],
                manifest["metrics_mode"],
                manifest["admission_mode"],
            )
        )
        engine = row["engine"]
        require(
            deployment["deployment_key"]
            and deployments.setdefault(engine, deployment["deployment_key"])
            == deployment["deployment_key"],
            "mixed deployments",
        )
    require(len(signatures) == 1, "inconsistent inputs or measurement settings")
    require(
        len(set(deployments.values())) == len(deployments), "engine change needs new deployment"
    )
    for engine in deployments:
        config = [(r["slots"], r["policy"]) for r in data if r["engine"] == engine]
        require(config == arms, "expected A/B/C/D in order for each engine")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--pair", nargs=2, action="append", type=Path, required=True, metavar=("RUN", "REPLAY")
    )
    p.add_argument("--matrix", action="store_true", help="check four matched arms per engine")
    p.add_argument("output", type=Path)
    args = p.parse_args()
    data = [timeline(*pair) for pair in args.pair]
    if args.matrix:
        check_matrix(args.pair, data)
    payload = json.dumps(data, ensure_ascii=True).replace("<", r"\u003c")
    template = Path(__file__).with_suffix(".html").read_text(encoding="utf8")
    with args.output.open("x", encoding="utf8") as f:
        f.write(template.replace("DOCUMENT_RUNS", payload))


if __name__ == "__main__":
    main()
