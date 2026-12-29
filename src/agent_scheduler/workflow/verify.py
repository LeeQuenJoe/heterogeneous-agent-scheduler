"""Verify the entire document lineage against run-local artifacts and token IDs."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
from pathlib import Path
from typing import Any

from ..measurement.cpu_tools import parse_document, related_passages
from ..measurement.projection import project_run
from ..measurement.validate_run import validate_run
from .apps import resolve
from .document import ROOT, split


def check(condition: bool, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def verify(directory: Path, model: Path) -> dict[str, Any]:
    from tokenizers import Tokenizer

    def read(name: str) -> Any:
        if Path(name).name != name:
            raise ValueError("expected local evidence filename")
        return json.loads((directory / name).read_text())

    check(validate_run(directory)["status"] == "passed_checks", "invalid run")
    manifest = read("manifest.json")
    tasks = [t["task_id"] for t in manifest["tasks"]]
    batch = len(tasks) > 1
    check(bool(tasks) and len(set(tasks)) == len(tasks), "duplicate or missing tasks")
    scope = "langgraph_document_batch_v1" if batch else "langgraph_document_v1"
    check(manifest["scope"] == scope, "scope mismatch")
    inputs = manifest.get(
        "inputs", [dict(task_id=tasks[0], source_sha256=manifest["source_sha256"])]
    )
    check([item["task_id"] for item in inputs] == tasks, "input identity mismatch")
    if not batch:
        check(inputs[0]["source_sha256"] == manifest["source_sha256"], "single input mismatch")
    check(manifest["initial_calls"] == [ROOT.declaration(t) for t in tasks], "roots mismatch")
    tables = project_run(directory)
    events = tables["events"]
    check(
        events[-1]["payload"]["ledger"] == {} and read("cleanup.json")["complete"],
        "incomplete cleanup",
    )
    records = read("hardware-execution-records.json")["records"]
    receipts = read("gpu-receipts.json")
    timing = [x for x in tables["samples"] if x["scope"] == "engine_request_timing"]
    for rows in (records, receipts, timing, manifest["calls"]):
        check(all(r["task_id"] in tasks for r in rows), "unbound record")
    tokenizer = Tokenizer.from_file(str(model / "tokenizer.json"))
    result: dict[str, Any] = dict(
        status="verified",
        application=resolve(manifest).key,
        rows={k: len(v) for k, v in tables.items()},
    )
    corpus = None
    if manifest.get("reference_sha256") is not None:
        raw = (directory / "references.json").read_bytes()
        check(hashlib.sha256(raw).hexdigest() == manifest["reference_sha256"], "reference mismatch")
        corpus = raw.decode()
    details = []
    for i, task in enumerate(tasks):
        folder = directory / f"task-{i + 1:02}" if batch else directory
        details.append(
            verify_task(
                folder,
                task,
                inputs[i]["source_sha256"],
                manifest,
                events,
                [r for r in records if r["task_id"] == task],
                [r for r in receipts if r["task_id"] == task],
                [r for r in timing if r["task_id"] == task],
                tokenizer,
                read,
                corpus,
            )
        )
    check(
        sorted((e["from_call"], e["to_call"]) for e in tables["edges"])
        == sorted((d, c["call_id"]) for c in manifest["calls"] for d in c["deps"]),
        "edge mismatch",
    )
    if batch:
        result["tasks"] = details
    else:
        result.update(details[0])
    return result


def verify_task(
    directory: Path,
    task: str,
    digest: str,
    manifest: dict[str, Any],
    events: list[dict[str, Any]],
    hardware: list[dict[str, Any]],
    receipts: list[dict[str, Any]],
    timing: list[dict[str, Any]],
    tokenizer: Any,
    read: Any,
    corpus: str | None = None,
) -> dict[str, Any]:
    source = (directory / "source.md").read_bytes()
    check(hashlib.sha256(source).hexdigest() == digest, "input mismatch")
    data = json.loads((directory / "artifacts.json").read_text())
    check(
        [
            x["payload"]["status"]
            for x in events
            if x["type"] == "task_ended" and x["task_id"] == task
        ]
        == ["ok"],
        "task incomplete",
    )
    parsed: dict[str, Any] = parse_document(source.decode())
    if corpus is not None:
        parsed["related"] = related_passages(source.decode(), parsed["ends"], corpus)
        check(
            json.loads((directory / "related.json").read_text()) == parsed["related"],
            "retrieval mismatch",
        )
    check(
        [
            e["payload"]["work_result"]
            for e in events
            if e["type"] == "backend_end" and e["call_id"] == task + ".parse"
        ]
        == [parsed],
        "parser mismatch",
    )
    chunks = split(source.decode(), parsed)
    app = resolve(manifest)
    nodes = app.plan(len(chunks))
    expected = [n.declaration(task) for n in [ROOT, *nodes]]
    check(
        [c for c in manifest["calls"] if c["task_id"] == task] == expected,
        "declaration mismatch",
    )
    check(
        chunks == data["chunks"]
        and data["records"] == {n.name: n.declaration(task)["call_id"] for n in [ROOT, *nodes]},
        "artifact mismatch",
    )
    check(
        len(hardware) == len(expected)
        and {r["op_id"] for r in hardware} == set(data["records"].values())
        and all(
            r["terminal_known"] and r["status"] == "succeeded" and r["confirmed_ns"] is not None
            for r in hardware
        ),
        "hardware mismatch",
    )
    check(len(receipts) == len(nodes), "inference count")
    outputs: list[str] = []
    usage = []
    for n in nodes:
        cid = task + "." + n.name
        [ref] = [x for x in receipts if x["task_id"] == task and x["call_id"] == cid]
        request = read(ref["request_file"])
        response = read(ref["response_file"])
        body = json.loads(base64.b64decode(response["body_base64"]))
        spec = app.expected(chunks, outputs)
        check(spec.node == n and spec.attempt_id == 0, "application plan mismatch")
        ids = tokenizer.encode(spec.content, add_special_tokens=False).ids
        cap = spec.max_tokens
        [rec] = [r for r in hardware if r["op_id"] == cid]
        [reserve] = [e for e in events if e["type"] == "reserve" and e["call_id"] == cid]
        check(
            rec["pool_id"] == "llm-main"
            and rec["input_tokens"] == len(ids)
            and rec["output_tokens"] == body["usage"]["completion_tokens"]
            and reserve["payload"]["resources"]["kv_tokens"] >= len(ids) + cap,
            "budget or receipt mismatch",
        )
        check(
            request["prompt"] == ids and request["max_tokens"] == cap and len(ids) + cap <= 2048,
            "prompt mismatch",
        )
        [sent] = [e for e in events if e["type"] == "sent" and e["call_id"] == cid]
        [backend] = [e for e in events if e["type"] == "backend_end" and e["call_id"] == cid]
        check(
            sent["payload"]["request_file"] == ref["request_file"]
            and backend["payload"]["evidence_file"] == ref["response_file"]
            and backend["payload"]["usage"] == body["usage"],
            "receipt mismatch",
        )
        check(
            body["usage"]["prompt_tokens"] == len(ids)
            and body["choices"][0]["finish_reason"] == "stop",
            "invalid inference",
        )
        outputs.append(body["choices"][0]["text"].strip())
        usage.append(body["usage"])
    check(data["summaries"] == [list(p) for p in enumerate(outputs[:-1])], "summaries mismatch")
    check((directory / "report.md").read_text() == outputs[-1] + "\n", "report mismatch")
    check(
        sorted(x["call_id"] for x in timing if x["valid"])
        == sorted(task + "." + n.name for n in nodes)
        and len(timing) == len(nodes),
        "request span mismatch",
    )
    return dict(task_id=task, chunks=len(chunks), usage=usage, timing=len(timing))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--model", type=Path, required=True)
    args = p.parse_args()
    print(json.dumps(verify(args.directory, args.model), indent=2))
