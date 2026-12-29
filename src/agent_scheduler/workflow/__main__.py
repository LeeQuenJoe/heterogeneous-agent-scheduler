"""Run an isolated document analysis against a verified local Qwen2.5 deployment."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from ..measurement import owned_gpu_smoke as owned
from ..measurement.collector import Collector
from ..measurement.hardware_runtime import active, atomic_json
from .apps import APPS, DEFAULT
from .document import ROOT
from .scheduler import CpuGate, Session


async def run(args: argparse.Namespace) -> None:
    os.environ["LANGSMITH_TRACING"] = "false"
    os.environ["LANGCHAIN_TRACING_V2"] = "false"
    from importlib import import_module

    from tokenizers import Tokenizer

    import_module("langgraph.graph")

    app = APPS[args.app]
    paths = [args.source, *args.also]
    if not 0 <= args.interval_ms <= 10000 or len(paths) > 8:
        raise ValueError("expected at most eight documents and interval in [0, 10000] ms")
    corpus = None
    if args.reference_dir:
        directory = args.reference_dir.resolve(strict=True)
        excluded = {f.resolve() for f in paths}
        docs = {}
        for f in sorted(directory.rglob("*.md")):
            if (
                not f.is_symlink()
                and f.resolve().is_relative_to(directory)
                and f.resolve() not in excluded
            ):
                docs[f.relative_to(directory).as_posix()] = f.read_text(encoding="utf8")
        corpus = json.dumps(docs, ensure_ascii=False, sort_keys=True)
        if not docs or len(corpus.encode()) > 256000:
            raise ValueError("empty or oversized reference set")
    sources = [path.read_bytes() for path in paths]
    for source in sources:
        if not 0 < len(source) <= 12000 or not source.decode().strip() or b"<|" in source:
            raise ValueError("expected bounded plain UTF-8 input")
    if owned.model_fingerprint(args.model)["sha256"] != args.model_sha256:
        raise ValueError("model fingerprint mismatch")
    tokenizer = Tokenizer.from_file(str(args.model / "tokenizer.json"))
    if (
        tokenizer.token_to_id("<|im_start|>") != 151644
        or tokenizer.token_to_id("<|im_end|>") != 151645
    ):
        raise ValueError("requires Qwen2.5 ChatML tokenizer")
    entry = owned.gpu_status(args.gpu_uuid)
    if entry["temperature_c"] > 65:
        raise RuntimeError("GPU entry temperature exceeds 65 C")
    output: Path = args.output
    batch = len(paths) > 1
    tasks = ["doc-" + uuid.uuid4().hex for _ in paths]
    calls = [ROOT.declaration(t) for t in tasks]
    folders = [output / f"task-{i + 1:02}" if batch else output for i in range(len(paths))]
    inputs: list[dict[str, Any]] = [
        dict(
            task_id=tasks[i],
            name=path.name,
            source_sha256=hashlib.sha256(sources[i]).hexdigest(),
            offset_ms=i * args.interval_ms,
        )
        for i, path in enumerate(paths)
    ]

    async def workload(
        collector: Collector,
        clock: str,
        gpu: Callable[..., Awaitable[bool]],
        stopped: asyncio.Event,
        ledger: dict[str, dict[str, int]],
    ) -> bool:
        runtime = active.get()
        if runtime is None:
            raise RuntimeError("no runtime")
        manifest = json.loads((output / "manifest.json").read_text())
        manifest["calls"] = calls
        gate = CpuGate(args.cpu_slots, corpus)
        if corpus is not None:
            (output / "references.json").write_bytes(corpus.encode())
        for source, folder in zip(sources, folders, strict=True):
            if batch:
                folder.mkdir()
            (folder / "source.md").write_bytes(source)

        # Do not let the first graph's synchronous construction delay other batch arrivals.
        async def event(task: str, kind: str, **payload: Any) -> None:
            await collector.emit(
                dict(
                    type=kind,
                    t_ns=time.monotonic_ns(),
                    clock_id=clock,
                    task_id=task,
                    payload=payload,
                )
            )

        async def arrived(task: str) -> None:
            await event(task, "task_arrived", template=app.template)

        simultaneous = batch and args.interval_ms == 0
        if simultaneous:
            for task in tasks:
                await arrived(task)
        start = time.monotonic()

        async def process(i: int) -> None:
            task, source, folder = tasks[i], sources[i], folders[i]
            due = start + inputs[i]["offset_ms"] / 1000
            if due > time.monotonic():
                await asyncio.sleep(due - time.monotonic())
            if stopped.is_set():
                raise RuntimeError("batch stopped")
            session = Session(
                ROOT,
                runtime,
                collector,
                gpu,
                stopped,
                ledger,
                manifest,
                lambda s: tokenizer.encode(s, add_special_tokens=False).ids,
                task_id=task,
                cpu=gate,
            )

            if not simultaneous:
                await arrived(task)
            try:
                async with asyncio.timeout(120):
                    state = await app.run(source.decode(), session)
                if corpus is not None:
                    atomic_json(folder / "related.json", state["related"])
                atomic_json(
                    folder / "artifacts.json",
                    dict(
                        chunks=state["chunks"],
                        summaries=sorted(state["summaries"]),
                        records={name: r.record.op_id for name, r in session.done.items()},
                    ),
                )
                (folder / "report.md").write_text(state["report"] + "\n")
            except BaseException:
                session.cancel()
                await session.drain()
                await event(task, "task_ended", status="error")
                raise
            await event(task, "task_ended", status="ok")

        async with asyncio.TaskGroup() as group:
            for i in range(len(tasks)):
                group.create_task(process(i))
        return True

    stop = asyncio.Event()

    async def watch() -> None:
        while not stop.is_set():
            if args.stop_file.exists():
                stop.set()
                return
            await asyncio.sleep(0.25)

    watcher = asyncio.create_task(watch()) if args.stop_file else None
    try:
        result = await owned.run(
            output,
            external_stop=stop,
            vllm=args.vllm,
            model=args.model,
            expected_boot=args.expected_boot,
            gpu_uuid=args.gpu_uuid,
            port=args.port,
            cuda_home=args.cuda_home,
            request_tracing=True,
            workload=workload,
            manifest_calls=calls,
            scope="langgraph_document_batch_v1" if batch else "langgraph_document_v1",
            task_id=tasks[0],
            workload_tasks=True,
            warmup_requests=1,
            metrics_mode="persistent",
            temperature_stop_c=90,
            initial_gpu_max_inflight=args.gpu_slots,
            document_cpu_slots=args.cpu_slots,
            document_engine_seqs=args.engine_seqs,
            document_order=args.order,
            manifest_metadata=dict(
                reference_sha256=None
                if corpus is None
                else hashlib.sha256(corpus.encode()).hexdigest(),
                application=app.key,
                tasks=[dict(task_id=t, template=app.template) for t in tasks],
                inputs=inputs,
                source_sha256=None if batch else inputs[0]["source_sha256"],
                workflow_timeout_s=120,
                entry_max_c=65,
                entry_c=entry["temperature_c"],
                initial_calls=list(calls),
            ),
        )
    finally:
        if watcher:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
    if not result["owned_workload_complete"] or result["status"] != "passed_checks":
        raise RuntimeError(f"invalid workflow, inspect {output}/validation.json")
    for folder in folders:
        print(folder / "report.md")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stop-file", type=Path)
    p.add_argument("--app", choices=tuple(APPS), default=DEFAULT)
    p.add_argument("source", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--also", type=Path, action="append", default=[])
    p.add_argument("--interval-ms", type=int, default=0)
    p.add_argument("--reference-dir", type=Path)
    p.add_argument("--engine-seqs", type=int, choices=(1, 2), default=1)
    p.add_argument("--cpu-slots", type=int, choices=(1, 2), default=1)
    p.add_argument("--gpu-slots", type=int, choices=(1, 2), default=1)
    p.add_argument("--order", choices=("fifo", "round_robin"), default="fifo")
    for name in ("vllm", "model", "cuda-home"):
        p.add_argument("--" + name, type=Path, required=True)
    for name in ("gpu-uuid", "expected-boot", "model-sha256"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--port", type=int, required=True)
    asyncio.run(run(p.parse_args()))


if __name__ == "__main__":
    main()
