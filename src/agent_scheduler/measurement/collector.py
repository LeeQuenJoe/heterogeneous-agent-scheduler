"""Single-process JSONL collector. emit acknowledges enqueue, flush acknowledges OS flush."""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any

TYPES = frozenset(
    (
        "run_started run_ended task_arrived task_ended ready wait wake reserve admitted sent "
        "first_output backend_end io_started unknown reconcile release end control_requested "
        "control_accepted control_rejected control_effective sample_collected collector_overflow"
    ).split()
)


class CollectorError(RuntimeError):
    pass


class CollectorOverflow(CollectorError):
    pass


class Collector:
    def __init__(
        self,
        path: Any,
        run_id: Any,
        clock_id: Any,
        *,
        queue_size: Any = 1024,
        batch_size: Any = 64,
        flush_interval: Any = 0.1,
        fsync: Any = False,
    ) -> None:
        if queue_size < 1 or batch_size < 1 or flush_interval <= 0:
            raise ValueError("positive queue, batch, and interval required")
        self.path = Path(path)
        self.run_id, self.clock_id = run_id, clock_id
        self.queue: asyncio.Queue[Any] = asyncio.Queue(queue_size)
        self.batch_size, self.flush_interval, self.fsync = batch_size, flush_interval, fsync
        self.seq = self.flushed_seq = 0
        self._task: asyncio.Task[Any] | None = None
        self._close_task: asyncio.Task[Any] | None = None
        self._failure: BaseException | None = None
        self._closing = self._closed = False
        self._pending: set[asyncio.Future[Any]] = set()

    async def start(self) -> Any:
        if self._task is not None:
            raise CollectorError("already started")
        # Exclusive creation prevents accidental append to another execution.
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("x", encoding="utf-8")
        self._task = asyncio.create_task(self._writer())
        return self

    def _check(self) -> Any:
        if self._failure:
            raise self._failure
        if self._task is None or self._closing or self._closed:
            raise CollectorError("collector is not accepting events")

    def _record(self, event: Any) -> Any:
        if not isinstance(event, dict) or event.get("type") not in TYPES:
            raise ValueError("unknown event type")
        reserved = {"seq", "event_id", "emitted_ns", "emitted_clock_id", "run_id", "schema_version"}
        if reserved.intersection(event):
            raise ValueError("collector-owned fields supplied")
        if (
            not isinstance(event.get("t_ns"), int)
            or isinstance(event["t_ns"], bool)
            or not 0 <= event["t_ns"] < 2**63
        ):
            raise ValueError("t_ns must be nonnegative integer")
        if not isinstance(event.get("clock_id"), str) or not event["clock_id"]:
            raise ValueError("clock_id required")
        if not isinstance(event.get("payload", {}), dict):
            raise ValueError("payload must be an object")
        # Round trip provides an immutable snapshot and rejects NaN/unserializable data.
        copied = json.loads(json.dumps(event, allow_nan=False))
        self.seq += 1
        for k in (
            "task_id",
            "call_id",
            "attempt_id",
            "reason",
            "control_version",
            "caused_by_event_id",
            "reservation_id",
        ):
            copied.setdefault(k, None)
        copied.setdefault("payload", {})
        copied.update(
            schema_version="0.0.0-draft",
            run_id=self.run_id,
            seq=self.seq,
            event_id=f"{self.run_id}:{self.seq}",
            emitted_ns=time.monotonic_ns(),
            emitted_clock_id=self.clock_id,
        )
        return copied

    async def emit(self, event: Any) -> Any:
        self._check()
        # No suspension between seq allocation and enqueue; caller's admission lock
        # can cover this call and its ready queue insertion without collector I/O.
        if self.queue.full():
            self._failure = CollectorOverflow("queue full; stop admission; run invalid")
            raise self._failure
        record = self._record(event)
        self.queue.put_nowait(("event", record))
        return dict(seq=record["seq"], event_id=record["event_id"])

    async def _command(self, command: Any) -> Any:
        assert self._task is not None
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending.add(future)
        enqueue = asyncio.create_task(self.queue.put((command, future)))
        try:
            done, _ = await asyncio.wait((enqueue, self._task), return_when=asyncio.FIRST_COMPLETED)
            if future.done():
                return future.result()
            if self._task in done:
                if not enqueue.done():
                    enqueue.cancel()
                await self._task
                raise self._failure or CollectorError("writer stopped")
            await enqueue
            return await future
        finally:
            self._pending.discard(future)
            if future.done() and not future.cancelled():
                future.exception()  # Retrieve failure even when writer termination won the race.
            else:
                future.cancel()
            if not enqueue.done():
                enqueue.cancel()

    async def flush(self) -> Any:
        self._check()
        return await self._command("flush")

    async def close(self) -> Any:
        if self._task is None:
            raise CollectorError("not started")
        if self._close_task is None:
            # All callers share one close operation. Cancelling a caller does not
            # cancel draining the writer or strand another close caller.
            self._closing = True
            self._close_task = asyncio.create_task(self._finish_close())
        return await asyncio.shield(self._close_task)

    async def _finish_close(self) -> Any:
        assert self._task is not None
        try:
            if not self._failure:
                await self._command("close")
            await self._task
            if self._failure:
                raise self._failure
            return self.flushed_seq
        finally:
            self._closed = True

    def _write_and_flush(self, records: list[Any]) -> None:
        # Only the writer coroutine submits work, so file operations never overlap.
        self._file.writelines(json.dumps(row, allow_nan=False) + "\n" for row in records)
        self._file.flush()
        if self.fsync:
            os.fsync(self._file.fileno())

    async def _flush_batch(self, records: list[Any], last_seq: int) -> None:
        await asyncio.to_thread(self._write_and_flush, records)
        self.flushed_seq = last_seq
        records.clear()

    async def _writer(self) -> Any:
        records: list[Any] = []
        last_seq = 0
        deadline = asyncio.get_running_loop().time() + self.flush_interval
        try:
            while True:
                if isinstance(self._failure, CollectorOverflow) and self.queue.empty():
                    marker = self._record(
                        dict(
                            type="collector_overflow",
                            t_ns=time.monotonic_ns(),
                            clock_id=self.clock_id,
                            reason="queue_full",
                            payload={"run_status": "invalid"},
                        )
                    )
                    records.append(marker)
                    last_seq = marker["seq"]
                    await self._flush_batch(records, last_seq)
                    break
                timeout = max(0.000001, deadline - asyncio.get_running_loop().time())
                try:
                    kind, item = await asyncio.wait_for(self.queue.get(), timeout)
                except asyncio.TimeoutError:
                    await self._flush_batch(records, last_seq)
                    deadline = asyncio.get_running_loop().time() + self.flush_interval
                    continue
                if kind == "event":
                    records.append(item)
                    last_seq = item["seq"]
                    if len(records) >= self.batch_size:
                        await self._flush_batch(records, last_seq)
                        deadline = asyncio.get_running_loop().time() + self.flush_interval
                else:
                    await self._flush_batch(records, last_seq)
                    deadline = asyncio.get_running_loop().time() + self.flush_interval
                    if not item.done():
                        item.set_result(self.flushed_seq)
                    if kind == "close":
                        break
        except BaseException as exc:
            self._failure = CollectorError(f"writer failed: {type(exc).__name__}: {exc}")
        finally:
            try:
                await asyncio.to_thread(self._file.close)
            except Exception as exc:
                self._failure = CollectorError(f"close failed: {exc}")
            for future in self._pending:
                if not future.done():
                    future.set_exception(self._failure or CollectorError("writer stopped"))


def inspect_log(path: Any) -> Any:
    """Structural recovery only. Does not certify lifecycle/ledger correctness."""
    data = Path(path).read_bytes()
    rows, errors, offset, tail = [], [], 0, None
    for line in data.splitlines(keepends=True):
        if not line.endswith(b"\n"):
            tail = dict(offset=offset, bytes_hex=line.hex())
            errors.append("incomplete_last_line")
            break
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                errors.append(f"non_object_json_at:{offset}")
            elif (
                not isinstance(row.get("seq"), int)
                or isinstance(row.get("seq"), bool)
                or not isinstance(row.get("event_id"), str)
                or not isinstance(row.get("type"), str)
            ):
                errors.append(f"invalid_event_envelope_at:{offset}")
            else:
                rows.append(row)
        except (ValueError, UnicodeDecodeError):
            errors.append(f"invalid_json_at:{offset}")
        offset += len(line)
    seqs = [r.get("seq") for r in rows]
    if seqs != list(range(1, len(rows) + 1)):
        errors.append("sequence_gap_or_duplicate")
    ids = [r.get("event_id") for r in rows]
    if len(ids) != len(set(ids)):
        errors.append("duplicate_event_id")
    ended = bool(rows and rows[-1].get("type") == "run_ended")
    if not rows or rows[0].get("type") != "run_started":
        errors.append("missing_run_started")
    if any(r.get("type") == "collector_overflow" for r in rows):
        errors.append("collector_overflow")
    opened, closed = set(), set()
    for row in rows:
        key = (row.get("call_id"), row.get("attempt_id"))
        if row.get("type") in ("ready", "sent", "end") and (
            not isinstance(key[0], str) or not key[0] or type(key[1]) not in (int, str)
        ):
            errors.append("invalid_call_identity")
            continue
        if row.get("type") in ("ready", "sent"):
            opened.add(key)
        if row.get("type") == "end":
            closed.add(key)
    return dict(
        status="invalid" if errors else ("closed_unvalidated" if ended else "interrupted"),
        row_count=len(rows),
        last_seq=seqs[-1] if seqs else None,
        has_run_ended=ended,
        errors=errors,
        incomplete_tail=tail,
        unresolved_attempts=sorted(opened - closed, key=str),
        semantic_validation="not_performed",
    )
