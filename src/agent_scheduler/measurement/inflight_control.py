"""Serialize FIFO or per-document round-robin GPU admission and versioned limits."""

from __future__ import annotations

import asyncio
import re
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

KNOB = "gpu.max_inflight"
Row = dict[str, Any]
Emit = Callable[..., Awaitable[Row]]


def check_limits(initial: int, ceiling: int) -> None:
    if type(initial) is not int or type(ceiling) is not int or not 1 <= initial <= ceiling:
        raise ValueError("expected positive integer bounds: initial <= ceiling")


class InflightControl:
    """The caller writes the shared ledger and emits admitted while holding admission()."""

    def __init__(
        self,
        run_id: str,
        limit: int,
        ceiling: int,
        kv_budget: int,
        ledger: dict[str, Any],
        emit: Emit,
        stopped: asyncio.Event,
        *,
        rotation: tuple[str, ...] = (),
    ) -> None:
        check_limits(limit, ceiling)
        self.run_id, self.limit, self.ceiling = run_id, limit, ceiling
        self.kv_budget, self.ledger, self.emit = kv_budget, ledger, emit
        self.stopped = stopped
        self.version = 0
        self.condition = asyncio.Condition()
        if len(set(rotation)) != len(rotation):
            raise ValueError("duplicate document in rotation")
        self.rotation = rotation
        self.cursor = 0
        self.queue: deque[tuple[object, str]] = deque()
        self.receipts: dict[str, tuple[Row, Row]] = {}
        self.last_cause: tuple[str | None, str] = (None, "gpu_capacity_available")

    def used(self, key: str) -> int:
        return sum(entry.get(key, 0) for entry in self.ledger.values())

    def head(self) -> tuple[object, str]:
        if not self.rotation:
            return self.queue[0]
        # Skip idle documents. Keep each document's oldest request first.
        return min(
            self.queue, key=lambda x: (self.rotation.index(x[1]) - self.cursor) % len(self.rotation)
        )

    @asynccontextmanager
    async def admission(self, demand: int, fields: Row) -> AsyncIterator[int]:
        if not 0 < demand <= self.kv_budget:
            raise ValueError("GPU call exceeds admission budget")
        task = fields.get("task_id", "")
        if self.rotation and task not in self.rotation:
            raise ValueError("unknown document")
        ticket = (object(), task)
        async with self.condition:
            self.queue.append(ticket)
            waiting = None
            try:
                while (
                    self.head() is not ticket
                    or self.used("gpu_slots") >= self.limit
                    or self.used("kv_tokens") + demand > self.kv_budget
                ):
                    if self.stopped.is_set():
                        raise RuntimeError("admission_stopped")
                    if waiting is None:
                        waiting = await self.emit(
                            "wait",
                            {},
                            **(fields | {"control_version": self.version}),
                            reason="gpu_capacity",
                        )
                    await self.condition.wait()
                if self.stopped.is_set():
                    raise RuntimeError("admission_stopped")
                if waiting is not None:
                    cause, reason = self.last_cause
                    await self.emit(
                        "wake",
                        {"wait_event_id": waiting.get("event_id")},
                        **(fields | {"control_version": self.version}),
                        reason=reason,
                        caused_by_event_id=cause,
                    )
                yield self.version
                if self.rotation:
                    self.cursor = (self.rotation.index(task) + 1) % len(self.rotation)
            finally:
                self.queue.remove(ticket)
                self.condition.notify_all()

    async def released(self, event_id: str | None) -> None:
        async with self.condition:
            self.last_cause = event_id, "gpu_capacity_available"
            self.condition.notify_all()

    async def wake_on_stop(self) -> None:
        await self.stopped.wait()
        async with self.condition:
            self.condition.notify_all()

    async def apply(self, command: Row) -> Row:
        if set(command) != {"run_id", "request_id", "expected_version", "knob", "value"}:
            return {"status": "rejected", "accepted": False, "reason": "invalid_fields"}
        rid, knob, target = command["request_id"], command["knob"], command["value"]
        if command["run_id"] != self.run_id:
            return {"status": "rejected", "accepted": False, "reason": "wrong_run"}
        if not isinstance(rid, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,96}", rid):
            return {"status": "rejected", "accepted": False, "reason": "invalid_request_id"}
        if knob != KNOB or type(target) is not int or type(command["expected_version"]) is not int:
            return {"status": "rejected", "accepted": False, "reason": "invalid_command"}
        async with self.condition:
            if rid in self.receipts:
                previous, receipt = self.receipts[rid]
                if previous != command:
                    return {
                        "status": "rejected",
                        "accepted": False,
                        "reason": "conflicting_request_id",
                    }
                return dict(receipt)
            before, old, inflight = self.version, self.limit, self.used("gpu_slots")
            payload = dict(
                request_id=rid,
                domain="admission",
                knob=KNOB,
                old=old,
                new=target,
                expected_version=command["expected_version"],
                version_before=before,
                inflight=inflight,
            )
            request = await self.emit("control_requested", payload, control_version=before)
            reject = None
            if self.stopped.is_set():
                reject = "admission_stopped"
            elif command["expected_version"] != before:
                reject = "stale_version"
            elif not 1 <= target <= self.ceiling:
                reject = "outside_configured_range"
            changed = reject is None and target != old
            after = before + int(changed)
            reason = reject or ("limit_changed" if changed else "no_change")
            payload = dict(
                payload, version_after=after, draining=inflight > (target if changed else old)
            )
            decision = await self.emit(
                "control_accepted" if reject is None else "control_rejected",
                payload,
                control_version=before,
                reason=reason,
                caused_by_event_id=request.get("event_id"),
            )
            if changed:
                effective = await self.emit(
                    "control_effective",
                    payload,
                    control_version=after,
                    reason=reason,
                    caused_by_event_id=decision.get("event_id"),
                )
                self.limit, self.version = target, after
                if target > old:
                    self.last_cause = effective.get("event_id"), "gpu_limit_increased"
                self.condition.notify_all()
            receipt = dict(
                run_id=self.run_id,
                request_id=rid,
                knob=KNOB,
                requested_value=target,
                effective_value=self.limit,
                version=self.version,
                version_before=before,
                version_after=after,
                reason=reason,
                accepted=reject is None,
                inflight=inflight,
                draining=inflight > self.limit,
                status="rejected" if reject else "effective" if changed else "no_change",
            )
            self.receipts[rid] = (dict(command), receipt)
            return dict(receipt)
