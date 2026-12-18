"""Dispatch immediately on one event loop. Keep client results and later evidence separate."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any

from .contracts import ExecutionRecord, Operation, PoolInfo, ResourceView, Status

Execute = Callable[[Operation, Mapping[str, Any]], Awaitable[ExecutionRecord]]
Cancel = Callable[[str, int], Awaitable[None]]


@dataclass(frozen=True, kw_only=True)
class BackendConfirmation:
    """Both timestamps use the client clock. confirmed_ns records receipt."""

    op_id: str
    attempt_id: int
    pool_id: str
    instance_id: str
    clock_id: str
    confirmed_ns: int
    backend_status: str
    backend_end_ns: int | None = None


def _context_error(op: Operation, info: PoolInfo) -> str | None:
    prompt = op.payload.get("prompt_token_ids", op.payload.get("prompt"))
    count = len(prompt) if isinstance(prompt, (list, tuple)) else None
    declared = op.demand.get("input_tokens", count)
    cap = op.demand.get("max_output_tokens", op.demand.get("output_tokens"))
    requested = op.payload.get("max_tokens", cap)
    if (
        type(declared) is not int
        or declared < 0
        or (count is not None and count > declared)
        or type(cap) is not int
        or cap <= 0
        or type(requested) is not int
        or cap != requested
    ):
        return "invalid_context_demand"
    if info.max_context_tokens is None or declared + cap > info.max_context_tokens:
        return "context_exceeded"
    return None


def _valid_record_times(result: ExecutionRecord, now: int) -> bool:
    # Transport send, first output and actual backend end are optional observations.
    times = (
        result.sent_ns,
        result.first_output_ns,
        result.backend_end_ns,
        result.confirmed_ns,
        result.end_ns,
    )
    if result.end_ns is None or any(
        type(t) is not int or not 0 <= t <= now for t in times if t is not None
    ):
        return False
    if result.terminal_known and result.status != "rejected" and result.confirmed_ns is None:
        return False
    # Buffered output may arrive after the backend ended. Both events must precede
    # confirmation and client completion, but neither implies the other's timestamp.
    for middle in (result.first_output_ns, result.backend_end_ns):
        observed = [
            t for t in (result.sent_ns, middle, result.confirmed_ns, result.end_ns) if t is not None
        ]
        if observed != sorted(observed):
            return False
    return True


class BoundExecutionPort:
    """One instance-aware pool port. Repeated submissions share their original client result."""

    def __init__(
        self,
        view: ResourceView,
        pool_id: str,
        execute: Execute,
        *,
        cancel: Cancel | None = None,
        max_state_age_ms: int = 1000,
        clock: Callable[[], int] = time.monotonic_ns,
        clock_id: str,
    ) -> None:
        if not clock_id:
            raise ValueError("pool clock domain required")
        if max_state_age_ms < 0:
            raise ValueError("negative state freshness limit")
        self.pool_id = pool_id
        self.view = view
        self._execute = execute
        self._cancel = cancel
        self._max_age = max_state_age_ms
        self._clock = clock
        self._clock_id = clock_id
        self._attempts: dict[tuple[str, int], asyncio.Task[ExecutionRecord]] = {}
        self._active: set[tuple[str, int]] = set()
        self._cancel_sent: set[tuple[str, int]] = set()
        self._confirmations: dict[tuple[str, int], BackendConfirmation] = {}

    async def submit(
        self, op: Operation, expected_instance_id: str, options: Mapping[str, Any] | None = None
    ) -> ExecutionRecord:
        key = op.op_id, op.attempt_id
        if key not in self._attempts:
            # Operation recursively freezes the payload; use that same boundary for options.
            controls = replace(op, payload=dict(options or {})).payload
            self._attempts[key] = asyncio.create_task(self._run(op, expected_instance_id, controls))
        return await asyncio.shield(self._attempts[key])

    async def _run(
        self, op: Operation, expected: str, options: Mapping[str, Any]
    ) -> ExecutionRecord:
        instance = None
        sent_controls: Mapping[str, Any] = {}
        key = op.op_id, op.attempt_id

        def record(status: Status, reason: str, known: bool) -> ExecutionRecord:
            return ExecutionRecord(
                task_id=op.task_id,
                op_id=op.op_id,
                attempt_id=op.attempt_id,
                pool_id=op.pool_id,
                instance_id=instance,
                status=status,
                terminal_known=known,
                end_ns=self._clock(),
                clock_id=self._clock_id,
                error=reason,
                unapplied_controls=tuple(sorted(set(options) - set(sent_controls))),
            )

        try:
            snapshot = self.view.snapshot()
            if snapshot.clock_id != self._clock_id:
                return record("rejected", "snapshot_clock_mismatch", True)
            info = snapshot.pools.get(op.pool_id)
            if info is None or op.pool_id != self.pool_id:
                return record("rejected", "unknown_pool", True)
            state = snapshot.states[op.pool_id]
            instance = state.instance_id
            if not expected or instance != expected:
                return record("rejected", "instance_mismatch", True)
            if state.health != "ready":
                return record("rejected", "pool_unavailable", True)
            if state.clock_id != self._clock_id:
                return record("rejected", "state_clock_mismatch", True)
            now = self._clock()
            if (
                state.age_ms is None
                or state.age_ms > self._max_age
                or type(state.observed_ns) is not int
                or state.observed_ns < 0
                or not 0 <= now - state.observed_ns <= self._max_age * 1_000_000
            ):
                return record("rejected", "stale_state", True)
            if info.kind != op.kind:
                return record("rejected", "kind_mismatch", True)
            if info.kind == "llm":
                reason = _context_error(op, info)
                if reason:
                    return record("rejected", reason, True)
            sent_controls = {
                name: value
                for name, value in options.items()
                if info.capabilities.get(name) is True
            }
        except Exception as exc:
            return record("rejected", f"resource_view_error: {exc}", True)

        if info.capabilities.get("cancel") is True:
            self._active.add(key)
        try:
            async with asyncio.timeout(op.timeout_s):
                result = await self._execute(op, MappingProxyType(dict(sent_controls)))
            if (result.task_id, result.op_id, result.attempt_id, result.pool_id) != (
                op.task_id,
                op.op_id,
                op.attempt_id,
                op.pool_id,
            ) or result.instance_id != instance:
                return record("failed", "unmatched_backend_record", False)
            if result.clock_id != self._clock_id:
                return record("failed", "backend_clock_mismatch", False)
            if not _valid_record_times(result, self._clock()):
                return record("failed", "invalid_backend_timestamps", False)
            missing = set(options) - set(sent_controls)
            return replace(
                result, unapplied_controls=tuple(sorted(missing | set(result.unapplied_controls)))
            )
        except TimeoutError:
            return record("timed_out", "backend_timeout", False)
        except asyncio.CancelledError:
            return record("cancelled", "backend_wait_cancelled", False)
        except Exception as exc:
            return record("failed", f"backend_error: {exc}", False)
        finally:
            self._active.discard(key)
            self._cancel_sent.discard(key)

    async def cancel(self, op_id: str, attempt_id: int) -> None:
        key = op_id, attempt_id
        if self._cancel is None or key not in self._active or key in self._cancel_sent:
            return
        self._cancel_sent.add(key)
        try:
            await self._cancel(op_id, attempt_id)
        except BaseException:
            self._cancel_sent.discard(key)
            raise

    def reconcile(self, evidence: BackendConfirmation) -> BackendConfirmation:
        key = evidence.op_id, evidence.attempt_id
        task = self._attempts.get(key)
        if task is None or not task.done():
            raise ValueError("client result required before reconciliation")
        result = task.result()
        if result.terminal_known or (evidence.pool_id, evidence.instance_id) != (
            result.pool_id,
            result.instance_id,
        ):
            raise ValueError("confirmation must match an unresolved attempt")
        if (
            evidence.clock_id != self._clock_id
            or result.clock_id != self._clock_id
            or result.end_ns is None
            or not result.end_ns <= evidence.confirmed_ns <= self._clock()
            or evidence.backend_status not in ("succeeded", "failed", "cancelled", "timed_out")
        ):
            raise ValueError("invalid terminal confirmation")
        if (
            evidence.backend_end_ns is not None
            and not 0 <= evidence.backend_end_ns <= evidence.confirmed_ns
        ):
            raise ValueError("invalid backend end time")
        previous = self._confirmations.setdefault(key, evidence)
        if previous != evidence:
            raise ValueError("conflicting terminal confirmation")
        return previous


class ExecutionRouter:
    """Own attempt identities across named pools, including cancellation routing."""

    def __init__(self, ports: Iterable[BoundExecutionPort]) -> None:
        self._ports: dict[str, BoundExecutionPort] = {}
        for port in ports:
            if port.pool_id in self._ports:
                raise ValueError("duplicate pool")
            self._ports[port.pool_id] = port
        if not self._ports:
            raise ValueError("at least one pool clock domain required")
        first = next(iter(self._ports.values()))
        self._clock_id = first._clock_id
        self._clock = first._clock
        if any(port._clock_id != self._clock_id for port in self._ports.values()):
            raise ValueError("all routed pools must share the same clock domain")
        self._unknown: dict[tuple[str, int], ExecutionRecord] = {}
        self._routes: dict[tuple[str, int], BoundExecutionPort] = {}

    async def submit(
        self, op: Operation, expected_instance_id: str, options: Mapping[str, Any] | None = None
    ) -> ExecutionRecord:
        key = op.op_id, op.attempt_id
        if key in self._unknown:
            return self._unknown[key]
        port = self._routes.get(key)
        if port is None:
            port = self._ports.get(op.pool_id)
            if port is None:
                self._unknown[key] = ExecutionRecord(
                    task_id=op.task_id,
                    op_id=op.op_id,
                    attempt_id=op.attempt_id,
                    pool_id=op.pool_id,
                    instance_id=None,
                    status="rejected",
                    error="unknown_pool",
                    terminal_known=True,
                    end_ns=self._clock(),
                    clock_id=self._clock_id,
                    unapplied_controls=tuple(sorted(options or {})),
                )
                return self._unknown[key]
            self._routes[key] = port
        return await port.submit(op, expected_instance_id, options)

    async def cancel(self, op_id: str, attempt_id: int) -> None:
        port = self._routes.get((op_id, attempt_id))
        if port:
            await port.cancel(op_id, attempt_id)

    def reconcile(self, evidence: BackendConfirmation) -> BackendConfirmation:
        return self._routes[(evidence.op_id, evidence.attempt_id)].reconcile(evidence)
