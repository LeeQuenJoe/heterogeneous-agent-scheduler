"""OBS-01: monotonic scheduling and per-window diagnostic evidence."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from .metrics_worker import MetricsClient

Row = dict[str, Any]
PERIOD_NS = 200_000_000


class SamplingStats:
    def __init__(self) -> None:
        self.ticks: list[Row] = []
        self.client: MetricsClient | None = None
        self.window: dict[str, Row] = {}
        self.origin_ns = 0

    def mark(self, key: str) -> None:
        self.window[key] = dict(
            t_ns=time.monotonic_ns(),
            runner_s=time.process_time(),
            worker_s=None if self.client is None else self.client.cpu_s(),
        )

    def report(self) -> Row:
        return dict(
            period_ns=PERIOD_NS,
            origin_ns=self.origin_ns,
            ticks=self.ticks,
            window=self.window,
            workers=[] if self.client is None else self.client.exits,
        )

    async def drive(self, refresh: Callable[[], Awaitable[Row]], stopped: asyncio.Event) -> None:
        """One task at a time; count missed slots without issuing catch-up requests."""
        self.origin_ns = time.monotonic_ns()
        due = self.origin_ns + PERIOD_NS
        while not stopped.is_set():
            await asyncio.sleep(max(0, due - time.monotonic_ns()) / 1e9)
            if stopped.is_set():
                return
            now = time.monotonic_ns()
            while due + PERIOD_NS <= now:
                self.ticks.append(dict(due_ns=due, status="skipped"))
                due += PERIOD_NS
            tick: Row = dict(due_ns=due, start_ns=now, status="pending")
            self.ticks.append(tick)
            try:
                result = await refresh()
                tick.update(
                    status="valid" if result["sample"]["valid"] else "invalid",
                    event_id=result["event_id"],
                )
            except asyncio.CancelledError:
                tick.update(status="cancelled")
                raise
            except Exception as exc:
                tick.update(status="failed", error=repr(exc))
                stopped.set()
                raise
            finally:
                tick["end_ns"] = time.monotonic_ns()
                due += PERIOD_NS
                while due <= tick["end_ns"]:
                    self.ticks.append(dict(due_ns=due, status="skipped"))
                    due += PERIOD_NS
