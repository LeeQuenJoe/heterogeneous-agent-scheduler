"""Execute predeclared task DAGs with asynchronous real GPU and CPU callbacks."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

Row = dict[str, Any]
Callback = Callable[[Row, Row], Awaitable[Any]]


async def run_workload(
    tasks: list[Row],
    gpu: Callback,
    cpu: Callback,
    *,
    observe: Callable[[str, Row, Row], Awaitable[Any]] | None = None,
) -> bool:
    """Callbacks receive (task, row). Simulated IO sleeps for its declared duration."""

    async def execute(task: Row) -> None:
        await asyncio.sleep(task["arrival_offset_ms"] / 1000)
        completed: set[str] = set()
        pending = list(task["calls"])

        async def call(row: Row) -> None:
            if observe:
                await observe("start", task, row)
            if row["kind"] == "io":
                await asyncio.sleep(row["io_ms"] / 1000)
            else:
                ok = await {"gpu": gpu, "cpu": cpu}[row["kind"]](task, row)
                if ok is False:
                    raise RuntimeError(f"Unconfirmed terminal for {row['call_id']}")
            if observe:
                await observe("end", task, row)

        while pending:
            ready = [row for row in pending if completed.issuperset(row["deps"])]
            if not ready:
                raise ValueError("Unresolvable DAG dependencies")
            outcomes = await asyncio.gather(*(call(row) for row in ready), return_exceptions=True)
            for outcome in outcomes:
                if isinstance(outcome, BaseException):
                    raise outcome
            completed.update(row["call_id"] for row in ready)
            pending = [row for row in pending if row["call_id"] not in completed]

    results = await asyncio.gather(*(execute(task) for task in tasks), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return True
