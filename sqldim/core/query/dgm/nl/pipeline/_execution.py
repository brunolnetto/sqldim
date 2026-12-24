"""Running one admitted plan to its last row, or stopping it (§11.10 ``execution``)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from sqldim.core.query.dgm.nl.pipeline._errors import ExecutionFailed
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    BudgetDecisionModel,
    ResultPayload,
)
from sqldim.core.query.dgm.planner._ir import PlanIRError
from sqldim.core.query.dgm.planner._targets import ExportPlan
from sqldim.core.query.dgm.runtime import (
    ExecutionResult,
    PlanExecutor,
    RuntimeAPIError,
)

__all__ = ["run_plan"]

STOP_EVERY_S = 0.05
STOP_ATTEMPTS = 100
"""How often, and how many times, a cancelled statement is interrupted."""

Emit = Callable[[Any], None]


def _drain(result: ExecutionResult, emit: Emit) -> list[list[Any]]:
    """Every row of *result*; chunks are also emitted as they are fetched."""
    if result.chunks is None:
        return [list(r) for r in result.rows or []]
    rows: list[list[Any]] = []
    for i, chunk in enumerate(result.chunks):
        part = [list(r) for r in chunk]
        emit({"type": "rows", "chunk": i, "columns": result.columns, "rows": part})
        rows += part
    return rows


def _execute(
    executor: PlanExecutor, plan: ExportPlan, d: BudgetDecisionModel, emit: Emit
) -> ResultPayload:
    try:
        result = executor.run(plan, d.runs_as, page_size=d.page_size)
        rows = _drain(result, emit)
    except (RuntimeAPIError, PlanIRError):
        raise
    except Exception as exc:  # noqa: BLE001 — the backend's own error types
        raise ExecutionFailed(f"{type(exc).__name__}: {exc}") from exc
    return ResultPayload.model_validate(
        {
            "mode": result.mode,
            "columns": list(result.columns),
            "rows": rows,
            "chunk_size": result.chunk_size,
            "query_text": result.query_text,
            "datasets": sorted(result.datasets),
        }
    )


async def _stop(work: asyncio.Future[Any], executor: PlanExecutor) -> None:
    """Interrupt the backend until the thread of *work* has ended.

    An interrupt sent before the statement starts is lost, so it is repeated.
    """
    for _ in range(STOP_ATTEMPTS):
        executor.cancel()
        done, _pending = await asyncio.wait({work}, timeout=STOP_EVERY_S)
        if done:
            work.exception()  # the interruption itself; the caller is over
            return


async def run_plan(
    executor: PlanExecutor, plan: ExportPlan, d: BudgetDecisionModel, emit: Emit
) -> ResultPayload:
    """Every row of *plan*, delivered as *d* says; cancelling stops the query."""
    work = asyncio.ensure_future(asyncio.to_thread(_execute, executor, plan, d, emit))
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        await _stop(work, executor)  # the thread outlives the task
        raise
