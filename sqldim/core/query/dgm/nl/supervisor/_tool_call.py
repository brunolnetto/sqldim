"""DGM Supervisor — running one tool call that opens a dataset (§12.2, §12.11).

What ``dgm_query`` and ``dgm_sensitivity_sweep`` share: loading the dataset,
stopping the work when the token is set or the time is over, and turning every
end into a typed :class:`ToolCallResult`.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Coroutine
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel

from sqldim.core.query.dgm.nl.pipeline import (
    AgentTimeout,
    AgentUnavailable,
    ResultPayload,
)
from sqldim.core.query.dgm.nl.supervisor._auth import AccessDenied
from sqldim.core.query.dgm.nl.supervisor._declared_model import DeclarationUnavailable
from sqldim.core.query.dgm.nl.supervisor._types import (
    OpenQuestion,
    CallStatus,
    ToolCallRequest,
    ToolCallResult,
    ToolContext,
    ToolErrorKind,
    zero_cost,
)
from sqldim.core.query.dgm.planner._gate import BudgetDecisionKind
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime import RuntimeAPIError

__all__ = [
    "ERROR_KINDS",
    "Answered",
    "CallFailed",
    "DatasetHost",
    "Opened",
    "Progress",
    "answered",
    "local_dataset",
    "row_dicts",
    "run_call",
]

POLL_SECONDS = 0.05

ERROR_KINDS: dict[str, ToolErrorKind] = {
    "UNAUTHORIZED": ToolErrorKind.UNAUTHORIZED,
    "UNSUPPORTED": ToolErrorKind.UNSUPPORTED,
    "NOT_IMPLEMENTED": ToolErrorKind.NOT_IMPLEMENTED,
    "NOT_CONFIGURED": ToolErrorKind.NOT_IMPLEMENTED,
}
"""Error codes of the runtime APIs that have a kind of their own here."""


class CallFailed(Exception):
    """The call ends without data; the fields are those of its result."""

    def __init__(
        self,
        kind: ToolErrorKind,
        message: str,
        *,
        status: CallStatus = CallStatus.FAILED,
        decision: BudgetDecisionKind | None = None,
        retryable: bool = False,
        **context: Any,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.status = status
        self.decision = decision
        self.retryable = retryable
        self.context = context


@dataclass
class Progress:
    """What a running call has cost and done so far.

    ``context`` is added to the error of a call that does not succeed,
    whatever ended it.  ``trace`` and ``open_question`` are set on the result,
    however it ended.
    """

    cost: CostEstimate = field(default_factory=zero_cost)
    context: dict[str, Any] = field(default_factory=dict)
    trace: dict[str, Any] | None = None
    open_question: OpenQuestion | None = None


class Opened:
    """A dataset loaded in a worker thread.

    A load cannot be interrupted.  If the call ends first, the thread closes
    the dataset as soon as it has it, so none is left behind.
    """

    def __init__(self, manager: AbstractContextManager[Any]) -> None:
        self._manager = manager
        self._lock = threading.Lock()
        self._opened = self._closed = False

    def _open(self) -> Any:
        opened = self._manager.__enter__()
        with self._lock:
            self._opened = True
            abandoned = self._closed
        if abandoned:
            self._manager.__exit__(None, None, None)
        return opened

    async def __aenter__(self) -> Any:
        try:
            return await asyncio.to_thread(self._open)
        except asyncio.CancelledError:
            self._close()
            raise

    async def __aexit__(self, *exc: object) -> None:
        self._close()

    def _close(self) -> None:
        with self._lock:
            self._closed = True
            opened = self._opened
        if opened:
            self._manager.__exit__(None, None, None)


def row_dicts(result: ResultPayload) -> list[dict[str, Any]]:
    """The rows by column name; refused if two columns share one."""
    if len(set(result.columns)) != len(result.columns):
        raise CallFailed(
            ToolErrorKind.INVALID_OUTPUT,
            "two columns of the result have the same name; a row would lose one",
            columns=result.columns,
        )
    return [dict(zip(result.columns, row, strict=True)) for row in result.rows]


#: ``open_dataset`` of :mod:`sqldim.application.nl_host`, or a host's own.
DatasetHost = Callable[..., AbstractContextManager[Any]]


def local_dataset(*args: Any, **kwargs: Any) -> AbstractContextManager[Any]:
    from sqldim.application.nl_host import open_dataset

    return open_dataset(*args, **kwargs)


@dataclass(frozen=True)
class Answered:
    """The question an earlier ``dgm_query`` answered, and its rows."""

    call_id: str
    dataset: str
    question_key: str
    question: dict[str, Any]  # NLTurnResult.question
    rows: list[dict[str, Any]] | None  # None for an accepted job


def answered(call_id: str, ctx: ToolContext) -> Answered:
    """The result of *call_id*, which the running call depends on."""
    result = ctx.results.get(call_id)
    if result is None or result.status is not CallStatus.SUCCEEDED:
        raise CallFailed(
            ToolErrorKind.DEPENDENCY_NOT_MET, f"{call_id!r} has no result to use"
        )
    data = result.data
    if not data.get("question") or len(result.datasets) != 1:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            f"the result of {call_id!r} does not hold a question",
        )
    return Answered(
        call_id,
        result.datasets[0],
        data["question_key"],
        data["question"],
        data["rows"],
    )


def _as_failed(exc: BaseException) -> CallFailed:
    """The typed end of an exception that left the work."""
    if isinstance(exc, CallFailed):
        return exc
    if isinstance(exc, DeclarationUnavailable):
        return CallFailed(exc.kind, exc.message, **exc.context)
    if isinstance(exc, AccessDenied):
        return CallFailed(ToolErrorKind.UNAUTHORIZED, str(exc))
    if isinstance(exc, AgentTimeout):
        return CallFailed(ToolErrorKind.TIMEOUT, str(exc), retryable=True)
    if isinstance(exc, AgentUnavailable):
        return CallFailed(ToolErrorKind.TOOL_FAILURE, str(exc), retryable=True)
    if isinstance(exc, RuntimeAPIError):
        kind = ERROR_KINDS.get(exc.code, ToolErrorKind.TOOL_FAILURE)
        return CallFailed(kind, str(exc), code=exc.code)
    return CallFailed(
        ToolErrorKind.TOOL_FAILURE,
        "the call failed while it was running",
        exception=type(exc).__name__,
        detail=str(exc),
    )


def _time_limit(ctx: ToolContext) -> float:
    """Seconds this call may run, less what stopping and reporting takes."""
    allowed = ctx.budget.max_wall_time.total_seconds()
    return allowed - min(0.5, allowed / 10)


async def _stop(work: asyncio.Task[Any]) -> None:
    """Cancel *work* and wait until it has let go of the dataset."""
    work.cancel()
    await asyncio.wait({work})
    if not work.cancelled():
        work.exception()  # it is over; whatever it raised changes nothing


async def _finished(work: asyncio.Task[Any], ctx: ToolContext) -> CallFailed | None:
    """Wait for *work*; the reason to stop it if the token or the clock says so."""
    loop = asyncio.get_running_loop()
    end = loop.time() + _time_limit(ctx)
    while True:
        left = end - loop.time()
        done, _ = await asyncio.wait({work}, timeout=max(0, min(POLL_SECONDS, left)))
        if done:
            return None
        if ctx.cancel.cancelled:
            return CallFailed(
                ToolErrorKind.CANCELLED,
                "the call was cancelled while it was running",
                status=CallStatus.CANCELLED,
            )
        if left <= 0:
            return CallFailed(
                ToolErrorKind.TIMEOUT, "no answer within the time limit", retryable=True
            )


def _failure(
    request: ToolCallRequest, f: CallFailed, progress: Progress
) -> ToolCallResult:
    return ToolCallResult.failure(
        request,
        f.status,
        f.kind,
        f.message,
        retryable=f.retryable,
        context={**progress.context, **f.context},
        decision=f.decision,
    )


async def run_call(
    request: ToolCallRequest,
    ctx: ToolContext,
    progress: Progress,
    answer: Coroutine[Any, Any, tuple[BaseModel, BudgetDecisionKind | None]],
) -> ToolCallResult:
    """The typed result of *answer*: its data, and the gate's decision if it asked."""
    started = datetime.now(timezone.utc)
    work = asyncio.create_task(answer)
    try:
        stopped = await _finished(work, ctx)
        if stopped is not None:
            await _stop(work)
            raise stopped
        data, decision = work.result()
    except asyncio.CancelledError:
        await _stop(work)
        raise
    except Exception as exc:  # noqa: BLE001 — each end is a typed result
        result = _failure(request, _as_failed(exc), progress)
    else:
        result = ToolCallResult(
            call_id=request.call_id,
            tool_name=request.tool_name,
            status=CallStatus.SUCCEEDED,
            data=data.model_dump(),
            decision=decision,
            datasets=list(request.datasets or []),
            attempts=1,
        )
    times = {"started_at": started, "finished_at": datetime.now(timezone.utc)}
    seen = {
        "cost_actual": progress.cost,
        "trace": progress.trace,
        "open_question": progress.open_question,
    }
    return result.model_copy(update={**seen, **times})
