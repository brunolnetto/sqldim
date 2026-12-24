"""DGM Supervisor — ``dgm_query``: one non-interactive NL turn (§12.2, §12.3).

:class:`ContractQueryTool` runs the §11.10 graph, the one ``sqldim nl ask``
runs, on the dataset ``ctx.data`` opens, under the call's child budget.  There
is no user to show the options to, so (§12.2):

* the top-ranked candidate is taken, and the explanation names the others;
* a ``CLARIFY`` is not answered: the call is REJECTED with
  ``NEEDS_CLARIFICATION`` and carries the options.

How a turn ends, as a :class:`ToolCallResult`:

=============================  ===============================================
rows, or none after execution  SUCCEEDED
an accepted ``ASYNC`` job      SUCCEEDED with ``job`` and no ``rows``
gate ``REJECT``                REJECTED, ``BUDGET_REJECTED``
gate ``CLARIFY``               REJECTED, ``NEEDS_CLARIFICATION``
no question fits the text      FAILED, ``INVALID_ARGUMENTS`` with ``unresolved``
token set / time over          CANCELLED / FAILED ``TIMEOUT``, query stopped
anything else                  FAILED with the kind of the failure
=============================  ===============================================

``cost_actual`` is what the backend measured, also for a call that failed.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import datetime, timezone
from typing import Any

from langchain_core.runnables.config import var_child_runnable_config

from sqldim.core.query.dgm.nl.pipeline import (
    AgentTimeout,
    AgentUnavailable,
    NLInterfaceState,
    TurnOutcome,
)
from sqldim.core.query.dgm.nl.supervisor._auth import AccessDenied
from sqldim.core.query.dgm.nl.supervisor._declared_model import (
    DeclarationUnavailable,
    declared_model,
)
from sqldim.core.query.dgm.nl.supervisor._schemas import NLTurnResult
from sqldim.core.query.dgm.nl.supervisor._tools import (
    TOOL_VERSION,
    BaseTool,
    _capability,
)
from sqldim.core.query.dgm.nl.supervisor._tools_invariants import CostNotEstimated
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    ToolCallRequest,
    ToolCallResult,
    ToolCapabilitySchema,
    ToolContext,
    ToolErrorKind,
    zero_cost,
)
from sqldim.core.query.dgm.planner._gate import BudgetDecisionKind
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime import NotConfigured, RuntimeAPIError

__all__ = ["ContractQueryTool"]

NAME = "dgm_query"
POLL_SECONDS = 0.05

#: ``open_session`` of :mod:`sqldim.application.nl_host`, or a host's own.
SessionOpener = Callable[..., AbstractContextManager[Any]]


def _local_session(*args: Any, **kwargs: Any) -> AbstractContextManager[Any]:
    from sqldim.application.nl_host import open_session

    return open_session(*args, **kwargs)


class _Failed(Exception):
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


# ---------------------------------------------------------------------------
# The turn
# ---------------------------------------------------------------------------


class _Opened:
    """A session loaded in a worker thread.

    A load cannot be interrupted.  If the call ends first, the thread closes
    the session as soon as it has it, so no loaded dataset is left behind.
    """

    def __init__(self, manager: AbstractContextManager[Any]) -> None:
        self._manager = manager
        self._lock = threading.Lock()
        self._opened = self._closed = False

    def _open(self) -> Any:
        session = self._manager.__enter__()
        with self._lock:
            self._opened = True
            abandoned = self._closed
        if abandoned:
            self._manager.__exit__(None, None, None)
        return session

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


async def _take_first(session: Any, utterance: str) -> tuple[Any, list[str]]:
    """The turn with its first option picked: how it stands, the other options."""
    shown = await session.ask(utterance)
    if isinstance(shown, NLInterfaceState):
        return shown, []
    first, *others = shown["options"]
    end = await session.answer(
        action="select",
        option_set_version=shown["option_set_version"],
        candidate_id=first["candidate_id"],
    )
    return end, [o["description"] for o in others]


# ---------------------------------------------------------------------------
# From the turn to the contract
# ---------------------------------------------------------------------------

_KINDS: dict[str, ToolErrorKind] = {
    "UNAUTHORIZED": ToolErrorKind.UNAUTHORIZED,
    "UNSUPPORTED": ToolErrorKind.UNSUPPORTED,
    "NOT_IMPLEMENTED": ToolErrorKind.NOT_IMPLEMENTED,
    "NOT_CONFIGURED": ToolErrorKind.NOT_IMPLEMENTED,
}


def _rows(s: NLInterfaceState) -> list[dict[str, Any]] | None:
    result = s.final_result
    if result is None:
        return None
    if len(set(result.columns)) != len(result.columns):
        raise _Failed(
            ToolErrorKind.INVALID_OUTPUT,
            "two columns of the result have the same name; a row would lose one",
            columns=result.columns,
        )
    return [dict(zip(result.columns, row, strict=True)) for row in result.rows]


def _explanation(s: NLInterfaceState, others: list[str]) -> str:
    """The agent's text, then what this mode must say whatever the agent wrote."""
    assert s.selected is not None
    parts = [s.explanation or "The result could not be put into words."]
    parts.append(f"Question taken: {s.selected.description}.")
    if others:
        parts.append(f"Other readings, not run: {'; '.join(others)}.")
    if s.final_result is not None and s.final_result.warning:
        parts.append(f"Warning: {s.final_result.warning}")
    return " ".join(parts)


def _answer(s: NLInterfaceState, others: list[str]) -> NLTurnResult:
    assert s.plan is not None and s.budget_decision is not None
    return NLTurnResult(
        question_key=s.plan.question_key,
        decision=s.budget_decision.type.value,
        rows=_rows(s),
        job=s.job.model_dump() if s.job else None,
        explanation=_explanation(s, others),
        unresolved=s.entity_result.unresolved if s.entity_result else [],
    )


def _turn_failure(s: NLInterfaceState) -> _Failed:
    """Why a turn that ran to its end has no answer."""
    d = s.budget_decision
    if s.outcome is TurnOutcome.REJECTED:
        assert d is not None
        return _Failed(
            ToolErrorKind.BUDGET_REJECTED,
            str(d.reason),
            status=CallStatus.REJECTED,
            decision=d.type,
        )
    if s.outcome is TurnOutcome.NOT_QUEUED:
        return _Failed(
            ToolErrorKind.TOOL_FAILURE,
            f"the job was not accepted: {s.submission_error}",
            decision=d.type if d else None,
        )
    if s.error is None:
        return _Failed(ToolErrorKind.TOOL_FAILURE, f"the turn ended {s.outcome.value}")
    kind = _KINDS.get(s.error.code, ToolErrorKind.TOOL_FAILURE)
    context: dict[str, Any] = {"code": s.error.code, "node": s.error.node}
    if (s.error.code, s.error.node) == ("NO_CANDIDATES", "candidate_generation"):
        kind = ToolErrorKind.INVALID_ARGUMENTS
        context["unresolved"] = s.entity_result.unresolved if s.entity_result else []
    return _Failed(kind, s.error.message, decision=d.type if d else None, **context)


def _contract(end: Any, others: list[str]) -> NLTurnResult:
    """The :class:`NLTurnResult` of a turn, or :class:`_Failed`."""
    if not isinstance(end, NLInterfaceState):
        raise _Failed(
            ToolErrorKind.NEEDS_CLARIFICATION,
            "the question is too expensive as asked; pick one of the options",
            status=CallStatus.REJECTED,
            decision=BudgetDecisionKind.CLARIFY,
            options=end["options"],
        )
    if end.outcome in (TurnOutcome.ANSWERED, TurnOutcome.EMPTY, TurnOutcome.QUEUED):
        return _answer(end, others)
    raise _turn_failure(end)


def _as_failed(exc: BaseException) -> _Failed:
    """The typed end of an exception that left the turn."""
    if isinstance(exc, _Failed):
        return exc
    if isinstance(exc, DeclarationUnavailable):
        return _Failed(exc.kind, exc.message, **exc.context)
    if isinstance(exc, AccessDenied):
        return _Failed(ToolErrorKind.UNAUTHORIZED, str(exc))
    if isinstance(exc, AgentTimeout):
        return _Failed(ToolErrorKind.TIMEOUT, str(exc), retryable=True)
    if isinstance(exc, AgentUnavailable):
        return _Failed(ToolErrorKind.TOOL_FAILURE, str(exc), retryable=True)
    if isinstance(exc, RuntimeAPIError):
        kind = _KINDS.get(exc.code, ToolErrorKind.TOOL_FAILURE)
        return _Failed(kind, str(exc), code=exc.code)
    return _Failed(
        ToolErrorKind.TOOL_FAILURE,
        "the NL turn failed",
        exception=type(exc).__name__,
        detail=str(exc),
    )


# ---------------------------------------------------------------------------
# The tool
# ---------------------------------------------------------------------------


class _Meter:
    """What the call has cost so far."""

    cost: CostEstimate = zero_cost()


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


async def _finished(work: asyncio.Task[Any], ctx: ToolContext) -> _Failed | None:
    """Wait for *work*; the reason to stop it if the token or the clock says so."""
    loop = asyncio.get_running_loop()
    end = loop.time() + _time_limit(ctx)
    while True:
        left = end - loop.time()
        done, _ = await asyncio.wait({work}, timeout=max(0, min(POLL_SECONDS, left)))
        if done:
            return None
        if ctx.cancel.cancelled:
            return _Failed(
                ToolErrorKind.CANCELLED,
                "the call was cancelled while it was running",
                status=CallStatus.CANCELLED,
            )
        if left <= 0:
            return _Failed(
                ToolErrorKind.TIMEOUT, "no answer within the time limit", retryable=True
            )


class ContractQueryTool(BaseTool):
    """Contract implementation of ``dgm_query`` (D43, #153).

    *model* backs the five agents of §11.10; without one the tool cannot be
    built, so ``build_registry`` leaves it unavailable.
    """

    def __init__(
        self, model: Any, *, open_session: SessionOpener = _local_session
    ) -> None:
        if model is None:
            raise NotConfigured("dgm_query needs a model for the five agents of §11.10")
        self._model = model
        self._open_session = open_session
        self._schema = _capability(NAME, available=True, version=TOOL_VERSION)

    @property
    def capability_schema(self) -> ToolCapabilitySchema:
        return self._schema

    def cost_estimate(
        self, arguments: dict[str, Any], ctx: ToolContext
    ) -> CostEstimate:
        # There is a plan to estimate only after the model has read the text;
        # the gate then decides on that estimate inside the call.
        raise CostNotEstimated("dgm_query has no plan before the utterance is read")

    async def execute(
        self, request: ToolCallRequest, ctx: ToolContext
    ) -> ToolCallResult:
        started = datetime.now(timezone.utc)
        meter = _Meter()
        work = asyncio.create_task(self._turn(request.arguments, ctx, meter))
        try:
            stopped = await _finished(work, ctx)
            if stopped is not None:
                await _stop(work)
                raise stopped
            data = _contract(*work.result())
        except asyncio.CancelledError:
            await _stop(work)
            raise
        except Exception as exc:  # noqa: BLE001 — each end is a typed result
            result = _failure(request, _as_failed(exc))
        else:
            result = ToolCallResult(
                call_id=request.call_id,
                tool_name=request.tool_name,
                status=CallStatus.SUCCEEDED,
                data=data.model_dump(),
                decision=BudgetDecisionKind(data.decision),
                datasets=list(request.datasets or []),
                attempts=1,
            )
        times = {"started_at": started, "finished_at": datetime.now(timezone.utc)}
        return result.model_copy(update={"cost_actual": meter.cost, **times})

    async def _turn(
        self, args: dict[str, Any], ctx: ToolContext, meter: _Meter
    ) -> tuple[Any, list[str]]:
        # The supervisor is itself a LangGraph run.  Without this the turn
        # would join it as a subgraph and use its checkpointer.
        var_child_runnable_config.set(None)
        dataset = args["dataset"]
        source = ctx.data.open(dataset)
        declared_model(source, dataset)
        manager = self._open_session(
            source,
            dataset=dataset,
            auth=ctx.auth,
            model=self._model,
            budget=ctx.budget,
        )
        async with _Opened(manager) as session:
            try:
                return await _take_first(session, args["utterance"])
            finally:
                meter.cost = session.observed_cost()

    def explain(self, arguments: dict[str, Any]) -> str:
        return (
            f"{NAME}: answers {arguments.get('utterance')!r} on dataset "
            f"{arguments.get('dataset')!r}, taking the top-ranked reading"
        )


def _failure(request: ToolCallRequest, f: _Failed) -> ToolCallResult:
    return ToolCallResult.failure(
        request,
        f.status,
        f.kind,
        f.message,
        retryable=f.retryable,
        context=f.context,
        decision=f.decision,
    )
