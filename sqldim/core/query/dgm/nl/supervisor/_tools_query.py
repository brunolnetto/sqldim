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
``question`` is the skeleton and the parameters of the question answered, so a
later call can vary them (``dgm_sensitivity_sweep``).
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from langchain_core.runnables.config import var_child_runnable_config

from sqldim.core.query.dgm.nl.pipeline import NLInterfaceState, TurnOutcome
from sqldim.core.query.dgm.nl.supervisor._declared_model import declared_model
from sqldim.core.query.dgm.nl.supervisor._schemas import NLTurnResult
from sqldim.core.query.dgm.nl.supervisor._tool_call import (
    ERROR_KINDS,
    CallFailed,
    Opened,
    Progress,
    row_dicts,
    run_call,
)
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
)
from sqldim.core.query.dgm.planner._gate import BudgetDecisionKind
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime import NotConfigured

__all__ = ["ContractQueryTool"]

NAME = "dgm_query"

#: ``open_session`` of :mod:`sqldim.application.nl_host`, or a host's own.
SessionOpener = Callable[..., AbstractContextManager[Any]]


def _local_session(*args: Any, **kwargs: Any) -> AbstractContextManager[Any]:
    from sqldim.application.nl_host import open_session

    return open_session(*args, **kwargs)


# ---------------------------------------------------------------------------
# The turn
# ---------------------------------------------------------------------------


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
        question=s.selected.point if s.selected else None,
        rows=row_dicts(s.final_result) if s.final_result else None,
        job=s.job.model_dump() if s.job else None,
        explanation=_explanation(s, others),
        unresolved=s.entity_result.unresolved if s.entity_result else [],
    )


def _turn_failure(s: NLInterfaceState) -> CallFailed:
    """Why a turn that ran to its end has no answer."""
    d = s.budget_decision
    if s.outcome is TurnOutcome.REJECTED:
        assert d is not None
        return CallFailed(
            ToolErrorKind.BUDGET_REJECTED,
            str(d.reason),
            status=CallStatus.REJECTED,
            decision=d.type,
        )
    if s.outcome is TurnOutcome.NOT_QUEUED:
        return CallFailed(
            ToolErrorKind.TOOL_FAILURE,
            f"the job was not accepted: {s.submission_error}",
            decision=d.type if d else None,
        )
    if s.error is None:
        return CallFailed(
            ToolErrorKind.TOOL_FAILURE, f"the turn ended {s.outcome.value}"
        )
    kind = ERROR_KINDS.get(s.error.code, ToolErrorKind.TOOL_FAILURE)
    context: dict[str, Any] = {"code": s.error.code, "node": s.error.node}
    if (s.error.code, s.error.node) == ("NO_CANDIDATES", "candidate_generation"):
        kind = ToolErrorKind.INVALID_ARGUMENTS
        context["unresolved"] = s.entity_result.unresolved if s.entity_result else []
    return CallFailed(kind, s.error.message, decision=d.type if d else None, **context)


def _contract(end: Any, others: list[str]) -> NLTurnResult:
    """The :class:`NLTurnResult` of a turn, or :class:`CallFailed`."""
    if not isinstance(end, NLInterfaceState):
        raise CallFailed(
            ToolErrorKind.NEEDS_CLARIFICATION,
            "the question is too expensive as asked; pick one of the options",
            status=CallStatus.REJECTED,
            decision=BudgetDecisionKind.CLARIFY,
            options=end["options"],
        )
    if end.outcome in (TurnOutcome.ANSWERED, TurnOutcome.EMPTY, TurnOutcome.QUEUED):
        return _answer(end, others)
    raise _turn_failure(end)


# ---------------------------------------------------------------------------
# The tool
# ---------------------------------------------------------------------------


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
        progress = Progress()
        return await run_call(
            request, ctx, progress, self._answer(request.arguments, ctx, progress)
        )

    async def _answer(
        self, args: dict[str, Any], ctx: ToolContext, progress: Progress
    ) -> tuple[NLTurnResult, BudgetDecisionKind]:
        data = _contract(*await self._turn(args, ctx, progress))
        return data, BudgetDecisionKind(data.decision)

    async def _turn(
        self, args: dict[str, Any], ctx: ToolContext, progress: Progress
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
        async with Opened(manager) as session:
            try:
                return await _take_first(session, args["utterance"])
            finally:
                progress.cost = session.observed_cost()

    def explain(self, arguments: dict[str, Any]) -> str:
        return (
            f"{NAME}: answers {arguments.get('utterance')!r} on dataset "
            f"{arguments.get('dataset')!r}, taking the top-ranked reading"
        )
