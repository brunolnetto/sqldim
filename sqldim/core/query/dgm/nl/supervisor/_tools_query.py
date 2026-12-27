"""DGM Supervisor — ``dgm_query``: one non-interactive NL turn (§12.2, §12.3).

:class:`ContractQueryTool` runs the §11.10 graph, the one ``sqldim nl ask``
runs, on the dataset ``ctx.data`` opens, under the call's child budget.  There
is no user to show the options to, so (§12.2):

* every reading of the question runs (:mod:`._compare`).  If the answers are
  equal, that is the answer, and ``readings`` says what else the question could
  mean.  If not, or if one cannot be compared, the call is REJECTED with
  ``NEEDS_CLARIFICATION`` and carries the readings (D58);
* a question over a route that the words do not support is not run, and
  ``readings.set_aside`` says which and why (D65);
* a question that the user has to make clear is kept (``open_question``), and a
  later call with ``continues`` answers it with the user's message (D70);
* a filter value that the user did not write is disclosed (``unstated_values``);
* an additive measure with no stated function is summed, and ``assumed`` says so
  (D58);
* the words that changed nothing in the query are disclosed (``unused_words``);
* a ``CLARIFY`` is not answered: the call is REJECTED with
  ``NEEDS_CLARIFICATION`` and carries the options.

How a turn ends, as a :class:`ToolCallResult`:

=============================  ===============================================
rows, or none after execution  SUCCEEDED
an accepted ``ASYNC`` job      SUCCEEDED with ``job`` and no ``rows``
gate ``REJECT``                REJECTED, ``BUDGET_REJECTED``
gate ``CLARIFY``               REJECTED, ``NEEDS_CLARIFICATION``
readings that do not agree     REJECTED, ``NEEDS_CLARIFICATION`` with ``reason``,
                               ``about`` and ``options``
no question fits the text      FAILED, ``INVALID_ARGUMENTS`` with ``unresolved``,
                               ``cause`` and ``rule`` (:class:`Refusal`)
valid, and not runnable here   FAILED, ``UNSUPPORTED``
token set / time over          CANCELLED / FAILED ``TIMEOUT``, query stopped
anything else                  FAILED with the kind of the failure
=============================  ===============================================

``cost_actual`` is what the backend measured, also for a call that failed.
``trace`` says what each stage of the turn did, and the queries that ran, however
the call ended.
``question`` is the skeleton and the parameters of the question answered, so a
later call can vary them (``dgm_sensitivity_sweep``).
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from langchain_core.runnables.config import var_child_runnable_config

from sqldim.core.query.dgm.nl.pipeline import (
    ExecutedQuery,
    NLInterfaceState,
    TurnOutcome,
)
from sqldim.core.query.dgm.nl.pipeline._schemas import QueryCandidate
from sqldim.core.query.dgm.nl.pipeline._words import unused_words
from sqldim.core.query.dgm.nl.supervisor._compare import (
    AskReason,
    Table,
    ask_back,
    run_readings,
    same_answer,
    table,
)
from sqldim.core.query.dgm.nl.supervisor._declared_model import declared_model
from sqldim.core.query.dgm.nl.supervisor._open_question import (
    about_a_term,
    about_readings,
    answered_question,
    open_of,
    pick,
)
from sqldim.core.query.dgm.nl.supervisor._schemas import NLTurnResult, OtherReadings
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
from sqldim.core.query.dgm.runtime import (
    NotConfigured,
    Refusal,
    UnknownIdentifier,
    occurs,
)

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


_ANSWERS = (TurnOutcome.ANSWERED, TurnOutcome.EMPTY, TurnOutcome.QUEUED)
_NONE = OtherReadings(descriptions=[], total=1, complete=True, ranking_discarded=False)


def _check_agreement(
    end: Any, readings: list[QueryCandidate], others: list[Table]
) -> None:
    """The first reading, which the turn itself ran, against the others."""
    if not isinstance(end, NLInterfaceState) or end.final_result is None:
        raise ask_back(AskReason.NOT_COMPARED, readings)
    if end.final_result.warning:  # an approximation is no evidence of equality
        raise ask_back(AskReason.NOT_COMPARED, readings)
    first = readings[0].point
    assert first is not None
    if not same_answer(table(first, end.final_result), others[0]):
        raise ask_back(AskReason.ANSWERS_DIFFER, readings)


def _answered(end: Any) -> bool:
    return not isinstance(end, NLInterfaceState) or end.outcome in _ANSWERS


def _others(
    shown: dict[str, Any], readings: list[QueryCandidate], aside: list[QueryCandidate]
) -> OtherReadings:
    """What to say besides the first of *readings*, which all agree."""
    page = {o["candidate_id"] for o in shown["options"]}
    return OtherReadings(
        agree=True if len(readings) > 1 else None,
        descriptions=[r.description for r in readings[1:] if r.candidate_id in page],
        total=len(readings),
        complete=shown["complete"],
        ranking_discarded=shown["ranking_discarded"],
        set_aside=[f"{r.description} ({'; '.join(r.unsaid)})" for r in aside],
    )


async def _compared(
    session: Any, utterance: str, ran: list[ExecutedQuery]
) -> tuple[Any, OtherReadings]:
    """The turn, if every reading of the question gives its answer.

    The others run first, so the language model explains a result only when
    they already agree with each other.  Their queries are added to *ran*.
    """
    shown = await session.ask(utterance, use_defaults=True)
    if isinstance(shown, NLInterfaceState):
        return shown, _NONE
    readings, set_aside = await session.supported()
    if not shown["complete"]:
        raise ask_back(AskReason.NOT_COMPARED, [*readings, *set_aside])
    several = len(readings) > 1
    equal = await run_readings(session.runtime, readings, ran) if several else []
    end = await session.answer(
        action="select",
        option_set_version=shown["option_set_version"],
        candidate_id=readings[0].candidate_id,
    )
    if several and _answered(end):
        _check_agreement(end, readings, equal)
    return end, _others(shown, readings, set_aside)


async def _new(
    session: Any,
    dataset: str,
    text: str,
    progress: Progress,
    ran: list[ExecutedQuery],
) -> tuple[Any, OtherReadings]:
    """The turn of *text*; readings that it asks back are kept (D70)."""
    try:
        return await _compared(session, text, ran)
    except CallFailed as exc:
        if exc.context.get("reason"):
            read = await session.interpretation()
            progress.open_question = about_readings(dataset, exc, read)
        raise


async def _trace(session: Any, ran: list[ExecutedQuery]) -> dict[str, Any] | None:
    """The trace of the turn as plain data; ``None`` if no step had started."""
    try:
        trace = await session.trace()
    except UnknownIdentifier:
        return None
    plain: dict[str, Any] = trace.model_copy(update={"compared": ran}).model_dump(
        mode="json"
    )
    return plain


# ---------------------------------------------------------------------------
# From the turn to the contract
# ---------------------------------------------------------------------------


def _said(r: OtherReadings) -> list[str]:
    """The other readings in words, with what is not named."""
    parts = []
    if r.descriptions:
        unnamed = r.total - 1 - len(r.descriptions)
        more = f"; and {unnamed} more" if unnamed > 0 else ""
        named = "; ".join(r.descriptions)
        parts.append(f"Other readings, with the same answer today: {named}{more}.")
    if r.set_aside:
        named = "; ".join(r.set_aside)
        parts.append(f"Not compared, because your words do not state it: {named}.")
    return parts


def _unstated(s: NLInterfaceState, user_text: tuple[str, ...]) -> list[str] | None:
    """The value words of the question that the user wrote nowhere; ``None``
    when what the user wrote is not known."""
    if not user_text or s.entity_result is None:
        return None
    words = dict.fromkeys(v.words for v in s.entity_result.values)
    return [w for w in words if not any(occurs(w, text) for text in user_text)]


def _asked(
    utterance: str,
    unstated: list[str] | None,
    user_text: tuple[str, ...],
    continued: bool,
) -> list[str]:
    """That the text asked is not the user's, and what it adds."""
    parts = []
    if continued:
        parts.append(f"Your answer was taken for the question {utterance!r}.")
    elif user_text and utterance.strip() != user_text[-1].strip():
        parts.append(f"Asked as: {utterance!r}.")
    if unstated:
        named = ", ".join(repr(w) for w in unstated)
        parts.append(f"Filtered by a value that is not in your words: {named}.")
    return parts


def _unused(s: NLInterfaceState) -> list[str]:
    assert s.selected is not None and s.entity_result is not None
    described = [s.selected.description]
    return unused_words(s.utterance, s.entity_result, described, s.temporal_result)


def _filled(s: NLInterfaceState) -> list[str]:
    """What a default filled in, and the words that changed nothing."""
    assert s.selected is not None
    parts = []
    if s.selected.assumed:
        parts.append(
            f"Assumed the {' and the '.join(s.selected.assumed)}, because the "
            "question states no function."
        )
    if words := _unused(s):
        named = ", ".join(repr(w) for w in words)
        parts.append(f"These words changed nothing in the query: {named}.")
    return parts


def _explanation(s: NLInterfaceState, readings: OtherReadings, asked: list[str]) -> str:
    """The agent's text, then what this mode must say whatever the agent wrote."""
    assert s.selected is not None
    parts = [s.explanation or "The result could not be put into words.", *asked]
    parts.append(f"Question taken: {s.selected.description}.")
    parts += _filled(s)
    parts += _said(readings)
    if s.final_result is not None and s.final_result.warning:
        parts.append(f"Warning: {s.final_result.warning}")
    return " ".join(parts)


def _answer(
    s: NLInterfaceState,
    readings: OtherReadings,
    user_text: tuple[str, ...],
    continued: bool,
) -> NLTurnResult:
    assert s.plan is not None and s.budget_decision is not None
    assert s.selected is not None
    unstated = _unstated(s, user_text)
    return NLTurnResult(
        utterance=s.utterance,
        question_key=s.plan.question_key,
        decision=s.budget_decision.type.value,
        question=s.selected.point,
        rows=row_dicts(s.final_result) if s.final_result else None,
        job=s.job.model_dump() if s.job else None,
        explanation=_explanation(
            s, readings, _asked(s.utterance, unstated, user_text, continued)
        ),
        unresolved=s.entity_result.unresolved if s.entity_result else [],
        readings=readings,
        unstated_values=unstated,
        assumed=s.selected.assumed,
        unused_words=_unused(s),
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
    context: dict[str, Any] = s.error.model_dump(mode="json", exclude={"message"})
    if s.error.cause is Refusal.UNSUPPORTED:
        kind = ToolErrorKind.UNSUPPORTED
    elif (s.error.code, s.error.node) == ("NO_CANDIDATES", "candidate_generation"):
        kind = ToolErrorKind.INVALID_ARGUMENTS
        context["unresolved"] = s.entity_result.unresolved if s.entity_result else []
    return CallFailed(kind, s.error.message, decision=d.type if d else None, **context)


def _contract(
    end: Any, readings: OtherReadings, user_text: tuple[str, ...], continued: bool
) -> NLTurnResult:
    """The :class:`NLTurnResult` of a turn, or :class:`CallFailed`."""
    if not isinstance(end, NLInterfaceState):
        raise CallFailed(
            ToolErrorKind.NEEDS_CLARIFICATION,
            "the question is too expensive as asked; pick one of the options",
            status=CallStatus.REJECTED,
            decision=BudgetDecisionKind.CLARIFY,
            options=end["options"],
        )
    if end.outcome in _ANSWERS:
        return _answer(end, readings, user_text, continued)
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
        end, readings = await self._turn(args, ctx, progress)
        continued = bool(args.get("continues"))
        try:
            data = _contract(end, readings, ctx.user_text, continued)
        except CallFailed as exc:
            if isinstance(end, NLInterfaceState):
                asked = about_a_term(args["dataset"], end, exc)
                progress.open_question = asked or progress.open_question
            raise
        progress.open_question = None
        return data, BudgetDecisionKind(data.decision)

    async def _turn(
        self, args: dict[str, Any], ctx: ToolContext, progress: Progress
    ) -> tuple[Any, OtherReadings]:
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
            ran: list[ExecutedQuery] = []
            try:
                return await self._question(session, args, ctx, progress, ran)
            finally:
                progress.cost = session.observed_cost()
                progress.trace = await _trace(session, ran)

    async def _question(
        self,
        session: Any,
        args: dict[str, Any],
        ctx: ToolContext,
        progress: Progress,
        ran: list[ExecutedQuery],
    ) -> tuple[Any, OtherReadings]:
        """The question of *args*, or the open one with the user's answer (D70)."""
        dataset = args["dataset"]
        if not args.get("continues"):
            return await _new(session, dataset, args["utterance"], progress, ran)
        asked, message = open_of(ctx, dataset), ctx.user_text[-1]
        progress.open_question = asked  # until it is answered
        if asked.read is None:
            text = answered_question(asked, message)
            return await _new(session, dataset, text, progress, ran)
        words = session.runtime.entity_registry
        picked = pick(asked, args.get("reading"), message, words)
        return await session.resume(asked.read, picked), _NONE

    def explain(self, arguments: dict[str, Any]) -> str:
        if arguments.get("continues"):
            return f"{NAME}: continues the question that was asked back"
        return (
            f"{NAME}: answers {arguments.get('utterance')!r} on dataset "
            f"{arguments.get('dataset')!r}, if all its readings agree"
        )
