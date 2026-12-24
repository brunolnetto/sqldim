"""What each stage of a turn did, read from its checkpoints (§11.10, D61).

LangGraph writes a checkpoint after every step, with the step's output or the
exception that left it.  :func:`turn_trace` reads the current turn back from
them, so a trace needs no second record, survives a restart, and also covers a
step that raised.  The checkpointer must keep every step: a run with
``durability="exit"`` keeps only the last one.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from sqldim.core.query.dgm.nl.pipeline._errors import TurnError
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    NLInterfaceState,
    ResultPayload,
    TurnOutcome,
)
from sqldim.core.query.dgm.nl.pipeline._topology import (
    COMPONENTS,
    FAILURE_NODE,
    Stage,
)
from sqldim.core.query.dgm.nl.pipeline._turns import thread_config, turn_state
from sqldim.core.query.dgm.planner._ir import PlanIRError
from sqldim.core.query.dgm.runtime import (
    Refusal,
    RuntimeAPIError,
    UnknownIdentifier,
)

__all__ = ["Ending", "ExecutedQuery", "TraceStep", "TurnTrace", "turn_trace"]


class Ending(str, Enum):
    """How a turn stands, in the terms of the interpretation contract."""

    ANSWERED = "ANSWERED"
    EMPTY = "EMPTY"  # executed; the exact answer has no rows
    QUEUED = "QUEUED"
    NOT_QUEUED = "NOT_QUEUED"
    OVER_BUDGET = "OVER_BUDGET"
    ASKED = "ASKED"  # waits for the user
    ABANDONED = "ABANDONED"
    UNINTERPRETABLE = "UNINTERPRETABLE"
    REJECTED = "REJECTED"  # the question breaks a rule
    UNDERSPECIFIED = "UNDERSPECIFIED"
    UNSUPPORTED = "UNSUPPORTED"  # valid, and this build or host cannot run it
    FAILED = "FAILED"  # a stage did its work and it broke
    INCONCLUSIVE = "INCONCLUSIVE"  # a step was not carried out: nothing is known


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ExecutedQuery(_Record):
    """A statement that ran to its last row.

    ``query_text`` is ``None`` for a result stored before it was recorded.
    """

    query_text: str | None
    datasets: list[str]
    columns: list[str]
    row_count: int

    @classmethod
    def of(cls, r: ResultPayload) -> ExecutedQuery:
        return cls(
            query_text=r.query_text,
            datasets=r.datasets,
            columns=r.columns,
            row_count=len(r.rows),
        )


class TraceStep(_Record):
    """One step.  ``output`` holds the state fields it set, without rows.

    ``interrupted`` is the exception of an attempt that was not carried out;
    a step that was resumed has it and is ``done`` all the same.
    """

    node: str
    stage: Stage
    status: Literal["done", "failed", "waiting", "not_carried_out"]
    started_at: datetime
    output: dict[str, Any] = {}
    error: TurnError | None = None
    interrupted: str | None = None


class TurnTrace(_Record):
    """One turn, from the words to the answer.

    ``stopped_at`` is the stage that kept the turn from going on, and ``None``
    when it went through all of them.  A turn can be ANSWERED and stopped at
    the answer: the rows are there and could not be put into words.
    ``planned_query`` is the statement of the plan, whether or not it ran;
    ``executed`` is there only if it did.  ``compared`` holds the queries of
    the other readings, which run outside the graph (D58).
    """

    utterance: str
    ending: Ending
    stopped_at: Stage | None
    error: TurnError | None
    schema_version: str | None
    question: str | None
    question_key: str | None
    applied_rewrites: list[str]
    planned_query: str | None
    executed: ExecutedQuery | None
    compared: list[ExecutedQuery] = []
    steps: list[TraceStep]


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------


def _brief(name: str, value: Any) -> Any:
    """*value* without the rows of a result and the formal text of options."""
    if name == "final_result":
        return ExecutedQuery.of(ResultPayload.model_validate(value)).model_dump()
    if name == "options":
        described = [q["description"] for q in value["items"]]
        return {**value, "items": described}
    if name == "selected":
        return {k: value[k] for k in ("candidate_id", "description", "assumed")}
    return value


def _output(result: dict[str, Any]) -> dict[str, Any]:
    fields = NLInterfaceState.model_fields
    return {
        name: _brief(name, value)
        for name, value in result.items()
        if name != "error"
        and value != fields[name].get_default(call_default_factory=True)
    }


def _status(task: Any, finished: bool) -> Any:
    if not finished:
        return "waiting" if task.interrupts else "not_carried_out"
    # A step that writes nothing failed after an earlier failure (§11.10).
    failed = not task.result or task.result.get("error")
    return "failed" if failed else "done"


def _step(snapshot: Any, finished: bool) -> TraceStep:
    [task] = snapshot.tasks  # the graph has no parallel steps
    result = (task.result or {}) if finished else {}
    return TraceStep(
        node=task.name,
        stage=COMPONENTS[task.name].stage,
        status=_status(task, finished),
        started_at=snapshot.created_at,
        output=_output(result),
        error=result.get("error"),
        interrupted=None if task.error is None else str(task.error),
    )


async def _current_turn(app: Any, config: Any) -> list[Any]:
    """The snapshots since the last question, the newest first."""
    found = []
    async for snapshot in app.aget_state_history(config):
        if snapshot.metadata["source"] == "input":
            break
        found.append(snapshot)
    return found


# ---------------------------------------------------------------------------
# The turn
# ---------------------------------------------------------------------------

_ENDINGS = {
    TurnOutcome.ANSWERED: Ending.ANSWERED,
    TurnOutcome.EMPTY: Ending.EMPTY,
    TurnOutcome.QUEUED: Ending.QUEUED,
    TurnOutcome.NOT_QUEUED: Ending.NOT_QUEUED,
    TurnOutcome.REJECTED: Ending.OVER_BUDGET,
    TurnOutcome.ABANDONED: Ending.ABANDONED,
}
_DELIVERED = (Ending.ANSWERED, Ending.EMPTY, Ending.QUEUED)
_CANNOT_RUN = ("NOT_IMPLEMENTED", "NOT_CONFIGURED", "NOT_EXECUTABLE")


def _refused(error: TurnError) -> Ending:
    if error.cause is not None:
        return Ending(error.cause.value)
    return Ending.UNSUPPORTED if error.code in _CANNOT_RUN else Ending.FAILED


def _ending(s: NLInterfaceState, steps: list[TraceStep]) -> Ending:
    if s.outcome in _ENDINGS:
        return _ENDINGS[s.outcome]
    if s.error is not None:
        return _refused(s.error)
    waiting = bool(steps) and steps[-1].status == "waiting"
    return Ending.ASKED if waiting else Ending.INCONCLUSIVE


def _stopped_at(
    s: NLInterfaceState, ending: Ending, steps: list[TraceStep]
) -> Stage | None:
    if s.error is not None:
        # The word was not grounded; the next stage only reports it.
        ungrounded = s.error.cause is Refusal.UNINTERPRETABLE
        return Stage.GROUNDING if ungrounded else COMPONENTS[s.error.node].stage
    if ending in _DELIVERED:
        return None if steps[-1].status == "done" else steps[-1].stage
    before = [step for step in steps if step.node != FAILURE_NODE]
    return before[-1].stage if before else None


def _planned(s: NLInterfaceState, runtime: DGMRuntime) -> str | None:
    """The statement of the plan; ``None`` if there is none or it is gone."""
    if s.plan is None:
        return None
    try:
        return runtime.query_dag.plan_for(s.plan).query_text
    except (RuntimeAPIError, PlanIRError):
        return None


async def turn_trace(app: Any, runtime: DGMRuntime, thread_id: str) -> TurnTrace:
    """The trace of the turn that thread *thread_id* holds.  It runs nothing."""
    config = thread_config(runtime, thread_id)
    found = await _current_turn(app, config)
    if not found:
        raise UnknownIdentifier(f"no turn is recorded for thread {thread_id!r}")
    s = turn_state(found[0])
    steps = [_step(x, x is not found[0]) for x in reversed(found) if x.tasks]
    ending = _ending(s, steps)
    return TurnTrace(
        utterance=s.utterance,
        ending=ending,
        stopped_at=_stopped_at(s, ending, steps),
        error=s.error,
        schema_version=s.options.schema_version if s.options else None,
        question=s.selected.description if s.selected else None,
        question_key=s.plan.question_key if s.plan else None,
        applied_rewrites=s.plan.applied_rewrites if s.plan else [],
        planned_query=_planned(s, runtime),
        executed=ExecutedQuery.of(s.final_result) if s.final_result else None,
        steps=steps,
    )
