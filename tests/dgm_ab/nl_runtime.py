"""How each NL case is put to ``sqldim`` (AB-08, #208).

The question goes where a user's would go:

* with a user present, to the §11.10 graph, and the user picks the reading they mean;
* without one, to ``dgm_query``, which runs that graph and has nobody to ask;
* a question for several tools (``NL-CORRELATE``, ``NL-PLAN``), to the supervisor.

When the system asks back and the case has a reply, the reply is the next message of
the same conversation with the supervisor.

The rules of the other adapters hold: this one does not read the expected answer and
does not compute part of an answer.  It reads the readings of the question, to know
which of them the system took or listed.  A question in words names no columns, so a
column of the answer gets the name that the reading gives to what it holds.  If the
answer is of no annotated reading, its columns keep their own names, and it is not
credited.

The language model is given by the caller.  The runtime takes no reference instant
for a question in words; no supported case depends on one.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, NamedTuple

from sqldim.application.ask import make_default_budget
from sqldim.application.nl_host import open_session
from sqldim.core.query.dgm.nl.pipeline import DGMRuntime, NLInterfaceState
from sqldim.core.query.dgm.nl.pipeline._errors import AgentTimeout, AgentUnavailable
from sqldim.core.query.dgm.nl.pipeline._topology import COMPONENTS
from sqldim.core.query.dgm.nl.pipeline._trace import Ending
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    Outcome,
    SupervisorState,
    ToolCallRequest,
    ToolCallResult,
    ToolError,
    ToolErrorKind,
)
from sqldim.core.query.dgm.planner._gate import AsyncTarget, ExecutionGate
from sqldim.core.query.dgm.planner._targets import CostEstimate, SinkTarget
from sqldim.core.query.dgm.runtime import JobTicket, Refusal
from tests.dgm_ab import fixtures, shapes
from tests.dgm_ab.corpus import cell
from tests.dgm_ab.fixtures import Fixture
from tests.dgm_ab.schema import (
    QUESTIONS,
    Ambiguous,
    Case,
    Column,
    Empty,
    Error,
    Heard,
    QuestionInput,
    Reading,
    Rejected,
    Successful,
    Underspecified,
    Uninterpretable,
)
from tests.dgm_ab.schema import Unsupported as UnsupportedOutcome
from tests.dgm_ab.sem_runtime import _Source
from tests.supervisor._fakes import auth, tool_context

GRANTS = {"shop": {Action.READ, Action.CORRELATE}}
"""All that the questions need.  Access control is out of scope (``NL-ACCESS``)."""
SUPERVISED = frozenset({"NL-CORRELATE", "NL-PLAN"})
"""The capabilities that need more than one call."""
TIMEOUT = timedelta(minutes=5)
"""For one message, whatever it takes to answer it."""
MAX_REPLIES = 3
"""How often a person repeats the reply before they give up."""


class Told(NamedTuple):
    """How one message ended, and what the system said with it."""

    observed: Any
    readings: tuple[str, ...] = ()
    others: tuple[str, ...] = ()
    agree: bool | None = None
    assumed: tuple[str, ...] = ()
    text: str = ""
    """What the user reads, when it is a question back."""
    asked_back: Any = None
    """That question as the system keeps it for the next message."""


# --------------------------------------------------------------------------
# Refusals and questions back
# --------------------------------------------------------------------------

RULE_OF = ((r"not an attribute of a dimension declared Conformed",
            "a key not declared `Conformed`"),
           # §3.2 and DA2 ask for the same declaration, as in ``sem_runtime``
           (r"which is not declared Conformed for them",
            "a key not declared `Conformed`"))  # fmt: skip
_NOT_BUILT = frozenset({ToolErrorKind.UNSUPPORTED, ToolErrorKind.NOT_IMPLEMENTED})
_NOT_REACHED = frozenset({"AGENT_TIMEOUT", "AGENT_UNAVAILABLE", "ModelAPIError",
                          "ModelHTTPError", "TimeoutError"})  # fmt: skip
_STAGE = {c.name: c.stage.value.lower() for c in COMPONENTS.values()}


def _rule(message: str, stated: str | None) -> str | None:
    found = (rule for text, rule in RULE_OF if re.search(text, message))
    return next(found, stated)


def _broke(kind: str, message: str, context: Mapping[str, Any]) -> Error:
    """A failure.  The trace of the turn, if there is one, says where it stopped and
    whether the step was carried out."""
    trace = context.get("trace") or {}
    code = context.get("code") or context.get("exception") or kind
    lost = kind == "TIMEOUT" or code in _NOT_REACHED
    stage: Any = _STAGE.get(context.get("node") or "", "planning")
    return Error(
        stage=(trace.get("stopped_at") or stage).lower(),
        error_type=code,
        message=message,
        inconclusive=lost or trace.get("ending") == Ending.INCONCLUSIVE.value,
    )


def _refused(kind: ToolErrorKind, message: str, context: Mapping[str, Any]) -> Any:
    """The outcome of a call that gives no answer and asks for no choice."""
    cause = context.get("cause")
    if cause == Refusal.UNDERSPECIFIED:
        parts = context.get("missing") or [context.get("rule") or message]
        return Underspecified(missing=tuple(parts))
    terms = tuple(context.get("unresolved") or ())
    if terms or cause == Refusal.UNINTERPRETABLE:
        return Uninterpretable(terms=tuple(dict.fromkeys(terms)) or (message,))
    if kind in _NOT_BUILT or cause == Refusal.UNSUPPORTED:
        return UnsupportedOutcome(feature=message, error_type=kind.value)
    if cause == Refusal.REJECTED or context.get("rule"):
        return Rejected(rule=_rule(message, context.get("rule")), message=message)
    return _broke(kind.value, message, context)


def _listed(readings: Sequence[Reading], texts: Iterable[str]) -> tuple[Any, Any]:
    """Which readings the options are, and the options that are none of them."""
    known = [(r.id, r.query) for r in readings]
    found, others = [], []
    for text in texts:
        shape = shapes.of_description(text)
        ident = shapes.named(known, [shape]) if shape else None
        if ident is None or ident in found:
            others.append(text)
        else:
            found.append(ident)
    return tuple(found), tuple(dict.fromkeys(others))


def _asked(readings: Sequence[Reading], error: ToolError) -> Told:
    texts = [o["description"] for o in error.context["options"]]
    found, others = _listed(readings, texts)
    names = (*found, *(f"other-{i}" for i in range(1, len(texts) - len(found) + 1)))
    text = "\n".join([error.message, *(f"- {t}" for t in texts)])
    if len(names) < 2:
        return Told(_broke(error.kind.value, error.message, {}), found, others)
    return Told(Ambiguous(readings=names), found, others, text=text)


def _declined(readings: Sequence[Reading], result: ToolCallResult) -> Told:
    """A call that ended without data."""
    error = result.error
    assert error is not None
    if error.kind is ToolErrorKind.NEEDS_CLARIFICATION and error.context.get("reason"):
        return _asked(readings, error)
    seen = _refused(error.kind, error.message, {**error.context, "trace": result.trace})
    return Told(seen, text=error.message)


# --------------------------------------------------------------------------
# Answers
# --------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class Table:
    """Rows, what each column holds, and the questions that they answer."""

    rows: list[dict[str, Any]]
    holds: dict[str, str]
    shapes: frozenset[shapes.Shape]
    invariant: str = ""
    """The rule that was checked, if this is no question: ``M2``."""


_KINDS = ((bool, "boolean"), (int, "integer"), (Decimal, "decimal"), (float, "real"),
          (datetime, "timestamp"), (date, "date"), (str, "text"))  # fmt: skip


def _kind(values: Iterable[Any], stated: str | None) -> str:
    """The type of a column by its values; as the reading has it if all are NULL."""
    for value in values:
        if value is not None:
            return next(kind for type_, kind in _KINDS if isinstance(value, type_))
    return stated or "text"


def _reading_of(readings: Sequence[Reading], t: Table) -> Reading | None:
    known = [(r.id, r.query) for r in readings]
    ident = shapes.named(known, t.shapes) if t.shapes else None
    if t.invariant:
        checks = (r for r in readings if r.query.startswith(f"{t.invariant} "))
        return next(checks, None)
    return next((r for r in readings if r.id == ident), None)


def _names(reading: Reading | None, t: Table) -> dict[str, Column]:
    """The column of the reading that stands for each column of the table."""
    if reading is None or reading.result is None:
        return {}
    query = shapes.of_query(reading.query)
    holds = query.columns if query else tuple(t.holds.values())
    wanted = dict(zip(holds, reading.result.columns, strict=True))
    return {name: wanted[what] for name, what in t.holds.items()}


def _answer(readings: Sequence[Reading], t: Table, partial: bool = False) -> Told:
    reading = _reading_of(readings, t)
    known = _names(reading, t)
    order = sorted(t.holds, key=lambda n: _place(reading, known.get(n)))
    columns = []
    for name in order:
        like = known.get(name)
        kind: Any = _kind((r[name] for r in t.rows), like.type if like else None)
        columns.append(Column(name=like.name if like else name, type=kind))
    rows = [tuple(cell(c.type, r[n]) for c, n in zip(columns, order)) for r in t.rows]
    seen: Any = (
        Successful(columns=tuple(columns), rows=tuple(rows), partial=partial)
        if rows
        else Empty(columns=tuple(columns), partial=partial)
    )
    if reading is not None:
        return Told(seen, (reading.id,))
    return Told(seen, others=(_shown(t),))


def _shown(t: Table) -> str:
    """What a table answers, for a person to look at."""
    parts = sorted(
        ", ".join(sorted(s.aggregates | s.keys | s.filters | s.edges)) for s in t.shapes
    )
    return t.invariant or "; ".join(parts)


def _place(reading: Reading | None, column: Column | None) -> int:
    if reading is None or reading.result is None or column is None:
        return 0
    return reading.result.columns.index(column)


def _assumed(texts: Iterable[str], question: QuestionInput) -> tuple[str, ...]:
    """The authorised defaults that the answer names.  A default of the case is “the
    total, for …”, and an answer names it as “total ShipmentLine freight cost”."""
    said = " ".join(texts)
    return tuple(
        d for d in question.authorised_defaults
        if d.removeprefix("the ").partition(",")[0] in said.split()
    )  # fmt: skip


def _with_readings(
    told: Told, data: Mapping[str, Any], question: QuestionInput
) -> Told:
    """*told*, with what ``dgm_query`` says of the other readings and the defaults."""
    others = data["readings"] or {}
    found, unknown = _listed(question.readings, others.get("descriptions", ()))
    return told._replace(
        readings=tuple(dict.fromkeys((*told.readings, *found))),
        others=(*told.others, *unknown),
        agree=others.get("agree"),
        assumed=_assumed(data["assumed"] or (), question),
    )


def _queried(data: Mapping[str, Any]) -> Table | None:
    """The table of one ``dgm_query``; ``None`` if it was accepted as a job."""
    if data["rows"] is None:
        return None
    point = data["question"]
    return Table(
        data["rows"], shapes.held(point["columns"]), frozenset({shapes.of_point(point)})
    )


# --------------------------------------------------------------------------
# One question to dgm_query
# --------------------------------------------------------------------------


def _one_call(fixture: Fixture, question: QuestionInput, model: Any) -> Told:
    ctx = tool_context(auth(GRANTS), _Source(fixture))  # type: ignore[arg-type]
    ctx = dataclasses.replace(
        ctx,
        budget=make_default_budget(),
        deadline=datetime.now(timezone.utc) + TIMEOUT,
    )
    asked = ToolCallRequest(
        call_id="q",
        tool_name="dgm_query",
        arguments={"dataset": "shop", "utterance": question.utterance},
        depends_on=[],
        budget_fraction=1.0,
        datasets=["shop"],
        idempotency_key="q",
    )
    tools = {"dgm_query": ContractQueryTool(model)}
    result = asyncio.run(execute_tool(asked, tools, ctx))
    if result.error is not None:
        told = _declined(question.readings, result)
        return told._replace(asked_back=result.open_question)
    table = _queried(result.data)
    if table is None:
        return Told(UnsupportedOutcome(feature="a job has no rows", error_type="JOB"))
    told = _answer(question.readings, table)
    return _with_readings(told, result.data, question)


# --------------------------------------------------------------------------
# A user who picks
# --------------------------------------------------------------------------


async def _picked(session: Any, question: QuestionInput) -> tuple[Any, tuple[str, ...]]:
    """The user picks the reading they mean, or none if it is not offered."""
    assert question.intent is not None
    shown = await session.ask(question.utterance)
    texts: dict[str, None] = {}
    while isinstance(shown, dict) and "options" in shown:
        options, before = shown["options"], len(texts)
        texts |= dict.fromkeys(o["description"] for o in options)
        for option in options:
            found, _ = _listed(question.readings, [option["description"]])
            if found == (question.intent.reading,):
                end = await session.answer(
                    action="select",
                    option_set_version=shown["option_set_version"],
                    candidate_id=option["candidate_id"],
                )
                return end, tuple(texts)
        if len(texts) == before or len(texts) >= (shown["total"] or 0):
            break  # there is nothing more to see
        shown = await session.answer(action="more")
    return shown, tuple(texts)


def _ended(state: NLInterfaceState, readings: Sequence[Reading]) -> Told:
    if state.final_result is None or state.selected is None:
        error = state.error
        context = error.model_dump(mode="json") if error else {}
        message = error.message if error else f"the turn ended {state.outcome.value}"
        return Told(_refused(ToolErrorKind.TOOL_FAILURE, message, context))
    point = state.selected.point
    assert point is not None
    names = state.final_result.columns
    rows = [dict(zip(names, r, strict=True)) for r in state.final_result.rows]
    shape = shapes.of_point(point)
    return _answer(
        readings, Table(rows, shapes.held(point["columns"]), frozenset({shape}))
    )


def _with_a_user(fixture: Fixture, question: QuestionInput, model: Any) -> Told:
    async def talk() -> tuple[Any, tuple[str, ...]]:
        source = _Source(fixture)
        with open_session(
            source, dataset="shop", auth=auth(GRANTS), model=model,
            budget=make_default_budget(),
        ) as session:  # fmt: skip
            try:
                return await _picked(session, question)
            except (AgentTimeout, AgentUnavailable) as exc:
                trace = (await session.trace()).model_dump(mode="json")
                return _broke(exc.code, str(exc), {"trace": trace}), ()

    end, texts = asyncio.run(talk())
    if isinstance(end, Error):
        return Told(end)
    found, others = _listed(question.readings, texts)
    if isinstance(end, NLInterfaceState):
        told = _ended(end, question.readings)
        taken = tuple(dict.fromkeys((*found, *told.readings)))
        return told._replace(readings=taken, others=(*others, *told.others))
    if end["type"] == "term":
        return Told(Uninterpretable(terms=(end["term"], *end["other_terms"])))
    if end["type"] == "missing":
        return Told(Underspecified(missing=tuple(end["missing"])))
    if end["type"] == "clarifications":
        return Told(_broke("OVER_BUDGET", "the reading picked is too expensive", {}))
    names = (*found, *(f"other-{i}" for i in range(1, 3)))
    return Told(Ambiguous(readings=names), found, others, text="\n".join(texts))


# --------------------------------------------------------------------------
# The supervisor
# --------------------------------------------------------------------------


def _correlated(state: SupervisorState, data: Mapping[str, Any]) -> Table:
    holds = {k: shapes.key(k) for k in data["keys"]}
    found: set[shapes.Shape] = set()
    for call in data["question_keys"]:
        point = state.results[call].data["question"]
        found.add(shapes.of_point(point))
        for name, what in shapes.held(point["columns"]).items():
            if "key" not in point["columns"][name]:
                holds[f"{call}.{name}"] = what
    return Table(data["rows"], holds, frozenset(found))


def _table_of(state: SupervisorState, step: ToolCallRequest) -> Table | None:
    """What a step gives the user as rows; ``None`` for a tool that gives none."""
    data = state.results[step.call_id].data
    if step.tool_name == "dgm_query":
        return _queried(data)
    if step.tool_name == "dgm_correlate":
        return _correlated(state, data)
    if step.tool_name == "dgm_validate_invariant":
        rows = [{"holds": data["holds"]}]
        rule = step.arguments["invariant"]
        return Table(rows, {"holds": "holds"}, frozenset(), rule)
    return None


def _last(
    state: SupervisorState,
) -> tuple[list[ToolCallRequest], list[ToolCallRequest]]:
    """The steps that nobody uses: those that succeeded, and the calls that failed.

    A step that only feeds one that failed is no answer: the plan needed it for
    something that it did not get.
    """
    assert state.plan is not None
    steps = state.plan.steps
    used = {c for s in steps for c in s.depends_on}
    done = [s for s in steps if state.statuses.get(s.call_id) is CallStatus.SUCCEEDED]
    failed = [
        s for s in steps
        if (r := state.results.get(s.call_id)) is not None and r.error is not None
    ]  # fmt: skip
    return [s for s in done if s.call_id not in used], failed


def _concluded(state: SupervisorState, question: QuestionInput) -> Told:
    """What a plan gives in the end."""
    if state.planning_error is not None or state.plan is None:
        e = state.planning_error
        return Told(_broke("PLANNING", e.message if e else "no plan",
                           e.context if e else {}))  # fmt: skip
    answers, failed = _last(state)
    if not answers and failed:
        return _declined(question.readings, state.results[failed[0].call_id])
    tables = [t for s in answers if (t := _table_of(state, s)) is not None]
    asked = state.asked_back
    if not state.plan.steps and asked is not None and asked.readings:
        return _asked(question.readings, asked.error)  # the reply shows the readings
    if not tables:
        return Told(_no_rows(state, answers))
    partial = state.outcome is Outcome.PARTIAL  # what the system says, not a count
    if len(tables) == 1:
        return _answer(question.readings, tables[0], partial)
    # several tables are not the one answer that the question asks for
    told = _answer((), tables[0], partial)
    return told._replace(others=tuple(map(_shown, tables)))


def _no_rows(state: SupervisorState, answers: Sequence[ToolCallRequest]) -> Any:
    assert state.plan is not None
    if answers:
        tools = ", ".join(s.tool_name for s in answers)
        return UnsupportedOutcome(
            feature=f"a plan that ends in {tools} gives no rows",
            error_type="no construct",
        )
    if not state.plan.steps:
        return UnsupportedOutcome(
            feature=state.plan.reasoning or "no plan", error_type="NO_PLAN"
        )
    why = "; ".join(e.message for e in state.plan_violations) or "no step ran"
    return _broke("PLANNING", why, {})


class _AcceptedJob:
    """A job sink that accepts every job and never ends one."""

    dataset_id = "results"

    async def enqueue(self, job: Any) -> JobTicket:
        return JobTicket("job-1", "QUEUED")


def _queueing(rt: DGMRuntime) -> DGMRuntime:
    """*rt* on a host that has a sink, with a budget that runs nothing at once."""
    sink = SinkTarget.DUCKDB
    nothing = CostEstimate(cpu_ops=0, io_ops=0)
    gate = ExecutionGate(
        refinements=rt.recommender,
        async_target=AsyncTarget(sink, "https://host/callback"),
    )
    executor = copy.copy(rt.executor)
    executor._auth = auth({**GRANTS, "results": {Action.WRITE}})
    executor._sinks = {sink.value: _AcceptedJob()}
    budget = dataclasses.replace(
        rt.budget, streaming_threshold=nothing, async_threshold=nothing
    )
    return dataclasses.replace(rt, gate=gate, executor=executor, budget=budget)


def _host(queued: int) -> Callable[..., Any]:
    """``open_session`` of a host that runs its first *queued* answers as jobs."""
    left = [queued]

    @contextmanager
    def opener(*args: Any, **kwargs: Any) -> Iterator[Any]:
        with open_session(*args, **kwargs) as session:
            if left[0]:
                left[0] -= 1
                yield dataclasses.replace(session, runtime=_queueing(session.runtime))
            else:
                yield session

    return opener


def _supervised(
    fixture: Fixture,
    question: QuestionInput,
    model: Any,
    utterance: str,
    history: list[dict[str, str]],
    queued: int = 0,
    open_question: Any = None,
) -> Told:
    source = _Source(fixture)
    runtime = make_runtime(
        auth(GRANTS), lambda _dataset: source, make_default_budget(), model=model,
        timeout=TIMEOUT,
    )  # fmt: skip
    if queued:
        tool = ContractQueryTool(model, open_session=_host(queued))
        runtime.registry = {**runtime.registry, "dgm_query": tool}
    state = run_supervisor(
        utterance, runtime, history=history, open_question=open_question
    )
    told = _concluded(state, question)
    text = told.text or state.synthesis or ""
    return told._replace(text=text, asked_back=state.asked_back)


# --------------------------------------------------------------------------
# One trial
# --------------------------------------------------------------------------


def _settle(
    fixture: Fixture, question: QuestionInput, model: Any, first: Told
) -> tuple[int, Any]:
    """The person replies until the question is settled, or gives up."""
    assert question.intent is not None
    said = [question.utterance]
    history: list[dict[str, str]] = []
    told, asked = first, 1
    while True:
        history += [
            {"role": "user", "content": said[-1]},
            {"role": "assistant", "content": told.text},
        ]
        said.append(question.intent.reply)
        asks = told.asked_back
        told = _supervised(
            fixture, question, model, said[-1], history, open_question=asks
        )
        if told.observed.kind not in QUESTIONS or asked == MAX_REPLIES:
            return asked, told.observed
        asked += 1


def _first(fixture: Fixture, case: Case, question: QuestionInput, model: Any) -> Told:
    if case.parameters["user_present"]:
        return _with_a_user(fixture, question, model)
    if case.capability in SUPERVISED:
        queued: Any = case.parameters["queued_answers"]
        return _supervised(fixture, question, model, question.utterance, [], queued)
    return _one_call(fixture, question, model)


def observe(case: Case, model: Any) -> tuple[Any, Heard | None]:
    """One trial: how the first message ended, and all that was said.

    It runs on a database that no other trial has seen.  A fault of this module is an
    error of the harness, and the run goes on."""
    fixture = fixtures.build(case.fixture)
    question = case.input
    assert isinstance(question, QuestionInput)
    with fixture.con:
        try:
            told = _first(fixture, case, question, model)
            asked, settled = int(told.observed.kind in QUESTIONS), None
            alone = not case.parameters["user_present"]
            if asked and alone and question.intent is not None:
                asked, settled = _settle(fixture, question, model, told)
        except Exception as exc:  # noqa: BLE001 — reported as an error of the harness
            return Error(stage="harness", error_type=type(exc).__name__,
                         message=str(exc)), None  # fmt: skip
    heard = Heard(
        readings=told.readings,
        others=told.others,
        agree=told.agree,
        assumed=told.assumed,
        questions=asked,
        settled=settled,
    )
    return told.observed, heard
