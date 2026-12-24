"""A turn is traced to its stages (§11.10, D61; #226).

Each case is one question on the real runtime and DuckDB, with a scripted
language model.  It states the ending, the stage that stopped the turn, and
whether a query ran, and the statements the database received must agree.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pytest
from pydantic_ai.exceptions import ModelHTTPError

from sqldim.core.query.dgm.nl.pipeline import (
    AgentTimeout,
    AgentUnavailable,
    Ending,
    Stage,
    TurnTrace,
    resume_turn,
    turn_trace,
)
from sqldim.core.query.dgm.nl.pipeline._agents import _numbers
from sqldim.core.query.dgm.nl.pipeline._topology import COMPONENTS
from sqldim.core.query.dgm.runtime import NoCandidates, Refusal, UnknownIdentifier
from tests.query._nl_pipeline_fixtures import Conversation, Costs, Script, World, world
from tests.query._runtime_fixtures import RecordingSink, database
from tests.query.test_nl_pipeline import ALL, EU
from tests.query.test_nl_recovery import UNVERSIONED

BLANK = {"explanation": " ", "follow_up_suggestions": []}
WRONG_TIME = {"confidence": 7}


def _says(text: str) -> Script:
    return Script(explanation={"explanation": text, "follow_up_suggestions": []})


def _unread(_prompt: str) -> dict[str, Any]:
    read = {"resolved": [], "values": [], "unresolved": ["churn"]}
    return {**read, "node_aliases": {}}


def _refusing(cause: Refusal | None) -> World:
    """A host whose question space refuses every question for *cause*."""

    class Space:
        def questions(self, _grounding: Any) -> Any:
            raise NoCandidates("refused", cause, "AS2" if cause else None)

    return world(space=Space())  # type: ignore[arg-type]


def _broken() -> World:
    con = database()
    con.execute("DROP TABLE dim_customer")
    return world(con=con)


@dataclass(frozen=True)
class Case:
    ending: Ending
    stopped_at: Stage | None
    host: Callable[[], World] = world
    script: Callable[[], Script] = Script
    code: str | None = None
    pick: str | None = EU
    alone: bool = False  # nobody is there to explain a word
    ran: int = 0  # statements the database received
    raises: type[Exception] | None = None


_ASYNC: dict[str, Any] = {"costs": Costs(eu=5_000), "dag": UNVERSIONED}
CASES: dict[str, Case] = {
    "answered": Case(Ending.ANSWERED, None, ran=1),
    "empty": Case(
        Ending.EMPTY,
        None,
        lambda: world(con=_without_customers()),
        ran=1,
    ),
    "queued": Case(Ending.QUEUED, None, lambda: world(**_ASYNC)),
    "asked-for-a-word": Case(
        Ending.ASKED,
        Stage.GROUNDING,
        script=lambda: Script(entity=_unread),
        pick=None,
    ),
    "asked-to-pick": Case(Ending.ASKED, Stage.INTERPRETATION, pick=None),
    "asked-to-narrow": Case(Ending.ASKED, Stage.INTERPRETATION, pick=ALL),
    "unknown-word": Case(
        Ending.UNINTERPRETABLE,
        Stage.GROUNDING,
        script=lambda: Script(entity=_unread),
        code="NO_CANDIDATES",
        pick=None,
        alone=True,
    ),
    "breaks-a-rule": Case(
        Ending.REJECTED,
        Stage.INTERPRETATION,
        lambda: _refusing(Refusal.REJECTED),
        code="NO_CANDIDATES",
        pick=None,
    ),
    "lacks-a-part": Case(
        Ending.UNDERSPECIFIED,
        Stage.INTERPRETATION,
        lambda: _refusing(Refusal.UNDERSPECIFIED),
        code="NO_CANDIDATES",
        pick=None,
    ),
    "not-supported": Case(
        Ending.UNSUPPORTED,
        Stage.INTERPRETATION,
        lambda: _refusing(Refusal.UNSUPPORTED),
        code="NO_CANDIDATES",
        pick=None,
    ),
    "no-async-host": Case(
        Ending.UNSUPPORTED,
        Stage.CONSTRUCTION,
        lambda: world(costs=Costs(eu=5_000), async_target=False),
        code="NOT_CONFIGURED",
    ),
    "over-budget": Case(
        Ending.OVER_BUDGET,
        Stage.CONSTRUCTION,
        lambda: world(costs=Costs(eu=10**9)),
    ),
    "job-refused": Case(
        Ending.NOT_QUEUED,
        Stage.EXECUTION,
        lambda: world(**_ASYNC, sink=RecordingSink(fail=OSError("down"))),
    ),
    "grounding-broke": Case(
        Ending.FAILED,
        Stage.GROUNDING,
        script=lambda: Script(entity={"resolved": "x"}),
        code="AGENT_OUTPUT",
        pick=None,
    ),
    "interpretation-broke": Case(
        Ending.FAILED,
        Stage.INTERPRETATION,
        script=lambda: Script(temporal=WRONG_TIME),
        code="AGENT_OUTPUT",
        pick=None,
    ),
    "query-broke": Case(
        Ending.FAILED, Stage.EXECUTION, _broken, code="EXECUTION", ran=1
    ),
    "no-grant": Case(
        Ending.FAILED,
        Stage.EXECUTION,
        lambda: world(read=("sales",)),
        code="UNAUTHORIZED",
    ),
    "answer-broke": Case(
        Ending.ANSWERED,
        Stage.ANSWER,
        script=lambda: Script(explanation=BLANK),
        code="AGENT_OUTPUT",
        ran=1,
    ),
    "answer-invents-a-number": Case(
        Ending.ANSWERED,
        Stage.ANSWER,
        script=lambda: _says("The EU has 4,711 customers."),
        code="AGENT_OUTPUT",
        ran=1,
    ),
    "both-broke": Case(
        Ending.FAILED,
        Stage.INTERPRETATION,
        script=lambda: Script(temporal=WRONG_TIME, explanation=BLANK),
        code="AGENT_OUTPUT",
        pick=None,
    ),
    "model-unreachable": Case(
        Ending.INCONCLUSIVE,
        Stage.GROUNDING,
        script=lambda: Script(entity=ModelHTTPError(503, "m")),
        pick=None,
        raises=AgentUnavailable,
    ),
    "model-unreachable-at-the-end": Case(
        Ending.ANSWERED,
        Stage.ANSWER,
        script=lambda: Script(explanation=ModelHTTPError(503, "m")),
        ran=1,
        raises=AgentUnavailable,
    ),
}


def _without_customers() -> Any:
    con = database()
    con.execute("DELETE FROM dim_customer")
    return con


async def _traced(c: Conversation) -> TurnTrace:
    return await turn_trace(c.app, c.world.runtime, "t")


async def _play(case: Case) -> tuple[Conversation, TurnTrace]:
    c = Conversation(case.host(), case.script())

    async def talk() -> None:
        shown = await c.send({"utterance": EU, "use_defaults": case.alone})
        if case.pick:
            await c.pick(shown, case.pick)

    if case.raises is None:
        await talk()
    else:
        with pytest.raises(case.raises):
            await talk()
    return c, await _traced(c)


class TestEndings:
    @pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
    async def test_the_ending_and_its_stage(self, case: Case) -> None:
        c, trace = await _play(case)
        assert (trace.ending, trace.stopped_at) == (case.ending, case.stopped_at)
        assert (trace.error.code if trace.error else None) == case.code
        ran = c.world.backend.statements
        assert len(ran) == case.ran
        if trace.ending in (Ending.ANSWERED, Ending.EMPTY):
            assert trace.executed is not None
            assert [trace.executed.query_text] == ran == [trace.planned_query]
        else:
            assert trace.executed is None

    def test_every_ending_has_a_case(self) -> None:
        covered = {case.ending for case in CASES.values()}
        assert covered == set(Ending) - {Ending.ABANDONED}  # below

    def test_every_stage_has_a_node(self) -> None:
        assert {c.stage for c in COMPONENTS.values()} == set(Stage)

    async def test_no_valid_pick(self) -> None:
        c = Conversation(world())
        await c.ask()
        for _ in range(3):
            await c.answer(action="select", option_set_version=9, candidate_id="x")
        trace = await _traced(c)
        assert trace.ending is Ending.ABANDONED
        assert trace.stopped_at is Stage.INTERPRETATION


class TestSteps:
    async def test_the_steps_are_those_that_ran(self) -> None:
        c, trace = await _play(CASES["answered"])
        ran = list(dict.fromkeys(c.visited))
        assert [s.node for s in trace.steps] == ran
        assert {s.status for s in trace.steps} == {"done"}
        times = [s.started_at for s in trace.steps]
        assert times == sorted(times)

    async def test_each_step_says_what_it_gave(self) -> None:
        _, trace = await _play(CASES["answered"])
        output = {s.node: s.output for s in trace.steps}
        read = output["entity_resolution"]["entity_result"]
        assert read["resolved"] == [{"alias": "c", "prop": "region"}]
        assert EU in output["candidate_generation"]["options"]["items"]
        assert output["confirmation_loop"]["selected"]["description"] == EU
        assert output["dag_construction"]["plan"]["question_key"] == trace.question_key
        result = output["execution"]["final_result"]
        assert result["row_count"] == 5 and "rows" not in result
        assert result["datasets"] == ["crm"]

    async def test_a_query_that_broke_is_still_shown(self) -> None:
        c, trace = await _play(CASES["query-broke"])
        assert [trace.planned_query] == c.world.backend.statements
        assert trace.steps[-2].status == "failed"
        assert trace.steps[-2].error == trace.error

    async def test_an_attempt_that_was_repeated_is_not_forgotten(self) -> None:
        replies: list[Any] = [ModelHTTPError(503, "m"), {"confidence": 0.0}]
        c = Conversation(world(), Script(temporal=lambda _p: replies.pop(0)))
        with pytest.raises(AgentUnavailable):
            await c.ask()
        first = await _traced(c)
        assert (first.ending, first.stopped_at) == (
            Ending.INCONCLUSIVE,
            Stage.INTERPRETATION,
        )
        assert first.steps[-1].status == "not_carried_out"
        await resume_turn(c.app, c.world.runtime, "t")
        trace = await _traced(c)
        assert trace.ending is Ending.ASKED
        [step] = [s for s in trace.steps if s.node == "temporal_classification"]
        assert step.status == "done"
        assert "AgentUnavailable" in str(step.interrupted)

    async def test_a_step_that_timed_out(self) -> None:
        async def slow(_p: str) -> Any:
            await asyncio.sleep(30)

        c = Conversation(world(), Script(entity=slow), timeout_s=0.2)
        with pytest.raises(AgentTimeout):
            await c.ask()
        trace = await _traced(c)
        assert trace.ending is Ending.INCONCLUSIVE
        assert "AgentTimeout" in str(trace.steps[-1].interrupted)

    async def test_only_the_current_turn(self) -> None:
        c, before = await _play(CASES["answered"])
        await c.ask("All customers")
        trace = await _traced(c)
        assert (trace.utterance, trace.ending) == ("All customers", Ending.ASKED)
        assert trace.executed is None and trace.question_key is None
        assert len(trace.steps) == 6 < len(before.steps)

    async def test_the_same_case_gives_the_same_trace(self) -> None:
        def timeless(t: TurnTrace) -> Any:
            return t.model_dump(exclude={"steps": {"__all__": {"started_at"}}})

        (_, a), (_, b) = [await _play(CASES["answered"]) for _ in range(2)]
        assert timeless(a) == timeless(b)

    async def test_no_turn(self) -> None:
        c = Conversation(world())
        with pytest.raises(UnknownIdentifier, match="no turn"):
            await _traced(c)


class TestTheAnswerInWords:
    """The agent does not get the rows, so a number that is not in its facts
    did not come from the query."""

    @pytest.mark.parametrize(
        "text",
        ["Five customers.", "The query gave 5 rows.", "There are 05 rows, or 5.0."],
    )
    async def test_a_number_of_the_facts_is_kept(self, text: str) -> None:
        _, trace = await _play(Case(Ending.ANSWERED, None, script=lambda: _says(text)))
        assert trace.stopped_at is None
        assert trace.steps[-1].output["explanation"] == text

    async def test_the_agent_may_correct_itself(self) -> None:
        texts = ["There are 4711.", "The query gave 5 rows."]
        script = Script(
            explanation=lambda _p: {
                "explanation": texts.pop(0),
                "follow_up_suggestions": [],
            }
        )
        _, trace = await _play(Case(Ending.ANSWERED, None, script=lambda: script))
        assert trace.stopped_at is None and texts == []

    @pytest.mark.parametrize(
        ("a", "b", "same"),
        [
            ("1,234", "1234", True),
            ("1.234.567", "1234567", True),
            ("0.50", "0.5", True),
            ("10", "1", False),
            ("100", "10", False),
            ("12.5", "13", False),
            ("12.5", "125", False),
            ("1,234.50", "1234.5", True),
            ("0", "0.0", True),
        ],
    )
    def test_ways_to_write_a_number(self, a: str, b: str, same: bool) -> None:
        [ways_a], [ways_b] = _numbers(a).values(), _numbers(b).values()
        assert bool(ways_a & ways_b) is same
