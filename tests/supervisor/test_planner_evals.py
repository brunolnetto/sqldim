"""Planners: the LLM planner fails closed; the demo planner is deterministic."""

from __future__ import annotations

from dataclasses import replace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic_ai.messages import ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic import ValidationError

from sqldim.core.query.dgm.nl.supervisor._planner import (
    KeywordDemoPlanner,
    LLMPlanner,
    PlannerView,
    _PlannerStep,
    _PlanResult,
    _render_view,
)
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    SupervisorPlan,
    ToolCallRequest,
    ToolCallResult,
    ToolError,
    ToolErrorKind,
)
from tests.supervisor._fakes import plan, step

_TOOLS = tuple(
    t.capability_schema
    for t in build_registry(demo=True).values()
    if t.capability_schema.available
)

_WITH_JOIN = tuple(
    replace(t.capability_schema, available=True)
    for t in build_registry(demo=True).values()
    if t.capability_schema.name in ("dgm_query", "dgm_correlate")
)


def _view(goal: str = "top revenue products", **kw: Any) -> PlannerView:
    defaults: dict[str, Any] = {
        "plan_id": "p1",
        "version": 1,
        "datasets": ("commerce",),
        "tools": _TOOLS,
    }
    return PlannerView(goal=goal, **{**defaults, **kw})


def _agent_returning(result: _PlanResult) -> MagicMock:
    run = MagicMock()
    run.output = result
    agent = MagicMock()
    agent.run_sync.return_value = run
    return agent


class TestLLMPlanner:
    def test_requires_a_model(self) -> None:
        with pytest.raises(ValueError):
            LLMPlanner(None)

    def test_converts_model_output(self) -> None:
        out = _PlanResult(
            steps=[
                _PlannerStep(
                    call_id="q1",
                    tool_name="dgm_query",
                    arguments={"dataset": "commerce", "utterance": "top revenue"},
                    budget_fraction=0.7,
                )
            ],
            confidence=1.4,
            reasoning="one query",
        )
        with patch("pydantic_ai.Agent", return_value=_agent_returning(out)):
            p = LLMPlanner(MagicMock()).propose(_view())
        assert [s.call_id for s in p.steps] == ["q1"]
        assert p.steps[0].budget_fraction == 0.7  # not renormalised
        assert p.steps[0].datasets is None  # never taken from the model
        assert (p.plan_id, p.version) == ("p1", 1)
        assert p.confidence == 1.0

    def test_failure_propagates_without_fallback(self) -> None:
        with patch("pydantic_ai.Agent", side_effect=RuntimeError("api down")):
            with pytest.raises(RuntimeError, match="api down"):
                LLMPlanner(MagicMock()).propose(_view("How many orders?"))

    @staticmethod
    def _replan(*given: _PlannerStep, refused: bool = False) -> SupervisorPlan:
        """A new plan after ``q1`` was answered and ``c1`` was rejected."""
        first = {"dataset": "commerce", "utterance": "revenue"}
        done = ToolCallRequest(
            call_id="q1", tool_name="dgm_query", arguments=first, budget_fraction=0.5
        )
        wrong = done.model_copy(update={"call_id": "c1", "tool_name": "dgm_correlate"})
        previous = SupervisorPlan(
            plan_id="p1", version=1, goal="g", steps=[done, wrong], confidence=1.0
        )
        results = (
            ToolCallResult(
                call_id="q1",
                tool_name="dgm_query",
                status=CallStatus.SUCCEEDED,
                data={},
                attempts=1,
            ),
            ToolCallResult.failure(
                wrong, CallStatus.REJECTED, ToolErrorKind.INVALID_ARGUMENTS, "wrong"
            ),
        )
        out = _PlanResult(
            steps=list(given), refused=refused, confidence=1.0, reasoning=""
        )
        view = _view(previous=previous, results=results, version=2)
        with patch("pydantic_ai.Agent", return_value=_agent_returning(out)):
            return LLMPlanner(MagicMock()).propose(view)

    def test_a_new_plan_keeps_the_answered_calls(self) -> None:
        """D73: the model leaves them out, or writes them in other words."""
        right = _PlannerStep(
            call_id="c2",
            tool_name="dgm_correlate",
            arguments={"left": "q1"},
            depends_on=["q1"],
            budget_fraction=0.5,
        )
        other = _PlannerStep(
            call_id="q1",
            tool_name="dgm_query",
            arguments={"dataset": "commerce", "utterance": "revenue by Shop.name"},
            budget_fraction=0.3,
        )
        for given in ((right,), (other, right)):
            steps = self._replan(*given).steps
            assert [s.call_id for s in steps] == ["q1", "c2"]
            assert steps[0].arguments["utterance"] == "revenue"

    def test_a_call_named_in_the_arguments_is_a_dependency(self) -> None:
        """The model wrote ``left`` and ``right`` and left ``depends_on`` empty."""
        joined = _PlannerStep(
            call_id="c2",
            tool_name="dgm_correlate",
            arguments={"left": "q1", "right": "q2", "keys": ["Product.name"]},
            depends_on=["q2"],
            budget_fraction=0.5,
        )
        assert self._replan(joined).steps[-1].depends_on == ["q2", "q1"]
        unknown = joined.model_copy(update={"tool_name": "x", "depends_on": []})
        assert self._replan(unknown).steps[-1].depends_on == []

    def test_a_new_plan_that_refuses_keeps_nothing(self) -> None:
        assert self._replan(refused=True).steps == []

    def test_the_budget_left_is_not_rounded_up(self) -> None:
        plan = self._replan(refused=True)
        text = _render_view(_view(previous=plan, remaining_fraction=0.999973))
        assert "Remaining budget fraction: 0.99" in text

    @staticmethod
    def _ask(
        tools: Any, *plans: list[_PlannerStep], times: int = 1, **view: Any
    ) -> tuple[SupervisorPlan, str]:
        """The plan of a model that gives *plans* one after the other, and what it
        was told in between."""
        told: list[str] = []

        def model(messages: list[Any], info: AgentInfo) -> ModelResponse:
            parts = messages[-1].parts
            told.extend(str(p.content) for p in parts if p.part_kind == "retry-prompt")
            steps = plans[1 if told else 0]
            out = _PlanResult(steps=steps, confidence=1.0, reasoning="")
            name = info.output_tools[0].name
            call = [ToolCallPart(name, out.model_dump()) for _ in range(times)]
            return ModelResponse(parts=call)

        plan = LLMPlanner(FunctionModel(model)).propose(_view(tools=tools, **view))
        return plan, " ".join(told)

    _QUESTIONS = [
        _PlannerStep(
            call_id=c,
            tool_name="dgm_query",
            arguments={"dataset": "commerce", "utterance": c},
            budget_fraction=0.3,
        )
        for c in ("q1", "q2")
    ]
    _JOINED = _PlannerStep(
        call_id="c1",
        tool_name="dgm_correlate",
        arguments={"left": "q1", "right": "q2", "keys": ["Shop.name"]},
        budget_fraction=0.3,
    )

    @pytest.mark.parametrize("joined", [True, False], ids=["joins them", "keeps it"])
    def test_loose_answers_are_questioned_once(self, joined: bool) -> None:
        """#363: two tables, or two questions that the user asked at once."""
        again = [*self._QUESTIONS, *([self._JOINED] if joined else [])]
        plan, told = self._ask(_WITH_JOIN, self._QUESTIONS, again)
        assert [s.call_id for s in plan.steps] == [s.call_id for s in again]
        assert "q1, q2" in told and told.count("separate tables") == 1

    def test_a_plan_given_twice_at_once_is_questioned(self) -> None:
        """A model can write its output two times in one response (#369)."""
        joined = [*self._QUESTIONS, self._JOINED]
        plan, told = self._ask(_WITH_JOIN, self._QUESTIONS, joined, times=2)
        assert [s.call_id for s in plan.steps] == ["q1", "q2", "c1"]
        assert "separate tables" in told

    @pytest.mark.parametrize("unused", [["q1"], ["q1", "q2"]], ids=["one", "both"])
    def test_an_answered_question_is_not_asked_again(self, unused: list[str]) -> None:
        """#369: the model joins new questions, and the answered ones stay loose."""
        done = [
            ToolCallRequest(**s.model_dump()) for s in self._QUESTIONS[: len(unused)]
        ]
        answers = tuple(
            ToolCallResult(
                call_id=c,
                tool_name="dgm_query",
                status=CallStatus.SUCCEEDED,
                data={},
                attempts=1,
            )
            for c in unused
        )
        again = [
            s.model_copy(update={"call_id": f"{s.call_id}_new"})
            for s in self._QUESTIONS
        ]
        names = {"left": "q1_new", "right": "q2_new", "keys": ["Shop.name"]}
        joined = self._JOINED.model_copy(update={"arguments": names})
        previous = SupervisorPlan(
            plan_id="p1", version=1, goal="g", steps=done, confidence=1.0
        )
        replan = {"previous": previous, "results": answers, "version": 2}
        plan, told = self._ask(_WITH_JOIN, [*again, joined], [self._JOINED], **replan)
        assert [s.call_id for s in plan.steps] == [*unused, "c1"]
        assert told.startswith(f"{', '.join(unused)}: answered already")
        assert "separate tables" not in told

    def test_nothing_to_question(self) -> None:
        """Joined already, only one question, or no tool to join them."""
        for tools, steps in (
            (_WITH_JOIN, [*self._QUESTIONS, self._JOINED]),
            (_WITH_JOIN, self._QUESTIONS[:1]),
            ((), self._QUESTIONS),
        ):
            assert self._ask(tools, steps) == (self._ask(tools, steps)[0], "")

    def test_empty_plan_is_kept_empty(self) -> None:
        out = _PlanResult(
            steps=[], refused=True, confidence=0.2, reasoning="cannot answer"
        )
        with patch("pydantic_ai.Agent", return_value=_agent_returning(out)):
            p = LLMPlanner(MagicMock()).propose(_view("?"))
        assert p.steps == []
        assert p.reasoning == "cannot answer"

    def test_prompt_shows_only_view_contents(self) -> None:
        text = _render_view(_view(datasets=("commerce",)))
        assert "Datasets: commerce" in text
        assert "dgm_query" in text
        assert "dgm_correlate" not in text

    def test_replan_prompt_carries_results_and_violations(self) -> None:
        violation = ToolError(
            kind=ToolErrorKind.UNKNOWN_TOOL,
            message="unknown tool 'x'",
            context={"rule": "P3"},
        )
        text = _render_view(
            _view(
                version=2,
                previous=plan(step("a")),
                violations=(violation,),
                remaining_fraction=0.25,
            )
        )
        assert "Current plan (version 1)" in text
        assert "P3: unknown tool 'x'" in text
        assert "0.25" in text


@pytest.mark.parametrize("refused", [True, False])
def test_a_plan_has_steps_or_refuses(refused: bool) -> None:
    """A model said "query it directly" and gave no step (#335)."""
    one = _PlannerStep(call_id="q", tool_name="t", arguments={}, budget_fraction=1)
    steps = [one] if refused else []
    with pytest.raises(ValidationError, match="at least one step, or set refused"):
        _PlanResult(steps=steps, refused=refused, confidence=1, reasoning="")


def test_a_message_after_a_conversation_is_not_called_a_question() -> None:
    """It can be the answer to what was asked back (#330)."""
    turns = (
        {"role": "user", "content": "How many units did each carrier handle?"},
        {"role": "assistant", "content": "Which one do you mean?"},
    )
    later = _render_view(_view("The carriers that scanned the parcels.", history=turns))
    assert later.endswith(
        "Earlier question: How many units did each carrier handle?\n"
        "Message: The carriers that scanned the parcels."
    )
    assert "Prior conversation:" in later
    assert _render_view(_view("top products")).endswith("Question: top products")


@pytest.mark.parametrize(
    "utterance",
    [
        "How many orders were placed last month?",
        "Which datasets can you see?",
        "correlate revenue and churn",
        "",
    ],
)
class TestKeywordDemoPlannerInvariants:
    def test_deterministic(self, utterance: str) -> None:
        a = KeywordDemoPlanner().propose(_view(utterance))
        b = KeywordDemoPlanner().propose(_view(utterance))
        assert a == b

    def test_budget_at_most_one(self, utterance: str) -> None:
        assert (
            KeywordDemoPlanner().propose(_view(utterance)).total_budget_fraction <= 1.0
        )

    def test_only_view_tools(self, utterance: str) -> None:
        p = KeywordDemoPlanner().propose(_view(utterance))
        assert {s.tool_name for s in p.steps} <= {t.name for t in _TOOLS}
