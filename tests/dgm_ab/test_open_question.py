"""A question that is asked back stays open for the user's next message (#330, D70).

A language model says that the message answers, and which reading it picks.  Code
continues the same question with the user's own words, and nobody reads it again.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError
from pydantic_ai.models.wrapper import WrapperModel

from sqldim.core.query.dgm.nl.pipeline._words import other_numbers, picks_another
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._open_question import open_of
from sqldim.core.query.dgm.nl.supervisor._tool_call import CallFailed
from sqldim.core.query.dgm.nl.supervisor._tools import _capability
from sqldim.core.query.dgm.nl.supervisor._planner import _render_reply, _shown_schema
from sqldim.core.query.dgm.nl.supervisor._schemas import QueryArgs
from sqldim.core.query.dgm.nl.supervisor._types import (
    OpenQuestion,
    Outcome,
    SupervisorState,
    ToolError,
    ToolErrorKind,
)
from tests.dgm_ab import fixtures, ideal, nl_runtime
from tests.dgm_ab.test_periods import AT, BEFORE, FROM, OF_BRAND, ORDERED, SUM, period
from tests.supervisor._fakes import auth

UNITS = "How many units did each carrier handle?"
SCANNED = "The carriers that scanned the parcels."
DATES = "from 2024-04-01 and before 2024-07-01"


class Counted(WrapperModel):
    calls = 0

    async def request(self, *args: Any) -> Any:
        self.calls += 1
        return await self.wrapped.request(*args)


def turn(
    message: str, before: SupervisorState | None = None, **scripted: Any
) -> tuple[SupervisorState, int]:
    """One message of a conversation, and how often the model was called."""
    model = Counted(ideal.model(**scripted))
    fixture = fixtures.build("base")
    with fixture.con:
        runtime = make_runtime(
            auth(nl_runtime.GRANTS),
            lambda _dataset: nl_runtime._Source(fixture),
            nl_runtime.make_default_budget(),
            model=model,
        )
        state = run_supervisor(
            message,
            runtime,
            history=before.conversation_history if before else None,
            open_question=before.asked_back if before else None,
        )
    return state, model.calls


def rows(state: SupervisorState) -> set[tuple[str, ...]]:
    assert state.outcome is Outcome.COMPLETE, state.synthesis
    (result,) = state.results.values()
    return {tuple(map(str, r.values())) for r in result.data["rows"]}


def error(state: SupervisorState) -> Any:
    (result,) = state.results.values()
    assert result.error is not None and result.data is None
    return result.error


@pytest.fixture(scope="module")
def asked() -> SupervisorState:
    state, _ = turn(UNITS)
    assert state.outcome is Outcome.ABORTED and state.asked_back is not None
    return state


def by(plan: dict[str, Any], message: str = SCANNED) -> dict[str, Any]:
    return {"plans": {message: [plan]}}


def test_the_question_continues_with_the_reading_that_is_picked(
    asked: SupervisorState,
) -> None:
    state, calls = turn(SCANNED, asked)
    assert rows(state) == {("Far", "6"), ("Fast", "8")}
    assert calls == 2  # the reply and the explanation: nobody read the question again
    assert f"Your answer was taken for the question '{UNITS}'" in str(state.synthesis)
    assert "Question taken:" in str(state.synthesis)
    assert state.asked_back is None


def test_a_planner_that_leaves_the_choice_to_the_user_ends_the_turn() -> None:
    state, _ = turn(UNITS, plans={f"{UNITS} (again)": []})
    assert state.outcome is Outcome.FAILED and state.replans == 1
    assert "The readings:\n  1. " in str(state.synthesis)
    assert rows(turn(SCANNED, state)[0]) == {("Far", "6"), ("Fast", "8")}


def test_the_other_reading_has_its_own_answer(asked: SupervisorState) -> None:
    message = "The ones that carried them"
    state, _ = turn(message, asked, **by(ideal.proceed("carries"), message))
    assert rows(state) == {("Far", "5"), ("Fast", "8")}


@pytest.mark.parametrize(
    ("reading", "why"),
    [
        ("carries", "the relation in the answer is not that of"),  # it says "scanned"
        (None, "the answer does not say which"),
        (9, "the answer does not say which"),
    ],
)
def test_a_pick_that_the_message_does_not_state_is_asked_again(
    asked: SupervisorState, reading: Any, why: str
) -> None:
    state, _ = turn(SCANNED, asked, **by(ideal.proceed(reading)))
    found = error(state)
    assert found.kind is ToolErrorKind.NEEDS_CLARIFICATION and why in found.message
    assert state.replans == 0  # only the user can say it
    assert "The readings are still:\n  1. " in str(state.synthesis)
    assert state.asked_back == asked.asked_back  # and the user can still answer
    assert rows(turn(SCANNED, state)[0]) == {("Far", "6"), ("Fast", "8")}


@pytest.mark.parametrize(
    ("message", "why"),
    [
        ("The highest, of those that scanned", "the function in the answer"),
        ("The carriers that scanned them in 2024", "the answer adds 2024"),
    ],
)
def test_a_message_that_says_more_is_not_half_answered(
    asked: SupervisorState, message: str, why: str
) -> None:
    state, _ = turn(message, asked, **by(ideal.proceed("reports"), message))
    assert why in error(state).message


@pytest.mark.parametrize(
    ("message", "found"),
    [
        ("option 2", []),
        ("the 2nd", []),
        ("2, in 2024-05", ["2024-05"]),
        ("over 1,000", ["1,000"]),
    ],
)
def test_the_number_of_the_reading_is_no_other_number(
    message: str, found: list[str]
) -> None:
    assert other_numbers(message, 2) == found


def test_the_open_question_is_plain_data_without_rows(asked: SupervisorState) -> None:
    kept = asked.asked_back
    assert kept is not None and kept.utterance == UNITS and len(kept.readings) == 2
    plain = json.dumps(kept.model_dump(mode="json"))
    assert OpenQuestion.model_validate_json(plain) == kept
    assert "spec" not in plain and "Far" not in plain
    assert f"  1. {kept.readings[0]['description']}" in str(asked.synthesis)


def test_a_reading_that_is_no_longer_there_is_not_replaced(
    asked: SupervisorState,
) -> None:
    kept = asked.asked_back
    assert kept is not None
    gone = [{**r, "candidate_id": "sha256:" + "0" * 64} for r in kept.readings]
    context = {**kept.error.context, "options": gone}
    other = kept.model_copy(
        update={"error": kept.error.model_copy(update={"context": context})}
    )
    state, _ = turn(SCANNED, asked.model_copy(update={"asked_back": other}))
    assert "no longer has that reading" in error(state).message


def test_a_new_question_is_planned_as_one(asked: SupervisorState) -> None:
    new = "How many units did each carrier carry?"
    state, _ = turn(new, asked, **by(ideal.query("q", new), new))
    assert rows(state) == {("Far", "5"), ("Fast", "8")}
    assert state.asked_back is None


class TestATerm:
    QUESTION = f"{OF_BRAND} in the period?"
    FULL = f"{OF_BRAND} {DATES}?"

    def first(self) -> SupervisorState:
        known = {self.QUESTION: self.read(period())}
        state, _ = turn(self.QUESTION, changed=known)
        assert state.asked_back is not None
        return state

    def read(self, temporal: Any, *values: Any) -> Any:
        whole = {"confidence": 0.0}
        return ideal.read(ideal.BRAND, SUM, values=values), temporal, whole

    def test_the_users_words_take_its_place(self) -> None:
        known = {self.FULL: self.read(period(DATES), FROM, BEFORE)}
        message = f"{DATES}."
        plans = by(ideal.proceed(), message)
        state, _ = turn(message, self.first(), changed=known, **plans)
        assert rows(state) == ORDERED
        (result,) = state.results.values()
        assert result.data["utterance"] == self.FULL
        assert result.data["unstated_values"] == []
        assert state.asked_back is None

    def test_an_answer_that_is_not_exact_is_asked_about_again(self) -> None:
        """The question is now the one with the user's words in it."""
        dates = "from 2024-04-01 to 2024-07-01"
        until = (AT, "<=", "2024-07-01", "2024-07-01")
        text = f"{OF_BRAND} {dates}?"
        known = {text: self.read(period(dates), FROM, until)}
        plans = by(ideal.proceed(), dates)
        state, _ = turn(dates, self.first(), changed=known, **plans)
        assert state.asked_back is not None
        assert (state.asked_back.utterance, state.asked_back.term) == (text, dates)


@pytest.mark.parametrize(
    ("kept", "why"),
    [(None, "no question was asked back"), ("other", "is about 'other'")],
)
def test_nothing_continues_without_its_question(kept: str | None, why: str) -> None:
    error_ = ToolError(kind=ToolErrorKind.INVALID_ARGUMENTS, message="?")
    asked = kept and OpenQuestion(dataset=kept, utterance="q", error=error_, term="t")
    ctx: Any = SimpleNamespace(open_question=asked, user_text=("a",))
    with pytest.raises(CallFailed, match=why) as failed:
        open_of(ctx, "shop")
    assert failed.value.kind is ToolErrorKind.INVALID_ARGUMENTS


@pytest.mark.parametrize(
    "args",
    [
        {},
        {"utterance": "a", "continues": True},
        {"utterance": "a", "reading": 1},
        {"continues": True, "reading": 0},
    ],
)
def test_a_call_asks_or_continues(args: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        QueryArgs(dataset="shop", **args)


def test_the_model_sees_what_was_asked(asked: SupervisorState) -> None:
    kept = asked.asked_back
    assert kept is not None
    shown = _render_reply(kept, SCANNED)
    assert shown.startswith(f"Question: {UNITS}") and shown.endswith(SCANNED)
    assert f"  2. {kept.readings[1]['description']}" in shown
    term = kept.model_copy(update={"read": None, "term": "churn"})
    assert "asked what 'churn' means" in _render_reply(term, SCANNED)


def test_a_planner_does_not_see_what_code_sets() -> None:
    """It wrote the question anew when it could continue it."""
    tool = _capability("dgm_query", available=True, version="1")
    shown = _shown_schema(tool)
    assert set(tool.input_schema["properties"]) - set(shown["properties"]) == {
        "continues",
        "reading",
    }
    assert shown["required"] == ["dataset", "utterance"]


@pytest.mark.parametrize(
    ("message", "another"),
    [
        ("those that scanned them", True),
        ("those that carried them", False),
        ("those that scanned what they carried", False),  # it states both
        ("the first", False),
        ("those that track them", False),  # no reading differs in it
    ],
)
def test_only_a_declared_word_speaks_against_a_pick(
    message: str, another: bool
) -> None:
    carried, scanned = (
        "units; through A carries B, B t C",
        "units; through A reports B, B t C",
    )
    terms = {"scan": "reports", "carries": "carries", "track": "t"}
    assert picks_another(message, carried, [carried, scanned], terms) is another
