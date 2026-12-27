"""A period that the question names, with its dates and without (#320, D67).

The questions are over the hand-written shop.  The language model is scripted, and
the answers come from the oracle's data, added up here.
"""

from __future__ import annotations

from typing import Any

import pytest

from sqldim.core.query.dgm.nl.supervisor._types import ToolCallResult, ToolErrorKind
from sqldim.core.query.dgm.runtime._periods import (
    Filter,
    is_dated,
    is_grouping,
    undated_period,
)
from tests.dgm_ab import fixtures, ideal, sem_runtime
from tests.dgm_ab.test_nl_audit import session
from tests.dgm_ab.test_relations import request_of
from tests.query._nl_pipeline_fixtures import Script

SUM = ("SUM", "total", ideal.REVENUE)
AT = "OrderLine.ordered_at"
FROM = (AT, ">=", "2024-04-01", "2024-04-01")
BEFORE = (AT, "<", "2024-07-01", "2024-07-01")
OF_BRAND = "What was the total revenue of each brand"
ORDERED = {("Acme", "226.40"), ("Bora", "60.00")}


def period(words: str = "in the period") -> dict[str, Any]:
    return {"window_type": "PERIOD", "words": words, "confidence": 1.0}


def ask(text: str, temporal: Any = None, **parts: Any) -> ToolCallResult:
    reading = ideal.read(ideal.BRAND, SUM, **parts)
    return request_of(text, Script(entity=reading, temporal=temporal or period()))


def rows(result: ToolCallResult) -> set[tuple[str, ...]]:
    assert result.error is None, result.error
    return {tuple(map(str, r.values())) for r in result.data["rows"]}


def test_the_answer_of_the_period_is_that_of_plain_sql() -> None:
    with fixtures.build("base").con as con:
        found = con.execute(
            "SELECT p.brand, SUM(o.revenue) FROM fact_order_line o "
            "JOIN dim_product p USING (product_id) WHERE o.ordered_at >= '2024-04-01' "
            "AND o.ordered_at < '2024-07-01' GROUP BY 1"
        ).fetchall()
    assert {tuple(map(str, r)) for r in found} == ORDERED


class TestAKeyIsNoPeriod:
    """ "By month" groups the result and limits nothing (#341)."""

    TEXT = "What was the total revenue by month"

    def ask(self, words: str, text: str = "", **parts: Any) -> ToolCallResult:
        said = f"{self.TEXT}{text}, going by the date on the order?"
        reading = ideal.read("Date.month", SUM, **parts)
        return request_of(said, Script(entity=reading, temporal=period(words)))

    def test_the_question_goes_on_to_which_date_is_meant(self) -> None:
        error = self.ask("by month").error
        assert error is not None and error.kind is ToolErrorKind.NEEDS_CLARIFICATION

    def test_a_period_beside_the_key_is_still_missing(self) -> None:
        for words in ("by month in the period", "in the period"):
            error = self.ask(words, " in the period").error
            assert error is not None and error.context["missing"] == ["period"]

    def test_words_that_are_no_key_of_the_result_stay_a_period(self) -> None:
        text = f"{OF_BRAND} by month?"
        error = ask(text, period("by month"), unresolved=("month",)).error
        assert error is not None and error.kind is ToolErrorKind.INVALID_ARGUMENTS


@pytest.mark.parametrize(
    ("words", "groups"),
    [
        ("by month", True),
        ("Per  Month", True),
        ("for each month", True),
        ("every order day", True),
        ("by year", False),
        ("in the month", False),
        ("the month", False),
        ("by month in 2024", False),
        ("by", False),
    ],
)
def test_which_words_only_group(words: str, groups: bool) -> None:
    assert is_grouping(words, ["month", "Order day"]) is groups


class TestWithoutDates:
    @pytest.mark.parametrize("unresolved", [(), ("the period",), ("in the period",)])
    def test_the_period_is_what_is_missing(self, unresolved: tuple[str, ...]) -> None:
        """Also if the entity agent says that it does not know the words."""
        error = ask(f"{OF_BRAND} in the period?", unresolved=unresolved).error
        assert error is not None and error.kind is ToolErrorKind.INVALID_ARGUMENTS
        assert error.context["cause"] == "UNDERSPECIFIED"
        assert error.context["missing"] == ["period"]
        assert "from 2024-04-01 and before 2024-07-01" in error.message

    def test_dates_of_something_else_are_not_its_dates(self) -> None:
        text = f"{OF_BRAND} in the period, for lines from 2024-04-01 and before 2024-07-01?"
        error = ask(text, values=(FROM, BEFORE)).error
        assert error is not None and error.context["missing"] == ["period"]

    def test_an_unknown_word_comes_first(self) -> None:
        text = "What was the total churn of each brand in the period?"
        error = ask(text, unresolved=("churn", "the period")).error
        assert error is not None and error.context["cause"] == "UNINTERPRETABLE"
        assert "['churn']" in error.message

    @pytest.mark.parametrize("bound", [FROM, BEFORE])
    def test_one_date_is_not_a_period(self, bound: Any) -> None:
        text = f"{OF_BRAND} from 2024-04-01 or before 2024-07-01 in the period?"
        error = ask(text, values=(bound,)).error
        assert error is not None and error.context["missing"] == ["period"]

    @pytest.mark.parametrize("words", ["", "last week"])
    def test_the_words_must_be_in_the_question(self, words: str) -> None:
        error = ask(f"{OF_BRAND} in the period?", period(words)).error
        assert error is not None and error.context["code"] == "AGENT_OUTPUT"

    def test_an_end_that_is_not_exact_is_asked_and_not_moved(self) -> None:
        """ "To" a day, for an instant, is not "before" it (#328, D69)."""
        dates = "from 2024-04-01 to 2024-07-01"
        until = (AT, "<=", "2024-07-01", "2024-07-01")
        error = ask(f"{OF_BRAND} {dates}?", period(dates), values=(FROM, until)).error
        assert error is not None and error.context["missing"] == ["period"]
        assert "from 2024-04-01 and before 2024-07-01" in error.message
        # an agent that says "before" where the user said "to" never gets an answer
        error = ask(f"{OF_BRAND} {dates}?", period(dates), values=(FROM, BEFORE)).error
        assert error is not None and error.context["code"] == "AGENT_OUTPUT"

    def test_a_window_relative_to_now_is_still_unsupported(self) -> None:
        now = {"window_type": "YTD", "words": "this year", "confidence": 1.0}
        error = ask(f"{OF_BRAND} this year?", now).error
        assert error is not None and error.kind is ToolErrorKind.UNSUPPORTED


class TestWithDates:
    @pytest.mark.parametrize("before", ["", "in the period "])
    def test_the_dates_are_filters(self, before: str) -> None:
        dates = "from 2024-04-01 and before 2024-07-01"
        time = period(f"{before}{dates}")
        result = ask(f"{OF_BRAND} {before}{dates}?", time, values=(FROM, BEFORE))
        assert rows(result) == ORDERED
        assert result.data["unused_words"] == []

    def test_the_word_period_is_used_only_by_dates(self) -> None:
        """If the model does not report the period, the word is left over."""
        silent = {"confidence": 0.0}
        error = ask(f"{OF_BRAND} in the period?", silent).error
        assert error is not None and error.kind is ToolErrorKind.NEEDS_CLARIFICATION


@pytest.mark.parametrize(
    ("filters", "dated"),
    [
        ([("d", ">=", "2024-04-01"), ("d", "<", "2024-07-01")], True),
        ([("d", ">", "2024-04-01 00:00:00"), ("d", "<=", "2024-07-01 00:00:00")], True),
        ([("d", "=", "2024-04-01")], True),
        ([("d", ">=", "2024-04-01"), ("e", "<", "2024-07-01")], False),
        ([("d", ">=", "2024-04-01")], False),
        ([("d", "!=", "2024-04-01")], False),
        ([("n", ">=", 5), ("n", "<", 9)], False),
        ([], False),
    ],
)
def test_which_filters_are_a_period(filters: Any, dated: bool) -> None:
    found = [Filter(ref, op, str(value), value) for ref, op, value in filters]
    words = " and ".join(f.words for f in found) or "the period"
    assert is_dated(words, found) is dated
    assert (undated_period(period(words), found) is None) is dated
    assert not is_dated("in the period", found)  # the dates stand elsewhere
    assert undated_period({"window_type": None}, found) is None


async def test_a_user_is_asked_for_the_dates_and_the_question_goes_on() -> None:
    dates = "from 2024-04-01 and before 2024-07-01"

    def entity(prompt: str) -> dict[str, Any]:
        values = (FROM, BEFORE) if dates in prompt else ()
        return ideal.read(ideal.BRAND, SUM, values=values)

    def temporal(prompt: str) -> dict[str, Any]:
        return period(dates if dates in prompt else "in the period")

    source: Any = sem_runtime._Source(fixtures.build("base"))
    with session(Script(entity=entity, temporal=temporal), source) as s:
        asked = await s.ask(f"{OF_BRAND} in the period?")
        assert (asked["type"], asked["missing"]) == ("missing", ["period"])
        shown = await s.answer(action="explain", text=dates)
        assert shown["question"] == f"{OF_BRAND} {dates}?"
        first = shown["options"][0]
        assert "ordered at ≥ " in first["description"]
        end = await s.answer(
            action="select",
            option_set_version=shown["option_set_version"],
            candidate_id=first["candidate_id"],
        )
    assert {tuple(map(str, r)) for r in end.final_result.rows} == ORDERED
