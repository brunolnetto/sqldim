"""The function a question states, the default total and the unused words (#216).

Gaps G2 and G3 of ``docs/reference/nl-interpretation-audit.md``, D58.  The
language model is scripted; the rest is what production runs.
"""

from __future__ import annotations

from typing import Any

import pytest

from sqldim.core.query.dgm.nl.pipeline._schemas import EntityResolutionResult
from sqldim.core.query.dgm.nl.pipeline._words import unused_words
from sqldim.core.query.dgm.nl.supervisor._types import ToolErrorKind
from sqldim.core.query.dgm.runtime import AGG_TERMS, function_problems
from tests.dgm_ab.test_nl_audit import (
    BY_REGION,
    TWO_PRICES,
    OneRoute,
    aggregate,
    answer,
    answered,
    entity,
    mention,
    question_back,
    region,
    session,
    taken,
)
from tests.query._nl_pipeline_fixtures import Script


def stating(*functions: dict[str, Any], **changes: Any) -> dict[str, Any]:
    return BY_REGION | {"functions": list(functions)} | changes


PRICE = entity("Sale.unit_price", "Customer.region")


class TestStatedFunction:
    @pytest.mark.parametrize(
        ("words", "fn"),
        [("average", "AVG"), ("total", "SUM"), ("lowest", "MIN"), ("highest", "MAX")],
    )
    async def test_only_the_stated_function_is_offered(
        self, words: str, fn: str
    ) -> None:
        with session(Script(entity=stating(mention(fn, words)))) as s:
            shown = await s.ask(f"{words} revenue by region")
        first = {o["description"].split(" ")[0].lower() for o in shown["options"]}
        assert first == {words}
        assert shown["total"] == 2  # one for each route

    def test_two_functions_of_one_measure_are_both_computed(self) -> None:
        reading = stating(mention("SUM", "total"), mention("AVG", "average"))
        data = answered("total and average revenue by region", reading)
        assert sorted(aggregate(data)) == ["AVG", "SUM"]

    def test_records_are_counted_with_the_measure(self) -> None:
        reading = stating(mention("COUNT", "number of", None), mention("AVG", "mean"))
        data = answered("number of sales and mean revenue by region", reading)
        assert sorted(aggregate(data)) == ["AVG", "COUNT"]

    def test_records_are_counted_alone(self) -> None:
        reading = entity("Customer.region", sales="t_sale")
        reading["functions"] = [mention("COUNT", "how many", None)]
        data = answered("how many sales by region", reading)
        assert aggregate(data) == ["COUNT"]
        assert data["readings"]["total"] == 1  # customers are never counted

    def test_a_property_named_only_by_its_function_is_measured(self) -> None:
        reading = entity("Customer.region") | {"functions": [mention("MAX", "highest")]}
        assert aggregate(answered("highest revenue by region", reading)) == ["MAX"]


class TestRefusal:
    def test_an_invalid_function_is_refused_with_its_rule(self) -> None:
        """G3: no other function answers in its place."""
        reading = PRICE | {"functions": [mention("SUM", "total", "unit_price")]}
        result = answer("total unit price by region", reading)
        assert result.error is not None and result.data is None
        assert "SUM of Sale.unit_price breaks a rule" in result.error.message
        assert "NON_ADDITIVE" in result.error.message

    def test_a_valid_function_that_is_not_offered_is_unsupported(self) -> None:
        reading = PRICE | {"functions": [mention("AVG", "average", "unit_price")]}
        result = answer("average unit price by region", reading)
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.UNSUPPORTED
        assert "not offered" in result.error.message

    @pytest.mark.parametrize(
        ("utterance", "functions"),
        [
            ("average revenue by region", []),  # left out
            ("average revenue by region", [mention("SUM", "average")]),
            ("revenue by region", [mention("AVG", "average")]),  # invented
        ],
    )
    def test_the_agent_may_not_change_the_function(
        self, utterance: str, functions: list[Any]
    ) -> None:
        script = Script(entity=stating(*functions))
        result = answer(utterance, script.entity)  # type: ignore[arg-type]
        assert result.error is not None and result.data is None

    def test_a_ranking_word_is_asked_back(self) -> None:
        reading = BY_REGION | {"unresolved": ["highest"]}
        result = answer("region with the highest revenue", reading)
        assert result.error is not None
        assert "highest" in result.error.message


class TestDefault:
    def test_an_additive_measure_is_summed_and_this_is_said(self) -> None:
        data = answered("revenue by region", BY_REGION)
        assert aggregate(data) == ["SUM"]
        assert data["assumed"] == ["total Sale revenue"]
        assert "Assumed the total Sale revenue" in data["explanation"]
        assert data["readings"]["total"] == 1

    def test_a_price_has_no_default(self) -> None:
        asked = question_back("unit price by region", PRICE, OneRoute(sales=TWO_PRICES))
        assert (asked["reason"], asked["about"]) == ("ANSWERS_DIFFER", "function")
        texts = [o["description"] for o in asked["options"]]
        assert [t.split(" ")[0] for t in sorted(texts)] == ["Highest", "Lowest"]

    def test_nothing_is_assumed_when_the_function_is_stated(self) -> None:
        reading = stating(mention("SUM", "total"))
        data = answered("total revenue by region", reading)
        assert data["assumed"] == [] and "Assumed" not in data["explanation"]

    async def test_a_user_still_sees_every_function(self) -> None:
        with session(Script(entity=BY_REGION)) as s:
            shown = await s.ask("revenue by region")
        assert shown["total"] == 8


class TestUnusedWords:
    def test_they_are_disclosed_without_a_user(self) -> None:
        data = answered("revenue by region in 2024, top 1 only", BY_REGION)
        assert data["unused_words"] == ["2024", "top", "1", "only"]
        assert "changed nothing in the query: '2024', 'top'" in data["explanation"]
        assert "Total" in taken(data)

    async def test_they_are_shown_to_a_user(self) -> None:
        with session(Script(entity=BY_REGION)) as s:
            shown = await s.ask("weekly revenue by region")
        assert shown["unused_words"] == ["weekly"]

    @pytest.mark.parametrize(
        ("utterance", "changes", "unused"),
        [
            ("Show me the revenue for each region", {}, []),
            ("revenue by customer region", {}, []),
            ("turnover by region", {}, ["turnover"]),
            ("turnover by region", {"prop_terms": {"turnover": "t_sale.revenue"}}, []),
            ("revenue in North", {"values": [region("North")]}, []),
            ("revenue not in North", {"values": [region("North")]}, ["not"]),
            ("revenue not in North", {"values": [region("North", "!=")]}, []),
            ("revenue in the North's area", {"values": [region("North")]}, ["area"]),
        ],
    )
    def test_what_counts_as_used(
        self, utterance: str, changes: dict[str, Any], unused: list[str]
    ) -> None:
        said = EntityResolutionResult.model_validate(BY_REGION | changes)
        shown = ["Total Sale revenue for each Customer region; no filter; through "
                 "Customer placed Sale"]  # fmt: skip
        assert unused_words(utterance, said, shown) == unused

    def test_the_filter_text_does_not_hide_a_word(self) -> None:
        said = EntityResolutionResult.model_validate(BY_REGION)
        shown = ["Total Sale revenue; no filter; through Customer placed Sale"]
        assert unused_words("revenue without filter", said, shown) == [
            "without",
            "filter",
        ]


@pytest.mark.parametrize(
    ("utterance", "functions", "quoted", "problem"),
    [
        ("Total revenue", [("SUM", "total")], [], None),
        ("NUMBER  OF sales", [("COUNT", "number of")], [], None),
        ("order total by region", [], ["order total"], None),
        ("receita média", [("AVG", "média")], [], None),  # not in the list: trusted
        ("subtotal by region", [], [], None),  # inside a longer word
        ("revenue", [("SUM", "total")], [], "does not occur"),
        ("mean revenue", [("SUM", "mean")], [], "'mean' alone states AVG, not SUM"),
        ("mean revenue", [], [], "was not used"),
        ("How many units each", [("SUM", "units")], [], None),  # #340
        ("number of units", [("SUM", "units")], [], None),
        ("total freight", [("SUM", "freight")], [], None),
        ("total freight", [("AVG", "freight")], [], "'total' is in the utterance"),
        ("how many big units", [("SUM", "units")], [], "was not used"),
        ("how many prices", [("AVG", "prices")], [], "was not used"),
    ],
)
def test_the_words_state_the_function(
    utterance: str, functions: list[Any], quoted: list[str], problem: str | None
) -> None:
    found = function_problems(utterance, functions, quoted, AGG_TERMS)
    assert not found if problem is None else problem in found[0]
