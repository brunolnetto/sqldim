"""The words behind a relation decide which routes are compared (D65, D66).

The questions are those of the NL corpus, over the hand-written shop.  The
language model is scripted: a test says what it read, and the rest is what
production runs.  The answers come from the oracle.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    ToolCallRequest,
    ToolCallResult,
    ToolErrorKind,
)
from sqldim.core.query.dgm.runtime import relation_problems
from tests.dgm_ab import corpus, fixtures, sem_runtime
from tests.dgm_ab.test_nl_audit import session
from tests.query._nl_pipeline_fixtures import Script
from tests.supervisor.test_query_tool import context, script

CASE = {c.id: c for c in corpus.load("NL")}
ALIAS = {
    "Date": "t_date",
    "Product": "t_product",
    "Carrier": "t_carrier",
    "OrderLine": "t_order_line",
    "ReturnLine": "t_return_line",
    "ShipmentLine": "t_shipment_line",
}


def ref(name: str) -> dict[str, str]:
    type_, _, prop = name.partition(".")
    return {"alias": ALIAS[type_], "prop": prop}


def read(
    key: str,
    measure: str,
    terms: dict[str, str],
    *relations: tuple[str, str],
    fn: tuple[str, str] = ("SUM", "total"),
) -> dict[str, Any]:
    """What the entity agent makes of a question: *relations* are the words, and
    the labels that they could mean."""
    return {
        "resolved": [ref(key)],
        "values": [],
        "unresolved": [],
        "node_aliases": {},
        "prop_terms": {w: ".".join(ref(p).values()) for w, p in terms.items()},
        "functions": [{"fn": fn[0], "words": fn[1], **ref(measure)}],
        "relations": [{"words": w, "labels": ls.split()} for w, ls in relations],
    }


def ask(utterance: str, reading: dict[str, Any]) -> ToolCallResult:
    return request_of(utterance, script(entity=reading))


def request_of(utterance: str, agents: Script) -> ToolCallResult:
    """``dgm_query`` over the shop, with *agents* for its language model."""
    source = sem_runtime._Source(fixtures.build("base"))
    tool = ContractQueryTool(agents.model)
    request = ToolCallRequest(
        call_id="q",
        tool_name="dgm_query",
        arguments={"dataset": "shop", "utterance": utterance},
        depends_on=[],
        budget_fraction=1.0,
        datasets=["shop"],
        idempotency_key="k",
    )
    ctx = context(source, grants={"shop": {Action.READ}})
    return asyncio.run(execute_tool(request, {"dgm_query": tool}, ctx))


def rows(result: ToolCallResult) -> set[tuple[str, ...]]:
    assert result.error is None, result.error
    return {tuple(map(str, r.values())) for r in result.data["rows"]}


def expected(case: str, reading: str | None = None) -> set[tuple[str, ...]]:
    c: Any = CASE[case]
    of = c.expected
    if reading:
        of = next(r.result for r in c.input.readings if r.id == reading)
    return {tuple(map(str, r)) for r in of.rows}


BRAND = read("Product.brand", "OrderLine.revenue", {})
UNITS = {"units": "ShipmentLine.quantity"}


def handled(*relations: tuple[str, str]) -> dict[str, Any]:
    terms = UNITS | {"carrier": "Carrier.name"}
    measure = "ShipmentLine.quantity"
    return read(
        "Carrier.name", measure, terms, *relations, fn=("SUM", "how many units")
    )


class TestTheWordsDecide:
    def test_a_route_that_nothing_names_is_not_compared(self) -> None:
        """AB-NL-021: the question mentions no return."""
        result = ask(CASE["AB-NL-021"].input.utterance, BRAND)
        assert rows(result) == expected("AB-NL-021")
        others = result.data["readings"]
        assert (others["total"], others["agree"]) == (1, None)
        (aside,) = others["set_aside"]
        assert "through OrderLine returned_as ReturnLine" in aside
        assert "it goes through ReturnLine, which the question does not name" in aside
        assert (
            "Not compared, because your words do not state it"
            in (result.data["explanation"])
        )

    @pytest.mark.parametrize(
        "stated",
        [[], [("handle", "carries reports")], [("handle", "carries")]],
        ids=["no meaning", "both", "one"],
    )
    def test_both_routes_are_compared_if_the_words_allow_both(
        self, stated: list[tuple[str, str]]
    ) -> None:
        """AB-NL-010, also when the agent does not say what the verb means, or
        gives only one of its two meanings (D68)."""
        result = ask(CASE["AB-NL-010"].input.utterance, handled(*stated))
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.NEEDS_CLARIFICATION
        said = result.error.context
        assert (said["reason"], said["about"]) == ("ANSWERS_DIFFER", "relation")
        assert len(said["options"]) == 2

    @pytest.mark.parametrize(
        ("verb", "label", "reading"),
        [("carry", "carries", "carried"), ("scan", "reports", "scanned")],
    )
    def test_a_stated_relation_is_the_one_used(
        self, verb: str, label: str, reading: str
    ) -> None:
        """The longer route too, if the words are about it."""
        result = ask(f"How many units did each carrier {verb}?", handled((verb, label)))
        assert rows(result) == expected("AB-NL-010", reading)
        (aside,) = result.data["readings"]["set_aside"]
        assert f"it does not use the relation in {verb!r}" in aside
        assert result.data["unused_words"] == []

    @pytest.mark.parametrize("guess", ["returned_in", "ordered_in", "classified_in"])
    def test_a_word_of_the_grammar_states_no_relation(self, guess: str) -> None:
        """ "Of" picks no route, and refuses no question (#353)."""
        reading = read("Product.brand", "OrderLine.revenue", {}, ("of", guess))
        result = ask(CASE["AB-NL-021"].input.utterance, reading)
        assert rows(result) == expected("AB-NL-021")
        assert result.data["readings"]["set_aside"]

    def test_any_word_left_over_keeps_every_route(self) -> None:
        result = ask("What was the total returned revenue of each brand?", BRAND)
        assert result.error is not None
        assert result.error.context["reason"] == "ANSWERS_DIFFER"


MONTH = "What was the total revenue by month, going by the date on the order?"


def by_month(*relations: tuple[str, str]) -> dict[str, Any]:
    return read("Date.month", "OrderLine.revenue", {}, *relations)


class TestAWordLeftOver:
    """It does not take back a relation that the words state (#319, D66)."""

    @pytest.mark.parametrize("before", ["", "going by "])
    def test_only_the_dates_of_the_order_are_compared(self, before: str) -> None:
        """AB-NL-013, whether or not the agent quotes the whole phrase."""
        stated = (f"{before}the date on the order", "ordered_on promised_on")
        result = ask(MONTH, by_month(stated))
        assert result.error is not None
        said = result.error.context
        assert (said["reason"], said["about"]) == ("ANSWERS_DIFFER", "relation")
        routes = {o["description"].rpartition(" through ")[2] for o in said["options"]}
        assert routes == {"Date ordered_on OrderLine", "Date promised_on OrderLine"}

    def test_it_is_told_with_the_routes_set_aside(self) -> None:
        result = ask(MONTH, by_month(("the date on the order", "ordered_on")))
        assert rows(result) == expected("AB-NL-013", "ordered")
        assert result.data["unused_words"] == ["going"]
        aside = result.data["readings"]["set_aside"]
        assert len(aside) == 3
        assert all("does not use the relation in 'the date" in a for a in aside)

    @pytest.mark.parametrize("term", ["order", "Orders", "order lines"])
    def test_the_name_of_a_record_does_not_state_a_relation(self, term: str) -> None:
        """The agent leaves the other date out, and "order" is a record (#351)."""
        reading = by_month(("going by the date on the order", "ordered_on"))
        result = ask(MONTH, reading | {"node_aliases": {term: "t_order_line"}})
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.NEEDS_CLARIFICATION
        said = " ".join(o["description"] for o in result.error.context["options"])
        assert "ordered_on" in said and "promised_on" in said

    def test_a_word_of_the_grammar_does_not_pick_the_date(self) -> None:
        result = ask(MONTH, by_month(("by", "ordered_on")))
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.NEEDS_CLARIFICATION

    def test_the_verb_states_it_beside_the_record(self) -> None:
        text = "What was the total revenue of the orders by month it was ordered?"
        reading = by_month(("ordered", "ordered_on"))
        result = ask(text, reading | {"node_aliases": {"orders": "t_order_line"}})
        assert rows(result) == expected("AB-NL-013", "ordered")

    def test_it_brings_back_a_type_that_no_word_names(self) -> None:
        """No relation is stated: "going" could be about a shipment."""
        result = ask(MONTH, by_month())
        assert result.error is not None
        assert len(result.error.context["options"]) == 4


class TestARecordOfAnother:
    """ "The date on the order" is no date of a shipment (#364, D74)."""

    ORDER = {"node_aliases": {"orders": ALIAS["OrderLine"]}}

    @staticmethod
    def routes(text: str, reading: dict[str, Any]) -> set[str]:
        error = ask(text, reading).error
        assert error is not None
        assert error.kind is ToolErrorKind.NEEDS_CLARIFICATION
        options = error.context["options"]
        return {o["description"].rpartition(" through ")[2] for o in options}

    @pytest.mark.parametrize(
        "relations", [(), (("by", "ordered_on"),)], ids=["none", "a guess"]
    )
    @pytest.mark.parametrize("phrase", ["date on the order", "dates of orders"])
    def test_a_detour_is_not_compared(
        self, phrase: str, relations: tuple[tuple[str, str], ...]
    ) -> None:
        """AB-NL-013: "going" is left over, and both dates of the order remain."""
        text = f"What was the total revenue by month, going by the {phrase}?"
        assert self.routes(text, by_month(*relations) | self.ORDER) == {
            "Date ordered_on OrderLine",
            "Date promised_on OrderLine",
        }

    def test_without_the_phrase_every_route_is_compared(self) -> None:
        text = "What was the total revenue of the orders by month, going by the date?"
        assert len(self.routes(text, by_month() | self.ORDER)) == 4

    def test_the_verb_is_still_open(self) -> None:
        """AB-NL-010 joins no two records: who handled it stays a question."""
        text = CASE["AB-NL-010"].input.utterance
        reading = handled() | {"node_aliases": {"carrier": ALIAS["Carrier"]}}
        assert len(self.routes(text, reading)) == 2


class TestAMeasureOfSeveralFacts:
    """An order line, a return and a parcel have a quantity each (#355)."""

    @staticmethod
    def ask(text: str, fact: str, key: str = "Product.name") -> ToolCallResult:
        reading = read(key, f"{fact}.quantity", {}, fn=("SUM", "total"))
        records = {"orders": ALIAS["OrderLine"]} if "orders" in text else {}
        return ask(text, reading | {"node_aliases": records})

    @pytest.mark.parametrize("fact", ["OrderLine", "ReturnLine"])
    def test_it_is_asked_whichever_the_agent_takes(self, fact: str) -> None:
        """AB-NL-014."""
        error = self.ask(CASE["AB-NL-014"].input.utterance, fact).error
        assert error is not None and error.context["unresolved"] == ["quantity"]

    @pytest.mark.parametrize(
        ("text", "fact"),
        [
            ("What was the total quantity returned by product?", "ReturnLine"),
            ("What was the total quantity ordered by product?", "OrderLine"),
            ("What was the total quantity of the orders by product?", "OrderLine"),
        ],
    )
    def test_a_word_that_names_the_fact_is_enough(self, text: str, fact: str) -> None:
        assert rows(self.ask(text, fact))

    def test_the_wrong_fact_is_not_taken_for_the_one_named(self) -> None:
        text = "What was the total quantity returned by product?"
        assert self.ask(text, "OrderLine").error is not None

    def test_a_measure_of_one_fact_is_not_asked(self) -> None:
        assert rows(ask(CASE["AB-NL-021"].input.utterance, BRAND))

    def test_a_fact_far_from_the_grouping_does_not_count(self) -> None:
        """Only a parcel is carried: the others need words for their route (D65)."""
        text = "What was the total quantity that each carrier carried?"
        reading = read(
            "Carrier.name", "ShipmentLine.quantity", {}, ("carried", "carries")
        )
        assert rows(ask(text, reading))


class TestRefusal:
    def test_one_question_does_not_relate_facts_that_nothing_relates(self) -> None:
        """AB-NL-024 (#337): a real model asks it as one question, not as two."""
        carries = read(
            "Carrier.name", "ShipmentLine.quantity", {}, ("carry", "carries"),
            ("report", "reports"), fn=("SUM", "how many units"),
        )  # fmt: skip
        scans = {"fn": "COUNT", "words": "how many scans", "alias": "t_delivery_event"}
        carries["functions"].append(scans)
        result = ask(CASE["AB-NL-024"].input.utterance, carries)
        assert result.data is None and result.error is not None
        assert (
            "DeliveryEvent and ShipmentLine are joined through Carrier, which is not "
            "declared Conformed for them" in result.error.message
        )
        assert result.error.context["cause"] == "REJECTED"

    def test_a_relation_between_other_records_is_not_replaced(self) -> None:
        reading = read("Product.brand", "OrderLine.revenue", {}, ("scanned", "reports"))
        result = ask("total revenue of each scanned brand", reading)
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.UNSUPPORTED
        assert "uses the relations in 'scanned'" in result.error.message

    @pytest.mark.parametrize(
        ("labels", "words", "problem"),
        [
            (["carries"], "handled", None),
            (["carries", "paid"], "handled", "paid is not a declared relation"),
            (["carries"], "scanned", "'scanned' does not occur"),
            (["carries"], "units", "'units' states ships and no other"),
        ],
    )
    def test_the_words_and_the_labels_are_checked(
        self, labels: list[str], words: str, problem: str | None
    ) -> None:
        known, terms = {"carries", "ships"}, {"unit": "ships"}
        found = relation_problems("units handled", [(labels, words)], known, terms)
        assert not found if problem is None else problem in found[0]

    def test_a_declared_word_has_the_meaning_that_was_declared(self) -> None:
        result = ask(
            "How many units did each carrier scan?", handled(("scan", "carries"))
        )
        assert result.error is not None and result.data is None
        assert result.error.context["code"] == "AGENT_OUTPUT"

    @pytest.mark.parametrize("stated", [("handle", "paid"), ("moved", "carries")])
    def test_an_agent_that_invents_a_relation_fails(self, stated: Any) -> None:
        result = ask(CASE["AB-NL-010"].input.utterance, handled(stated))
        assert result.error is not None and result.data is None
        assert result.error.context["code"] == "AGENT_OUTPUT"


class TestWithAUser:
    async def test_every_route_is_listed_and_the_supported_ones_first(self) -> None:
        source: Any = sem_runtime._Source(fixtures.build("base"))
        with session(Script(entity=BRAND), source) as s:
            shown = await s.ask("total revenue by brand")
        through = [
            o["description"].partition("; through ")[2] for o in shown["options"]
        ]
        assert through[0] == "Product ordered_in OrderLine"
        assert len(through) == 2 and "returned_as" in through[1]
