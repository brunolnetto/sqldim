"""The comparison that the user's words state for a value (§11.3, D69)."""

from __future__ import annotations

from typing import Any

import pytest

from sqldim.core.query.dgm.model import PropType
from sqldim.core.query.dgm.runtime._comparisons import (
    comparison_problem,
    stated_operators,
)

INTEGER, REAL, STRING = PropType("Integer"), PropType("Real"), PropType("String")
DATE, TIMESTAMP = PropType("Date"), PropType("Timestamp")
STATUS = PropType.enum("IN_TRANSIT", "LOST")
SPAN = "revenue from 2024-04-01 to 2024-07-01"
OPS = ("=", "!=", "<", "<=", ">", ">=")


def allowed(type_: PropType, words: str, utterance: str, quoted: str = "") -> str:
    """The operators that are accepted for the value, in order."""
    return " ".join(
        op for op in OPS if not comparison_problem(type_, op, words, quoted, utterance)
    )


@pytest.mark.parametrize(
    ("type_", "words", "utterance", "ops"),
    [
        (TIMESTAMP, "2024-07-01", SPAN, "<="),  # the case of #328
        (TIMESTAMP, "2024-04-01", SPAN, "= >="),
        (DATE, "2024-07-01", "revenue before 2024-07-01", "<"),
        (DATE, "2024-07-01", "revenue before the 2024-07-01", "<"),
        (DATE, "2024-07-01", "from 2024-04-01 and before 2024-07-01", "<"),
        (DATE, "2024-07-01", "revenue up to 2024-07-01", "<="),
        (DATE, "2024-07-01", "revenue since 2024-07-01", ">="),
        (DATE, "2024-07-01", "nothing after 2024-07-01", ">"),
        (DATE, "2024-07-01", "not after 2024-07-01", "<="),
        (DATE, "2024-07-01", "from 2024-07-01 onwards", ">="),
        (REAL, "1000", "parcels that cost more than 1000", ">"),
        (REAL, "1,000", "Parcels OVER 1,000 dollars", ">"),
        (REAL, "1000", "parcels with cost >= 1000", ">="),
        (REAL, "1000", "no more than 1000", "<="),
        (INTEGER, "5", "orders of 5 or more", ">="),
        (INTEGER, "5", "orders of 5 units or less", "<="),
        (INTEGER, "5", "5 or more than 7", "="),  # "or more" is of the 7
        (INTEGER, "5", "between 5 and 10 units", ">="),
        (INTEGER, "10", "between 5 and 10 units", "<="),
        (INTEGER, "10", "between 5 units and 10 units", "<="),
        (INTEGER, "5", "less than 10 and more than 5", ">"),
        (INTEGER, "5", "orders of 5 units", "="),
        (INTEGER, "5", "exactly 5 units", "="),
        (STRING, "Lyon", "customers in Lyon", "="),
        (STRING, "Lyon", "customers from Lyon", "= >="),
        (STRING, "Lyon", "parcels sent to Lyon", "= <="),
        (STRING, "Lyon", "customers not in Lyon", "!="),
        (STRING, "Lyon", "everyone except Lyon", "!="),
        (STATUS, "lost", "lost parcels", "="),
        (STATUS, "lost", "parcels other than lost", "!="),
    ],
)
def test_the_words_beside_a_value_state_its_comparison(
    type_: PropType, words: str, utterance: str, ops: str
) -> None:
    assert allowed(type_, words, utterance) == ops


@pytest.mark.parametrize(
    ("words", "quoted", "utterance", "ops"),
    [
        ("10", "above", "orders above the size of ten, 10", ">"),
        ("10", "cost more than", "cost more than about 10", ">"),
        # words that are not on the list are trusted, as those of a function are
        ("10", "acima de", "pedidos acima de 10", "= != < <= > >="),
        ("10", "beyond", "orders of 10", ""),  # not in the question
        # what stands beside the value is stronger than what is quoted
        ("5", "less than", "less than 10 and more than 5", ">"),
        ("5", "not before", "not before about 5", ">="),
    ],
)
def test_the_quoted_words_count_if_none_beside_the_value_does(
    words: str, quoted: str, utterance: str, ops: str
) -> None:
    assert allowed(INTEGER, words, utterance, quoted) == ops


def test_one_of_several_places_is_enough() -> None:
    twice = "orders of 5 units, but over 5 in Lyon"
    assert allowed(INTEGER, "5", twice) == "= >"


@pytest.mark.parametrize(
    ("phrase", "ops"),
    [
        ("more than", {">"}),
        ("and before", {"<"}),
        ("not less than", {">="}),
        ("before after", set()),  # they contradict each other
        ("revenue", None),
        ("", None),
    ],
)
def test_what_a_phrase_states(phrase: str, ops: Any) -> None:
    assert stated_operators(phrase) == ops


@pytest.mark.parametrize(
    ("op", "quoted", "utterance"),
    [
        ("<", "", SPAN),
        ("<", "to", "revenue to, say, 2024-07-01"),
        (">", "", "revenue 2024-07-01"),
    ],
)
def test_the_reason_does_not_name_the_operator_that_fits(
    op: str, quoted: str, utterance: str
) -> None:
    reason = comparison_problem(TIMESTAMP, op, "2024-07-01", quoted, utterance)
    assert reason is not None
    assert not any(sign in reason.replace(op, "", 1) for sign in "<>=")
