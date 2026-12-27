"""The interpretation contract as data (issue #215, AB-13.2).

``EXAMPLES`` are questions over the reference model with their readings.  The
expected outcome is never written: :func:`~tests.dgm_ab.schema.expected_kind`
computes it.  ``FIELDS`` maps each field of the contract to the type that holds
it today.  The page ``docs/reference/nl-interpretation-contract.md`` shows both;
regenerate it with::

    PYTHONPATH=. python -m tests.dgm_ab.interpretation --write
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from importlib import import_module
from typing import Any

from tests.dgm_ab import evidence
from tests.dgm_ab.page import _table
from tests.dgm_ab.schema import Column, Reading, Successful, expected_kind

DOC = evidence.ROOT / "docs" / "reference" / "nl-interpretation-contract.md"
_BLOCK = re.compile(
    r"(?<=<!-- BEGIN GENERATED: tests/dgm_ab/interpretation\.py )(\w+) -->\n"
    r"(.*?)(?=<!-- END GENERATED -->)",
    re.S,
)

# --------------------------------------------------------------------------
# Examples
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Example:
    """*uses* are the types and edge types of the reference model it reads."""

    about: str
    words: str
    uses: str
    readings: tuple[Reading, ...]
    ask: str = ""
    context: str = ""

    @property
    def outcome(self) -> str:
        return expected_kind(self.readings)


def _answer(value: int) -> Successful:
    """Answers are invented; only whether two are equal matters here."""
    column = Column(name="v", type="integer")
    return Successful(kind="successful", columns=(column,), rows=((value,),))


def _reading(id: str, query: str, because: str, **state: Any) -> Reading:
    if isinstance(state.get("result"), int):
        state["result"] = _answer(state["result"])
    return Reading(id=id, query=query, because=because, **state)


_R = _reading
_TOTAL, _MEAN = "total revenue by region", "average revenue by region"

SUM_DEFAULT = "the total, for an ADDITIVE measure with no stated function"
"""The one default that fills an unstated part (D58)."""

EXAMPLES = (
    Example(
        "measure",
        "average revenue by region",
        "Customer OrderLine placed",
        (_R("average", _MEAN, "“average” states the function", result=1),),
    ),
    Example(
        "measure",
        "revenue by region",
        "Customer OrderLine placed",
        (
            _R("total", _TOTAL, "no function is stated, and revenue is ADDITIVE",
               assumptions=(SUM_DEFAULT,), result=1),
        ),
    ),
    Example(
        "measure",
        "unit price by product",
        "Product OrderLine ordered_in",
        (
            _R("average", "average unit price by product",
               "no function is stated, and a price has no default", result=1),
            _R("lowest", "lowest unit price by product",
               "no function is stated, and a price has no default", result=3),
            _R("highest", "highest unit price by product",
               "no function is stated, and a price has no default", result=2),
        ),
        ask="The average, the lowest or the highest price?",
    ),
    Example(
        "measure",
        "total unit price by product",
        "Product OrderLine ordered_in",
        (
            _R("sum", "SUM(unit_price) by product", "“total” states a sum",
               violates="AD3"),
        ),
        ask="",
    ),
    Example(
        "grain",
        "average order value",
        "OrderLine",
        (
            _R("per-line", "average revenue of a line", "a line is an order row",
               result=1),
            _R("per-order", "average of the total of each `order_number`",
               "an order has several lines", result=2),
        ),
        ask="The average for each order, or for each line?",
    ),
    Example(
        "path",
        "total parcels by warehouse in Brazil",
        "Warehouse ShipmentLine ships",
        (
            _R("ships", "total parcels of each warehouse, country = Brazil",
               "“in Brazil” is where the warehouse is", result=1),
        ),
    ),
    Example(
        "path",
        "products by warehouse",
        "Product Warehouse InventorySnapshot ShipmentLine stocks ships",
        (
            _R("in-stock", "products with stock in each warehouse",
               "a warehouse stocks products", result=1),
            _R("shipped", "products in the parcels each warehouse shipped",
               "a warehouse ships products", result=2),
        ),
        ask="Products in stock there, or shipped from there?",
    ),
    Example(
        "path",
        "customers by region who ordered",
        "Customer OrderLine placed",
        (
            _R("by-order", "customers with an order, by region",
               "“who ordered” is `placed`", result=1),
            _R("by-line", "customers with an order line, by region",
               "an order is known by its lines", result=1),
        ),
    ),
    Example(
        "time",
        "total revenue of last quarter",
        "OrderLine Date ordered_on shipped_on",
        (
            _R("calendar", "total revenue, `ordered_on` in the last full quarter",
               "a calendar quarter", result=1),
            _R("rolling", "total revenue, `ordered_on` in the last 90 days",
               "“last” can be counted back from today", result=2),
        ),
        ask="The last calendar quarter, or the last 90 days?",
    ),
    Example(
        "time",
        "total revenue in the period",
        "OrderLine Date ordered_on",
        (
            _R("period", "total revenue, `ordered_on` in a period",
               "“the period” names no dates", missing=("period",)),
        ),
        ask="Which period?",
    ),
    Example(
        "composition",
        "total ordered and returned quantity by month",
        "OrderLine ReturnLine Date ordered_on returned_on",
        (
            _R("drill-across", "both totals by month, each over its own date",
               "“and” puts two measures side by side", result=1),
        ),
    ),
    Example(
        "composition",
        "total parcels and number of scans by carrier",
        "Carrier ShipmentLine DeliveryEvent carries reports",
        (
            _R("drill-across", "both counts by carrier",
               "“and” puts two measures side by side", violates="DA2"),
        ),
    ),
    Example(
        "context",
        "and in the South?",
        "Customer OrderLine placed",
        (
            _R("same-question", "total revenue, region = South",
               "“and” continues the question before", result=1),
        ),
        context="total revenue in the North",
    ),
    Example(
        "context",
        "and in the South?",
        "Customer OrderLine placed",
        (
            _R("nothing-before", "a measure, region = South",
               "“South” is a region", missing=("measure",)),
        ),
        ask="What do you want to know about the South?",
    ),
    Example(
        "mixed",
        "total revenue of recent customers",
        "Customer OrderLine placed",
        (
            _R("current", "total revenue of the customers in their current version",
               "“recent” can mean the current record", result=1),
            _R("since", "total revenue of customers whose first order is recent",
               "“recent” can mean new", missing=("since when",)),
        ),
        ask="Customers as they are now, or new customers? If new, since when?",
    ),
    Example(
        "none",
        "churn propensity by region",
        "Customer",
        (),
        ask="What does “churn propensity” mean here?",
    ),
)  # fmt: skip


def examples() -> list[str]:
    rows = []
    for e in EXAMPLES:
        words = f"“{e.words}”" + (f"<br>after “{e.context}”" if e.context else "")
        said = [f"{r.query}{_state(r)}" for r in e.readings] or ["none"]
        rows.append((e.about, words, "<br>".join(said), f"`{e.outcome}`", e.ask))
    head = ("About", "Question", "Readings", "Outcome", "What to ask")
    return _table(head, rows)


def _state(r: Reading) -> str:
    if r.violates:
        return f" (breaks {r.violates})"
    if r.assumptions:
        return " (by default)"
    return f" (lacks: {', '.join(r.missing)})" if r.missing else ""


# --------------------------------------------------------------------------
# Mapping
# --------------------------------------------------------------------------

_NL = "sqldim.core.query.dgm.nl."
_PIPE, _SUP = _NL + "pipeline._schemas:", _NL + "supervisor._schemas:"
_RUN = "sqldim.core.query.dgm.runtime."

#: field of the contract, where it is today, state, what is missing (gap)
FIELDS: tuple[tuple[str, tuple[str, ...], str, str], ...] = (
    ("the question", (_PIPE + "NLInterfaceState.utterance",
     _PIPE + "NLInterfaceState.utterance_version"), "reuse", ""),
    ("the context", (_NL + "supervisor._types:ToolContext.user_text",), "partial",
     "the graph sees the question and the meaning of its terms, not the "
     "questions before it"),
    ("`query`", (_PIPE + "QueryCandidate.spec", _PIPE + "QueryCandidate.point"),
     "reuse", ""),
    ("`words` for a value", (_PIPE + "ValueMention.words",), "reuse", ""),
    ("`words` for a function", (_PIPE + "FunctionMention.words",), "reuse", ""),
    ("`words` for a relation", (_PIPE + "RelationMention.words",), "reuse", ""),
    ("`words` for a type or property",
     (_PIPE + "EntityResolutionResult.node_aliases",
      _PIPE + "EntityResolutionResult.prop_terms"), "partial",
     "the words are not checked: one that is not in the question is accepted"),
    ("`unused`", (_SUP + "NLTurnResult.unused_words",), "reuse", ""),
    ("`parameters`", (_PIPE + "QueryCandidate.point",), "reuse", ""),
    ("`missing`", (_PIPE + "TurnError.missing",
     _PIPE + "EntityResolutionResult.unresolved",
     _RUN + "_recommender:Neighbour.needs"), "partial",
     "a period without dates; any other part only if the question has words for it"),
    ("`words` for a time", (_PIPE + "TemporalClassificationResult.words",), "reuse",
     ""),
    ("`assumed`", (_PIPE + "QueryCandidate.assumed",
     _SUP + "NLTurnResult.unstated_values"), "reuse", ""),
    ("`violates`", (_PIPE + "TurnError.cause", _PIPE + "TurnError.rule"), "reuse", ""),
    ("the other readings", (_SUP + "OtherReadings.descriptions",
     _SUP + "OtherReadings.total", _SUP + "OtherReadings.complete"), "reuse", ""),
    ("the order", (_PIPE + "CandidateRankingResult.order",), "reuse", ""),
    ("the user's choice", (_PIPE + "Selection.candidate_id",), "reuse", ""),
    ("the routes left out", (_PIPE + "QueryCandidate.unsaid",
     _SUP + "OtherReadings.set_aside"), "reuse", ""),
    ("whether answers agree", (_SUP + "OtherReadings.agree",), "reuse", ""),
    ("`clarification`", (_PIPE + "OptionSet.items",
     _PIPE + "Selection.text",
     _NL + "supervisor._compare:AskReason.ANSWERS_DIFFER"), "partial",
     "without a user, an unknown word is an error that names it"),
)  # fmt: skip


def resolve(place: str) -> object:
    """The class of ``module:Class.field``; raises when either is not there."""
    module, _, name = place.partition(":")
    owner, _, field = name.partition(".")
    cls = getattr(import_module(module), owner)
    known = {*dir(cls), *getattr(cls, "model_fields", {})}
    known |= set(getattr(cls, "__dataclass_fields__", {}))
    if field and field not in known:
        raise AttributeError(f"{owner} has no {field}")
    return cls


def fields() -> list[str]:
    rows = [
        (what, ", ".join(f"`{p.split(':')[1]}`" for p in places) or "—", state, gap)
        for what, places, state, gap in FIELDS
    ]
    return _table(("Contract", "Today", "State", "What is missing"), rows)


BLOCKS = {"examples": examples, "fields": fields}


def render() -> dict[str, str]:
    return {name: "\n" + "\n".join(make()) + "\n\n" for name, make in BLOCKS.items()}


def committed() -> dict[str, str]:
    return dict(_BLOCK.findall(DOC.read_text(encoding="utf-8")))


def write() -> None:
    text, blocks = DOC.read_text(encoding="utf-8"), render()
    DOC.write_text(
        _BLOCK.sub(lambda m: f"{m[1]} -->\n{blocks[m[1]]}", text), encoding="utf-8"
    )


if __name__ == "__main__" and "--write" in sys.argv:
    write()
