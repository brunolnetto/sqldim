"""A scripted language model that reads every NL case as its authors meant it.

It is no language model and its runs are no results: it shows that the corpus can be
answered, and that the adapter and the verdicts work.  A test uses it, and
:mod:`tests.dgm_ab.run` cannot.

``READ`` says what the entity agent makes of a message, and ``PLANS`` which calls the
planner makes for it.  A message is found by the whole text.
"""

from __future__ import annotations

import re
from typing import Any

from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.application.nl_host import alias_of
from tests.query._nl_pipeline_fixtures import Script


def _ref(name: str) -> dict[str, str]:
    type_, _, prop = name.partition(".")
    return {"alias": f"t_{alias_of(type_)}", "prop": prop}


def read(
    keys: str = "",
    *functions: tuple[str, str, str],
    terms: dict[str, str] | None = None,
    values: tuple[tuple[str, str, str, Any], ...] = (),
    relations: tuple[tuple[str, str], ...] = (),
    unresolved: tuple[str, ...] = (),
    counted: tuple[str, ...] = (),
) -> dict[str, Any]:
    """One grounding.  *keys* are measured or grouped by; a function is ``(fn, words,
    ref)``, a value ``(ref, op, words, value)`` and a relation ``(words, labels)``."""
    stated = []
    for fn, words, of in functions:
        ref = _ref(of)
        stated.append({"fn": fn, "words": words, **ref, "prop": ref["prop"] or None})
    return {
        "resolved": [_ref(k) for k in keys.split()],
        "values": [
            {"ref": _ref(r), "op": op, "words": w, "value": v}
            for r, op, w, v in values
        ],
        "unresolved": list(unresolved),
        "node_aliases": {t: _ref(t)["alias"] for t in counted},
        "prop_terms": {w: ".".join(_ref(r).values()) for w, r in (terms or {}).items()},
        "functions": stated,
        "relations": [{"words": w, "labels": ls.split()} for w, ls in relations],
    }  # fmt: skip


W, FREIGHT = "Warehouse.name", "ShipmentLine.freight_cost"
C, UNITS = "Carrier.name", "ShipmentLine.quantity"
BRAND, PRODUCT = "Product.brand", "Product.name"
REVENUE, PRICE = "OrderLine.revenue", "OrderLine.unit_price"
ORDERED, REFUND = "OrderLine.quantity", "ReturnLine.refund"
MANY = "how many units"
HANDLE = "carries reports"

_WH = {"warehouse": W, "freight cost": FREIGHT}
_TOTAL_FREIGHT = ("SUM", "total", FREIGHT)
_COST = {"freight cost": FREIGHT}

Reading = dict[str, Any]
#: Message → (grounding, temporal intent, composition).
READ: dict[str, tuple[Reading, dict[str, Any], dict[str, Any]]] = {}


def reads(message: str, grounding: Reading, temporal: Any = None, composed: Any = None) -> None:  # fmt: skip
    nothing = {"confidence": 0.0}
    READ[message] = (grounding, temporal or nothing, composed or nothing)


# --------------------------------------------------------------------------
# One question
# --------------------------------------------------------------------------

reads("What was the average freight cost of a parcel at each warehouse?",
      read(W, ("AVG", "average", FREIGHT), terms=_WH))  # fmt: skip
reads("What was the total shipping expense of each warehouse?",
      read(W, _TOTAL_FREIGHT, terms=_WH | {"shipping expense": FREIGHT}))  # fmt: skip
reads(
    "What was the total freight cost of each warehouse, counting only parcels that "
    "cost more than 1000?",
    read(W, _TOTAL_FREIGHT, terms=_WH, values=((FREIGHT, ">", "1000", 1000),)),
)
reads("What is the churn risk of each carrier?",
      read(C, unresolved=("churn risk",)))  # fmt: skip
reads("What is the total unit price of each brand?",
      read(BRAND, ("SUM", "total", PRICE)))  # fmt: skip
reads("What is the average unit price of each brand?",
      read(BRAND, ("AVG", "average", PRICE)))  # fmt: skip
reads("What was the total revenue by the region where the customer lived when ordering?",
      read("Customer.region", ("SUM", "total", REVENUE)))  # fmt: skip
reads(
    "What was the total freight cost of the parcels that left the Main warehouse?",
    read("", _TOTAL_FREIGHT, terms=_COST | {"parcels": FREIGHT},
         values=((W, "=", "Main", "Main"),), relations=(("left", "ships"),)),
)  # fmt: skip
reads(
    "What was the total freight cost of the parcels that left Main or Port?",
    read("", _TOTAL_FREIGHT, terms=_COST, relations=(("left", "ships"),),
         values=((W, "=", "Main", "Main"), (W, "=", "Port", "Port"))),
)  # fmt: skip
reads("What was the highest freight cost of a parcel at each warehouse?",
      read(W, ("MAX", "highest", FREIGHT), terms=_WH))  # fmt: skip
reads(
    "How many units did each carrier handle?",
    read(C, ("SUM", MANY, UNITS), terms={"carrier": C},
         relations=(("handle", HANDLE),)),
)  # fmt: skip
reads(
    "What was the total freight cost of the parcels that each carrier handled?",
    read(C, _TOTAL_FREIGHT, terms=_COST | {"carrier": C, "parcels": FREIGHT},
         relations=(("handled", HANDLE),)),
)  # fmt: skip
reads("How are our customers doing?", read(unresolved=("doing",)))
reads("What was the total revenue by month, going by the date on the order?",
      read("Date.month", ("SUM", "total", REVENUE),
           relations=(("the date on the order", "ordered_on promised_on"),)))  # fmt: skip
reads("What was the total quantity by product?",
      read(PRODUCT, unresolved=("quantity",)))  # fmt: skip
reads("What was the freight cost of each warehouse?", read(f"{W} {FREIGHT}", terms=_WH))
reads("What was the total revenue in the period?", read("", ("SUM", "total", REVENUE)),
      {"window_type": "PERIOD", "words": "in the period", "confidence": 1.0})  # fmt: skip
reads("And in the South?",
      read(values=(("Customer.region", "=", "South", "South"),)))  # fmt: skip
reads("What was the total revenue so far this year?",
      read("", ("SUM", "total", REVENUE)),
      {"window_type": "YTD", "confidence": 1.0})  # fmt: skip
reads("Which parcels have always been on time when they were scanned?",
      read("DeliveryEvent.on_time"),
      {"mode": "GLOBALLY", "confidence": 1.0})  # fmt: skip
reads("Which products were sold and also returned?", read(PRODUCT, counted=("OrderLine",)),
      composed={"operation": "INTERSECT", "words": "and also",
                "confidence": 1.0})  # fmt: skip
reads("What was the total revenue of each brand?",
      read(BRAND, ("SUM", "total", REVENUE)))  # fmt: skip
reads("How many customers are there?",
      read("", ("COUNT", "how many", "Customer"), counted=("Customer",)))  # fmt: skip

# --------------------------------------------------------------------------
# What a planner asks
# --------------------------------------------------------------------------

reads("What was the total refund of each brand?", read(BRAND, ("SUM", "total", REFUND)))
reads(
    "How many units did each carrier carry?",
    read(C, ("SUM", MANY, UNITS), terms={"carrier": C},
         relations=(("carry", "carries"),)),
)  # fmt: skip
reads(
    "How many scans did each carrier report?",
    read(C, ("COUNT", "how many scans", "DeliveryEvent"), terms={"carrier": C},
         relations=(("report", "reports"),)),
)  # fmt: skip
reads("How many units did each warehouse ship?",
      read(W, ("SUM", MANY, UNITS), relations=(("ship", "ships"),)))  # fmt: skip
reads("How many stock records does each warehouse have?",
      read(W, ("COUNT", "how many stock records", "InventorySnapshot")))  # fmt: skip
reads("What was the total freight cost of each warehouse?",
      read(W, _TOTAL_FREIGHT, terms=_WH))  # fmt: skip
reads(
    "How many units of each product were ordered?",
    read(PRODUCT, ("SUM", MANY, ORDERED), relations=(("ordered", "ordered_in"),)),
)
reads(
    "How many units of each product came back?",
    read(PRODUCT, ("SUM", MANY, "ReturnLine.quantity"),
         relations=(("came back", "returned_in returned_as"),)),
)  # fmt: skip
reads(
    "How many units did each carrier scan?",
    read(C, ("SUM", MANY, UNITS), terms={"carrier": C},
         relations=(("scan", "reports"),)),
)  # fmt: skip


reads("What was the total revenue by the month in which it was ordered?",
      read("Date.month", ("SUM", "total", REVENUE),
           relations=(("ordered", "ordered_on"),)))  # fmt: skip


_DATED = "What was the total revenue from 2024-04-01 and before 2024-07-01?"
_AT = "OrderLine.ordered_at"
reads(
    _DATED,
    read("", ("SUM", "total", REVENUE),
         values=((_AT, ">=", "2024-04-01", "2024-04-01"),
                 (_AT, "<", "2024-07-01", "2024-07-01"))),
    {"window_type": "PERIOD", "words": "from 2024-04-01 and before 2024-07-01",
     "confidence": 1.0},
)  # fmt: skip


def query(call: str, utterance: str) -> dict[str, Any]:
    return {
        "call_id": call,
        "tool_name": "dgm_query",
        "arguments": {"dataset": "shop", "utterance": utterance},
        "budget_fraction": 0.4,
    }


def proceed(reading: str | int | None = None) -> dict[str, Any]:
    """The message answers the open question, and picks the reading with these words."""
    step = query("q", "")
    more = {} if reading is None else {"reading": reading}
    return {**step, "arguments": {"dataset": "shop", "continues": True, **more}}


def aligned(left: str, right: str, key: str) -> list[dict[str, Any]]:
    """Two questions, and the step that puts their answers side by side."""
    join = {
        "call_id": "both",
        "tool_name": "dgm_correlate",
        "arguments": {"left": "a", "right": "b", "keys": [key]},
        "depends_on": ["a", "b"],
        "budget_fraction": 0.1,
    }
    return [query("a", left), query("b", right), join]


#: Message → the steps of its plan.  Any other message is one question.
PLANS: dict[str, list[dict[str, Any]]] = {
    "What were the total revenue and the total refund of each brand, side by side?":
        aligned("What was the total revenue of each brand?",
                "What was the total refund of each brand?", BRAND),
    "How many units did each carrier carry, and how many scans did it report?":
        aligned("How many units did each carrier carry?",
                "How many scans did each carrier report?", C),
    "How many units did each warehouse ship, and how many stock records does it have?":
        aligned("How many units did each warehouse ship?",
                "How many stock records does each warehouse have?", W),
    "Is every customer in at most one version at any time?": [{
        "call_id": "m2",
        "tool_name": "dgm_validate_invariant",
        "arguments": {"dataset": "shop", "invariant": "M2", "max_witnesses": 5},
        "budget_fraction": 0.5,
    }],
    "What was the total freight cost of each warehouse, and what was the total unit "
    "price of each brand?": [
        query("freight", "What was the total freight cost of each warehouse?"),
        query("price", "What is the total unit price of each brand?"),
    ],
    "For each product, how many units were ordered and how many came back?":
        aligned("How many units of each product were ordered?",
                "How many units of each product came back?", PRODUCT),
    "What was the total freight cost of each warehouse? Then run the question you "
    "suggest from it that takes the average.": [
        query("a", "What was the total freight cost of each warehouse?"),
        {"call_id": "next", "tool_name": "dgm_explore_from",
         "arguments": {"source": "a", "limit": 10}, "depends_on": ["a"], "budget_fraction": 0.1},
    ],
    "The day it was ordered.": [
        query("q", "What was the total revenue by the month in which it was ordered?")
    ],
    "From April to June 2024.": [query("q", _DATED)],
    "The carriers that scanned the parcels.":
        [proceed("reports")],
}  # fmt: skip


def _answer(planned: dict[str, Any], prompt: str) -> dict[str, Any]:
    """Whether the message answers, and the number that the prompt gives to the
    reading it means."""
    means = planned.get("reading")
    if isinstance(means, str):
        shown = re.findall(r"\n  (\d+)\. (.*)", prompt)
        means = next(int(n) for n, text in shown if means in text)
    answers = bool(planned.get("continues"))
    return {"answers": answers, "reading": means, "confidence": 0.9}


def model(
    changed: dict[str, Any] | None = None, plans: dict[str, Any] | None = None
) -> FunctionModel:
    """The scripted model; *changed* and *plans* replace what it makes of a message."""
    known, planned = {**READ, **(changed or {})}, {**PLANS, **(plans or {})}
    agents = Script(
        entity=lambda p: known[p][0],
        temporal=lambda p: known[p][1],
        compositional=lambda p: known[p][2],
    )

    async def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        tool = info.output_tools[0]
        asks = tool.parameters_json_schema["properties"]
        if not {"steps", "answers"} & set(asks):
            return await agents._reply(messages, info)
        prompt = str(messages[0].parts[-1].content)  # type: ignore[union-attr]
        goal = re.split(r"\n(?:Question|Message): ", prompt)[-1]
        steps = planned.get(goal, [query("q", goal)])
        if "answers" in asks:
            said = _answer(steps[0]["arguments"], prompt)
            return ModelResponse(parts=[ToolCallPart(tool.name, said)])
        if "\nCurrent plan (version" in prompt:
            steps = planned.get(f"{goal} (again)", steps)
        plan = {"steps": steps, "refused": not steps, "confidence": 0.9,
                "reasoning": "as scripted"}  # fmt: skip
        return ModelResponse(parts=[ToolCallPart(tool.name, plan)])

    return FunctionModel(reply)
