"""The SEM cases, written from the specification (AB-06, #206).

One definition per need of the capability matrix: the question as a formal query,
why its answer is what it is, and the function that computes the answer with the
rules of ``oracle.py``.  A case that must be rejected names the rule instead.

Nothing here imports ``sqldim``: a case never learns what the runtime answers.
``corpus.py`` turns the definitions into ``corpora/sem.jsonl``, and
``sem_runtime.py`` says how each query is put to the runtime.

The number of a case is its id and is never used again.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from tests.dgm_ab import oracle as o
from tests.dgm_ab.oracle import Row, Shop, compare

Answer = Callable[[Shop, datetime], Iterable[tuple[Any, ...]]]


@dataclass(frozen=True)
class Definition:
    number: int
    capability: str
    need: str
    spec: str
    elements: str
    query: str | dict[str, Any]
    """A formal query, or the arguments of ``tool``."""
    why: str
    columns: str = ""
    """``name:type`` of each column; ``~`` adds the tolerance of a real."""
    keys: str = ""
    ordered: bool = False
    rule: str = ""
    """The rule a rejected query breaks, by the name in ``RULES``."""
    at: str = "2024-06-30"
    fixture: str = "base"
    tool: str = "dgm_validate_invariant"
    answer: Answer | None = None


CASES: list[Definition] = []

RULES: dict[str, str] = {
    "AD2": "2.4", "AD3": "2.4", "DA1": "5.2.2", "DA2": "5.2.2", "DA3": "5.2.2",
    "R2": "3.2", "R3": "3.2", "R4": "3.2", "TO2": "3.2",
    "K_SHORTEST k ≥ 1": "3.3",
    "a CAUSAL edge type is acyclic": "2.4",
    "a hop follows a declared edge type": "2.3",
    "both sides of a Compare have one type": "4.1",
    "a dimension attribute is not summed": "2.4",
    "AS_WAS needs an event time": "2.6",
    "STRICT rejects a missing version": "5.1",
    "a missing version needs a stated policy": "5.1",
    "a path alias is not an alias of the context": "3.5",
    "NULL is not a literal": "4.1",
    "a past mode needs a time-ordered path": "4.1",
    "FORALL is not combined with ONCE or SINCE": "4.1",
    "Where reads PropRef only": "4.1",
    "Having reads AggRef only": "4.1",
    "Having takes no PathPred": "4.1",
    "Qualify reads WinRef only": "4.1",
    "Qualify takes no PathPred": "4.1",
    "Band 3 reads no consumed alias": "5.2.3",
    "a rank function needs an order": "5.2.3",
    "NTILE n ≥ 1": "5.2.3",
}  # fmt: skip
"""Every rule a case expects to be named, and the section that states it.  The
rules that the specification names itself keep their name."""


def case(
    number: int, need: str, spec: str, elements: str, columns: str, **more: Any
) -> Callable[[Answer], Answer]:
    """A case with an answer, which the decorated function computes."""
    capability, _, slug = need.partition("/")

    def add(answer: Answer) -> Answer:
        CASES.append(
            Definition(number, f"SEM-{capability}", slug, spec, elements,
                       columns=columns, answer=answer, **more)
        )  # fmt: skip
        return answer

    return add


def reject(
    number: int, need: str, elements: str, query: str, rule: str, why: str, **more: Any
) -> None:
    capability, _, slug = need.partition("/")
    spec = more.pop("spec", RULES[rule])
    CASES.append(
        Definition(number, f"SEM-{capability}", slug, spec, elements, query, why,
                   rule=rule, **more)
    )  # fmt: skip


# --------------------------------------------------------------------------
# The shop, as the queries walk it
# --------------------------------------------------------------------------


def by(rows: Iterable[Row], key: str) -> dict[Any, Row]:
    return {r[key]: r for r in rows}


def lines(s: Shop) -> list[dict[str, Any]]:
    """Each order line with its brand and its category."""
    product = by(s["dim_product"], "product_id")
    return [
        {**r, "brand": product[r["product_id"]]["brand"],
         "category_id": product[r["product_id"]]["category_id"]}
        for r in s["fact_order_line"]
    ]  # fmt: skip


def parcels_of(s: Shop, line: Row) -> list[Row]:
    return [
        p
        for p in s["fact_shipment_line"]
        if p["order_line_id"] == line["order_line_id"]
    ]


def scans_of(s: Shop, parcel: Row) -> list[Row]:
    return [
        e
        for e in s["fact_delivery_event"]
        if e["shipment_line_id"] == parcel["shipment_line_id"]
    ]


def customers(s: Shop, t: datetime) -> list[Row]:
    """The customers that exist at *t*, each in its version of that instant."""
    return [c for c in s["dim_customer"] if o.valid(c, t)]


def as_was(s: Shop, line: Row) -> Row:
    return o.at_event(s["dim_customer"], "customer_id", line, "ordered_at")


def as_is(s: Shop, customer: str, t: datetime) -> Row | None:
    return o.version(s["dim_customer"], "customer_id", customer, t)


def returns(s: Shop) -> list[dict[str, Any]]:
    """Each return with the version it stores and the customer of that version."""
    stored = by(s["dim_customer"], "customer_version_id")
    return [
        {
            **r,
            "customer_id": stored[r["customer_version_id"]]["customer_id"],
            "region": stored[r["customer_version_id"]]["region"],
        }
        for r in s["fact_return_line"]
    ]


def summed(rows: Iterable[Row], key: str, *measures: str) -> dict[Any, tuple[Any, ...]]:
    return {
        k: tuple(o.total(r[m] for r in group) for m in measures)
        for k, group in o.grouped(rows, lambda r: r[key]).items()
    }


def counted(rows: Iterable[Row], key: str, measure: str) -> dict[Any, tuple[Any, ...]]:
    """COUNT and SUM of one branch of a drill-across."""
    return {
        k: (len(group), o.total(r[measure] for r in group))
        for k, group in o.grouped(rows, lambda r: r[key]).items()
    }


def table(found: dict[Any, tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return [(k, *v) for k, v in found.items()]


def one(value: Any) -> list[tuple[Any, ...]]:
    return [(value,)]


CUSTOMER_LINES = """Anchor(Customer, c)
PathJoin(c, VerbHop(Customer, 'placed', OrderLine), o)"""
PRODUCT_LINES = """Anchor(Product, p)
PathJoin(p, VerbHop(Product, 'ordered_in', OrderLine), o)"""
LINE_CUSTOMER = """Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'placed', Customer), c)"""
RETURN_CUSTOMER = """Anchor(ReturnLine, r)
PathJoin(r, VerbHop⁻¹(ReturnLine, 'returned', Customer), c)"""
LINE_PARCELS = """Anchor(OrderLine, o)
PathJoin(o, BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine), s)"""
STOCK = """Anchor(Product, p)
PathJoin(p, VerbHop(Product, 'held_in', InventorySnapshot), i)"""
AS_IS = "TemporalContext(scd_resolution = AS_IS)\n"

# --------------------------------------------------------------------------
# Invariants and typing
# --------------------------------------------------------------------------


def invariant(name: str) -> dict[str, Any]:
    return {"dataset": "shop", "invariant": name, "max_witnesses": 10}


@case(
    1, "INVARIANTS/holds", "2.6 12.3", "Customer", "holds:boolean checked:integer",
    query=invariant("M2"),
    why="Every customer has versions that do not overlap. M2 examines the 13 node "
    "types and the 8 version rows its data clause reads.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(not overlapping(s), 13 + len(s["dim_customer"]))]


def overlapping(s: Shop) -> list[str]:
    """The customers with two versions in force at the start of one of them."""
    rows = s["dim_customer"]
    return sorted(
        {
            a["customer_id"]
            for a in rows
            for b in rows
            if a is not b
            and a["customer_id"] == b["customer_id"]
            and o.valid(b, a["valid_from"])
        }
    )


@case(
    2, "INVARIANTS/bad-value", "2.1 12.3", "DeliveryEvent.status",
    "holds:boolean instance:text property:text",
    query=invariant("H3"), fixture="negative/unknown-status",
    why="`LOST` is not a member of the declared Enum. The witness names the event "
    "and the property.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    known = {"PICKED_UP", "IN_TRANSIT", "EXCEPTION", "DELIVERED"}
    bad = [e for e in s["fact_delivery_event"] if e["status"] not in known]
    return [(False, e["event_id"], "status") for e in bad]


@case(
    3, "INVARIANTS/version-overlap", "2.6 12.3", "Customer",
    "holds:boolean customer_id:text",
    query=invariant("M2"), fixture="negative/version-overlap",
    why="Between 2024-03-01 and 2024-03-15 customer C1 has two versions in force.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(False, c) for c in overlapping(s)]


@case(
    4, "INVARIANTS/dangling-surrogate", "2.6 12.3", "Customer returned",
    "holds:boolean customer_version_id:integer",
    query=invariant("M6"), fixture="negative/shared-surrogate",
    why="Version key 5 belongs to C3 and to C4, so a fact that stores 5 names two "
    "entities.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    keys = o.grouped(s["dim_customer"], lambda c: c["customer_version_id"])
    shared = [
        k for k, rows in keys.items() if len({r["customer_id"] for r in rows}) > 1
    ]
    return [(False, k) for k in shared]


reject(
    5, "INVARIANTS/causal-cycle", "DeliveryEvent caused",
    "Load(caused, {(E1, E8), (E8, E1)})   -- BridgeSemantics(caused, CAUSAL)",
    "a CAUSAL edge type is acyclic",
    "Two scans at one instant cause each other. No comparison of instants can see it, "
    "so the cycle itself must be looked for.",
    fixture="negative/causal-cycle",
)  # fmt: skip
reject(
    6, "SCHEMA/undeclared-edge", "Product ShipmentLine",
    """Anchor(Product, p)
PathJoin(p, VerbHop(Product, 'shipped_in', ShipmentLine), s)
GroupBy: [ p.product_id ]
Agg: parcels := COUNT(s)""",
    "a hop follows a declared edge type",
    "The model reaches a parcel from its order line, and has no edge from a product.",
)  # fmt: skip
reject(
    7, "SCHEMA/ill-typed", "OrderLine.revenue",
    """Anchor(OrderLine, o)
Where: ScalarPred(PropRef(o.revenue), (> "many"))
GroupBy: [ o.order_line_id ]""",
    "both sides of a Compare have one type",
    "`revenue` is Real and the literal is String. There is no implicit conversion.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Aggregates of one fact
# --------------------------------------------------------------------------


@case(
    8, "AGGREGATE/sum-by-attribute", "4.2 5.2.2", "OrderLine.revenue Product.brand",
    "brand:text revenue:decimal", keys="brand",
    query=f"""{PRODUCT_LINES}
GroupBy: [ p.brand ]
Agg: revenue := SUM(o.revenue)""",
    why="Revenue is additive and each line has one product.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return table(summed(lines(s), "brand", "revenue"))


@case(
    9, "AGGREGATE/min-max-avg", "2.4 4.2", "OrderLine.unit_price Product.brand",
    "brand:text low:decimal high:decimal mean:real~0.000001", keys="brand",
    query=f"""{PRODUCT_LINES}
GroupBy: [ p.brand ]
Agg: low := MIN(o.unit_price), high := MAX(o.unit_price), mean := AVG(o.unit_price)""",
    why="A unit price cannot be summed, but MIN and MAX are valid (AD4), and AVG is "
    "accepted with a warning (AD3). It is the average over the lines, not weighted "
    "by quantity.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for brand, rows in o.grouped(lines(s), lambda r: r["brand"]).items():
        prices = [r["unit_price"] for r in rows]
        yield brand, min(prices), max(prices), o.mean(prices)


@case(
    10, "AGGREGATE/no-group", "5.2.2", "OrderLine.revenue", "revenue:decimal",
    query="""Anchor(OrderLine, o)
Agg: revenue := SUM(o.revenue)""",
    why="Without a GroupBy the whole context is one group, so there is one row.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return one(o.total(r["revenue"] for r in s["fact_order_line"]))


@case(
    11, "AGGREGATE/period-in-group", "2.4",
    "InventorySnapshot.on_hand InventorySnapshot.snapshot_date held_in",
    "product_id:text snapshot_date:date units:integer",
    keys="product_id snapshot_date",
    query=f"""{STOCK}
GroupBy: [ p.product_id, i.snapshot_date ]
Agg: units := SUM(i.on_hand)""",
    why="A level may be summed over warehouses when each group holds one day (AD2).",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    days = o.grouped(
        s["fact_inventory_snapshot"], lambda r: (r["product_id"], r["snapshot_date"])
    )
    return [(*k, o.total(r["on_hand"] for r in rows)) for k, rows in days.items()]


@case(
    12, "AGGREGATE/period-pinned", "2.4",
    "InventorySnapshot.on_hand InventorySnapshot.snapshot_date held_in",
    "product_id:text units:integer", keys="product_id",
    query=f"""{STOCK}
Where: ScalarPred(PropRef(i.snapshot_date), (= '2024-04-30'))
GroupBy: [ p.product_id ]
Agg: units := SUM(i.on_hand)""",
    why="The Where pins one period, so the sum runs over warehouses only (AD2).",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    day = [
        r
        for r in s["fact_inventory_snapshot"]
        if str(r["snapshot_date"]) == "2024-04-30"
    ]
    return table(summed(day, "product_id", "on_hand"))


@case(
    13, "AGGREGATE/having", "5.2.2", "OrderLine.revenue Product",
    "product_id:text revenue:decimal", keys="product_id",
    query=f"""{PRODUCT_LINES}
GroupBy: [ p.product_id ]
Agg: revenue := SUM(o.revenue)
Having: ScalarPred(AggRef(revenue), (> 100))""",
    why="The condition is on the sum of a product. No line of P2 passes it alone.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    found = summed(lines(s), "product_id", "revenue")
    return [(p, v) for p, (v,) in found.items() if v > 100]


@case(
    14, "AGGREGATE/nothing-qualifies", "5.2.2", "OrderLine.revenue Product",
    "product_id:text revenue:decimal",
    query=f"""{PRODUCT_LINES}
Where: ScalarPred(PropRef(o.revenue), (> 1000))
GroupBy: [ p.product_id ]
Agg: revenue := SUM(o.revenue)""",
    why="No line passes the filter, so there is no group. The question is valid and "
    "its answer has no rows.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return table(
        summed([r for r in lines(s) if r["revenue"] > 1000], "product_id", "revenue")
    )


# --------------------------------------------------------------------------
# Fan-out
# --------------------------------------------------------------------------


def line_parcel_pairs(s: Shop) -> list[Row]:
    """The context of LINE_PARCELS: the line of each tuple."""
    return [line for line in s["fact_order_line"] for _ in parcels_of(s, line)]


@case(
    15, "FANOUT/sum-entities", "4.2", "OrderLine.revenue ShipmentLine fulfilled_by",
    "revenue:decimal",
    query=f"{LINE_PARCELS}\nAgg: revenue := SUM(o.revenue)",
    why="L1 went in two parcels and its revenue counts once. L4 has no parcel, so the "
    "PathJoin drops it.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return one(
        o.total(r["revenue"] for r in o.once(line_parcel_pairs(s), "order_line_id"))
    )


@case(
    16, "FANOUT/count-entities", "4.2", "OrderLine ShipmentLine fulfilled_by",
    "lines:integer",
    query=f"{LINE_PARCELS}\nAgg: lines := COUNT(o)",
    why="COUNT of a node alias counts distinct instances: 7 lines, not 8 pairs.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return one(len(o.once(line_parcel_pairs(s), "order_line_id")))


@case(
    17, "FANOUT/sum-paths", "4.2", "OrderLine.revenue ShipmentLine fulfilled_by",
    "revenue:decimal",
    query=f"{LINE_PARCELS}\nAgg: revenue := SUM(o.revenue, over = PATHS)",
    why="The query asks for the revenue once per path, so L1 counts twice.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return one(o.total(r["revenue"] for r in line_parcel_pairs(s)))


@case(
    18, "FANOUT/count-paths", "4.2", "OrderLine ShipmentLine fulfilled_by",
    "paths:integer",
    query=f"{LINE_PARCELS}\nAgg: paths := COUNT(o, over = PATHS)",
    why="Each pair of a line and a parcel is one path.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return one(len(line_parcel_pairs(s)))


@case(
    19, "FANOUT/fanout-by-version", "4.2",
    "OrderLine.revenue ShipmentLine fulfilled_by Customer.region placed",
    "region:text revenue:decimal parcels:integer", keys="region",
    query=f"""{LINE_CUSTOMER}
PathJoin(o, BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine), s)
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue), parcels := COUNT(s)""",
    why="Each line reads the version of its customer when it was ordered (AS_WAS), "
    "counts once however many parcels it has, and each parcel counts once.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    sent = [r for r in s["fact_order_line"] if parcels_of(s, r)]
    for region, rows in o.grouped(sent, lambda r: as_was(s, r)["region"]).items():
        parcels = sum(len(parcels_of(s, r)) for r in rows)
        yield region, o.total(r["revenue"] for r in rows), parcels


# --------------------------------------------------------------------------
# Additivity
# --------------------------------------------------------------------------

reject(
    20, "ADDITIVITY/sum-non-additive", "OrderLine.unit_price Product.brand",
    f"""{PRODUCT_LINES}
GroupBy: [ p.brand ]
Agg: price := SUM(o.unit_price)""",
    "AD3", "The sum of unit prices means nothing.",
)  # fmt: skip
reject(
    21, "ADDITIVITY/sum-across-time", "InventorySnapshot.on_hand held_in",
    f"""{STOCK}
GroupBy: [ p.product_id ]
Agg: units := SUM(i.on_hand)""",
    "AD2", "It would add the stock of three days.",
)  # fmt: skip
reject(
    22, "ADDITIVITY/sum-across-entity",
    "InventorySnapshot.network_on_order Warehouse held_in",
    f"""{STOCK}
GroupBy: [ p.product_id, i.snapshot_date ]
Agg: units := SUM(i.network_on_order)""",
    "AD2",
    "The figure belongs to the network and is repeated on each warehouse. The day is "
    "in the GroupBy, but the warehouse is not.",
)  # fmt: skip
reject(
    23, "ADDITIVITY/sum-dimension-attribute", "Customer.birth_year",
    """Anchor(Customer, c)
GroupBy: [ c.region ]
Agg: years := SUM(c.birth_year)""",
    "a dimension attribute is not summed",
    "A number that describes a customer is not a measure.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Closing value and allocation
# --------------------------------------------------------------------------


def of_one_period(s: Shop, pick: Callable[[Iterable[Any]], Any], month: str) -> Any:
    rows = [
        r
        for r in s["fact_inventory_snapshot"]
        if str(r["snapshot_date"]).startswith(month)
    ]
    for product, group in o.grouped(rows, lambda r: r["product_id"]).items():
        day = pick(r["snapshot_date"] for r in group)
        yield product, o.total(r["on_hand"] for r in group if r["snapshot_date"] == day)


@case(
    24, "CLOSING-VALUE/latest", "4.2 2.4",
    "InventorySnapshot.on_hand InventorySnapshot.snapshot_date held_in",
    "product_id:text units:integer", keys="product_id",
    query=f"""{STOCK}
Where: ScalarPred(PropRef(i.snapshot_date), (>= '2024-05-01'))
GroupBy: [ p.product_id ]
Agg: units := TemporalAgg(SUM, i.on_hand, i.snapshot_date, LATEST)""",
    why="LATEST keeps the tuples of the last period of the group, 2024-05-31 for both "
    "products. W2 counted P1 on 2024-05-15 and not on that day, so it adds nothing. "
    "The last count of each warehouse is another question, with the warehouse in the "
    "GroupBy.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return of_one_period(s, max, "2024-05")


@case(
    25, "CLOSING-VALUE/earliest", "4.2 2.4",
    "InventorySnapshot.on_hand InventorySnapshot.snapshot_date held_in",
    "product_id:text units:integer", keys="product_id",
    query=f"""{STOCK}
GroupBy: [ p.product_id ]
Agg: units := TemporalAgg(SUM, i.on_hand, i.snapshot_date, EARLIEST)""",
    why="The first period is 2024-04-30, when two warehouses held P1.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return of_one_period(s, min, "2024")


@case(
    26, "ALLOCATION/weighted-sum", "4.2",
    "OrderLine.revenue Campaign attributed_to.weight",
    "campaign_id:text revenue:real~0.000001", keys="campaign_id",
    query="""Anchor(OrderLine, o)
PathJoin(o, BridgeHop(OrderLine, 'attributed_to', Campaign, edge_alias = a), g)
GroupBy: [ g.campaign_id ]
Agg: revenue := PathAgg(o, BridgeHop(OrderLine, 'attributed_to', Campaign, edge_alias = a),
                        ALL, SUM, o.revenue * a.weight)""",
    why="Each campaign takes its share of a line. The shares of a line add up to its "
    "revenue.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    line = by(s["fact_order_line"], "order_line_id")
    for campaign, rows in o.grouped(
        s["bridge_order_campaign"], lambda r: r["campaign_id"]
    ).items():
        shares = [
            float(line[r["order_line_id"]]["revenue"]) * r["weight"] for r in rows
        ]
        yield campaign, o.total(shares)


# --------------------------------------------------------------------------
# Which version a fact reads
# --------------------------------------------------------------------------

BY_REGION = "region:text revenue:decimal"
REGION_PARTS = "OrderLine.revenue Customer.region placed"


def revenue_by_event_region(s: Shop) -> list[tuple[Any, ...]]:
    rows = [{**r, "region": as_was(s, r)["region"]} for r in s["fact_order_line"]]
    return table(summed(rows, "region", "revenue"))


def current(s: Shop, rows: Iterable[Row], t: datetime) -> list[dict[str, Any]]:
    """The facts with the region of their customer at *t*; LAX drops the others."""
    found = [(r, as_is(s, r["customer_id"], t)) for r in rows]
    return [
        {**r, "region": c["region"], "segment": c["segment"]} for r, c in found if c
    ]


@case(
    27, "SCD/as-was-entity-key", "2.5 2.6", REGION_PARTS, BY_REGION, keys="region",
    query=f"""{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    why="AS_WAS is the default. The line stores the durable key, so the version is the "
    "one in force when it was ordered: C1 bought L1 and L2 in the North and L7 in the "
    "South.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return revenue_by_event_region(s)


@case(
    28, "SCD/as-was-version-key", "2.5 2.6", "ReturnLine.refund Customer.region returned",
    "region:text refunded:decimal", keys="region",
    query=f"""{RETURN_CUSTOMER}
GroupBy: [ c.region ]
Agg: refunded := SUM(r.refund)""",
    why="The return stores the version, which is read as it is, without looking at "
    "any interval.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return table(summed(returns(s), "region", "refund"))


@case(
    29, "SCD/as-is-entity-key", "2.5 2.6", REGION_PARTS, BY_REGION, keys="region",
    at="2024-03-31",
    query=f"""{AS_IS}{LINE_CUSTOMER}
Where: ScalarPred(PropRef(o.ordered_at), (< '2024-04-01'))
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    why="Under AS_IS every line of C1 reads the version at τ, which is in the South.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    past = [r for r in s["fact_order_line"] if r["ordered_at"] < datetime(2024, 4, 1)]
    return table(summed(current(s, past, t), "region", "revenue"))


@case(
    30, "SCD/as-is-version-key", "2.5 2.6", "ReturnLine.refund Customer.region returned",
    "region:text refunded:decimal", keys="region", at="2024-03-31",
    query=f"""{AS_IS}{RETURN_CUSTOMER}
Where: ScalarPred(PropRef(r.returned_at), (< '2024-04-01'))
GroupBy: [ c.region ]
Agg: refunded := SUM(r.refund)""",
    why="Return R1 stores the North version of C1. Under AS_IS that version only says "
    "who the customer is, and the version at τ is in the South.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    past = [r for r in returns(s) if r["returned_at"] < datetime(2024, 4, 1)]
    return table(summed(current(s, past, t), "region", "refund"))


@case(
    31, "SCD/as-was-fixed", "2.5", REGION_PARTS, BY_REGION, keys="region", at="2024-02-15",
    query=f"""{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    why="The question of AB-SEM-027 at another τ. Under AS_WAS the version depends on "
    "the fact alone, so the answer is the same.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return revenue_by_event_region(s)


reject(
    32, "SCD/no-event-time", REGION_PARTS,
    f"""-- OrderLine is declared without its event time
{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    "AS_WAS needs an event time",
    "The line stores the durable key, and the mapping does not say when it happened.",
    fixture="variant/no-event-time",
)  # fmt: skip

# --------------------------------------------------------------------------
# Validity at the reference instant
# --------------------------------------------------------------------------

SUPPLIERS = """Anchor(Product, p)
PathJoin(p, BridgeHop(Product, 'supplied_by', Supplier), f)"""


def supplied(s: Shop, t: datetime) -> list[tuple[str, str]]:
    return [(b["product_id"], b["supplier_id"]) for b in s["bridge_product_supplier"]
            if o.valid(b, t)]  # fmt: skip


@case(
    33, "VALIDITY/inside", "2.6 5.1", "Customer.region",
    "customer_id:text region:text", keys="customer_id",
    query="""Anchor(Customer, c)
GroupBy: [ c.customer_id, c.region ]""",
    why="An Anchor on a dimension reads the version at τ (§2.5): one region for each "
    "customer. C1 is in the South, and C6 has left.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(c["customer_id"], c["region"]) for c in customers(s, t)]


@case(
    34, "VALIDITY/start-inclusive", "2.6", "OrderLine.revenue Customer.segment placed",
    "segment:text revenue:decimal", keys="segment", at="2024-05-10T09:00",
    query=f"""{AS_IS}{LINE_CUSTOMER}
Where: ScalarPred(PropRef(o.order_number), (= 'O2'))
GroupBy: [ c.segment ]
Agg: revenue := SUM(o.revenue)""",
    why="τ is the instant at which C2 becomes a business customer. The start of a "
    "version belongs to it.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    order = [r for r in s["fact_order_line"] if r["order_number"] == "O2"]
    return table(summed(current(s, order, t), "segment", "revenue"))


@case(
    35, "VALIDITY/end-exclusive", "2.6", "Product Supplier supplied_by",
    "supplier_id:text", keys="supplier_id", at="2024-04-01",
    query=f"""{SUPPLIERS}
Where: ScalarPred(PropRef(p.product_id), (= 'P1'))
GroupBy: [ f.supplier_id ]""",
    why="The contract of F1 ends at τ and that of F2 starts at τ. The end is outside.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(f,) for p, f in supplied(s, t) if p == "P1"]


@case(
    36, "VALIDITY/open-bound", "2.6", "Product Supplier supplied_by",
    "product_id:text supplier_id:text", keys="product_id supplier_id", at="2022-06-30",
    query=f"""{SUPPLIERS}
GroupBy: [ p.product_id, f.supplier_id ]""",
    why="The contract of P2 with F1 has no bounds, so it is valid at any instant. "
    "Every other contract starts later.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return supplied(s, t)


@case(
    37, "VALIDITY/nothing-valid", "2.6", "Product Supplier supplied_by",
    "supplier_id:text", at="2022-06-30",
    query=f"""{SUPPLIERS}
Where: ScalarPred(PropRef(p.product_id), (= 'P1'))
GroupBy: [ f.supplier_id ]""",
    why="No contract of P1 had started. The answer has no rows.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(f,) for p, f in supplied(s, t) if p == "P1"]


@case(
    38, "VALIDITY/missing-lax", "5.1", REGION_PARTS, BY_REGION, keys="region",
    query=f"""TemporalContext(scd_resolution = AS_IS, node_resolution = LAX)
{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    why="C6 left in April and has no version at τ. LAX drops the line L6.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return table(summed(current(s, s["fact_order_line"], t), "region", "revenue"))


reject(
    39, "VALIDITY/missing-strict", REGION_PARTS,
    f"""TemporalContext(scd_resolution = AS_IS, node_resolution = STRICT)
{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    "STRICT rejects a missing version",
    "The line L6 belongs to C6, who has no version at τ.",
)  # fmt: skip
reject(
    40, "VALIDITY/missing-unstated", REGION_PARTS,
    f"""{AS_IS}{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    "a missing version needs a stated policy",
    "The query reaches a missing version and states neither STRICT nor LAX (D60).",
)  # fmt: skip


@case(
    41, "VALIDITY/undated-hop", "2.6 5.1", f"{REGION_PARTS} ShipmentLine fulfilled_by",
    "region:text revenue:decimal parcels:integer", keys="region",
    query=f"""TemporalContext(scd_resolution = AS_IS, node_resolution = LAX)
{LINE_CUSTOMER}
PathJoin(o, BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine), s)
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue), parcels := COUNT(s)""",
    why="A parcel has no validity window, so it is valid at every instant (§2.6). Only "
    "the version of the customer depends on τ.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    sent = [r for r in s["fact_order_line"] if parcels_of(s, r)]
    for region, rows in o.grouped(current(s, sent, t), lambda r: r["region"]).items():
        parcels = sum(len(parcels_of(s, r)) for r in rows)
        yield region, o.total(r["revenue"] for r in rows), parcels


# --------------------------------------------------------------------------
# Order of events
# --------------------------------------------------------------------------


@case(
    42, "ORDERING/event-before-event", "3.2",
    "ShipmentLine DeliveryEvent.occurred_at tracked_by followed_by",
    "shipment_line_id:text", keys="shipment_line_id",
    query="""Anchor(ShipmentLine, s)
Where: PathPred(s,
         Compose(BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent, node_alias = x),
                 Repeat(BridgeHop(DeliveryEvent, 'followed_by', DeliveryEvent,
                                  node_alias = y), 1, UNBOUNDED),
                 temporal = BEFORE(x.occurred_at, y.occurred_at)),
         EXISTS, ALL,
         AND(ScalarPred(PropRef(x.status), (= EXCEPTION)),
             ScalarPred(PropRef(y.status), (= DELIVERED))))
GroupBy: [ s.shipment_line_id ]""",
    why="S7 had an exception and has not arrived, so there is no arrival for it to be "
    "before.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for parcel in s["fact_shipment_line"]:
        scans = scans_of(s, parcel)
        before = (
            compare(x["occurred_at"], "<", y["occurred_at"])
            for x in scans
            for y in scans
            if x["status"] == "EXCEPTION" and y["status"] == "DELIVERED"
        )
        if o.exists(before):
            yield (parcel["shipment_line_id"],)


@case(
    43, "ORDERING/intervals-meet", "3.2",
    "ShipmentLine.delivered_at DeliveryEvent.occurred_at tracked_by followed_by",
    "event_id:text", keys="event_id",
    query="""Anchor(DeliveryEvent, e)
PathJoin(e, Compose(BridgeHop(DeliveryEvent, 'followed_by', DeliveryEvent, node_alias = n),
                    Compose(BridgeHop⁻¹(DeliveryEvent, 'tracked_by', ShipmentLine, node_alias = s),
                            BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent, node_alias = x)),
                    temporal = MEETS((e.occurred_at, n.occurred_at),
                                     (x.occurred_at, s.delivered_at))), x)
Where: ScalarPred(PropRef(x.status), (= EXCEPTION))
GroupBy: [ e.event_id ]""",
    why="The leg from e to n meets the time from the exception to the arrival when the "
    "leg ends at the exception. S7 has not arrived: a NULL end is open, and the "
    "intervals still meet.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    scan = by(s["fact_delivery_event"], "event_id")
    parcel = by(s["fact_shipment_line"], "shipment_line_id")
    for e in scan.values():
        n, home = scan.get(e["next_event_id"]), parcel[e["shipment_line_id"]]
        starts = [
            x["occurred_at"] for x in scans_of(s, home) if x["status"] == "EXCEPTION"
        ]
        end = home["delivered_at"]
        proper = [x for x in starts if end is None or x < end]
        if n and e["occurred_at"] < n["occurred_at"] and n["occurred_at"] in proper:
            yield (e["event_id"],)


reject(
    44, "ORDERING/point-for-interval", "ShipmentLine.shipped_at DeliveryEvent.occurred_at",
    """Anchor(ShipmentLine, s)
PathJoin(s, BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent), e)
Where: MEETS(s.shipped_at, e.occurred_at)
GroupBy: [ s.shipment_line_id ]""",
    "TO2", "MEETS relates two intervals. An instant is not an interval of no length.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Windows relative to τ, and changes
# --------------------------------------------------------------------------


def windowed(number: int, slug: str, at: str, window: str, why: str,
             inside: Callable[[datetime, datetime], bool]) -> None:  # fmt: skip
    """Revenue of the lines whose instant is *inside* the window at τ."""

    def answer(s: Shop, t: datetime) -> Any:
        rows = [r for r in s["fact_order_line"] if inside(r["ordered_at"], t)]
        return one(o.total(r["revenue"] for r in rows))

    query = f"""Anchor(OrderLine, o)
Agg: revenue := TemporalAgg(SUM, o.revenue, o.ordered_at, {window})"""
    case(number, f"TIME-WINDOW/{slug}", "4.2 5.1", "OrderLine.revenue OrderLine.ordered_at",
         "revenue:decimal", query=query, why=why, at=at)(answer)  # fmt: skip


windowed(
    45, "ytd", "2024-05-15", "YTD",
    "From the start of 2024 to τ. L4 and L8 were ordered after τ.",
    lambda x, t: datetime(t.year, 1, 1) <= x <= t,
)  # fmt: skip
windowed(
    46, "rolling", "2024-06-10", "ROLLING(30 days)",
    "(τ − 30 days, τ] starts at 2024-05-11, one day after the order of L3.",
    lambda x, t: t - timedelta(days=30) < x <= t,
)  # fmt: skip
windowed(
    47, "trailing", "2024-06-10", "TRAILING(3, MONTH)",
    "The three complete months before June: March, April and May. April had no order.",
    lambda x, t: x.year == t.year and t.month - 3 <= x.month < t.month,
)  # fmt: skip


@case(
    48, "DELTA/added", "5.1", "Customer", "customer_id:text", keys="customer_id",
    query="Q_delta('2024-01-01', '2024-06-30', ADDED_NODES(Customer))",
    why="A node is a customer, not a version (§2.6). Only C4 exists at the second "
    "instant and not at the first. The new version of C1 adds nobody.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    before = {c["customer_id"] for c in customers(s, datetime(2024, 1, 1))}
    return [
        (c["customer_id"],) for c in customers(s, t) if c["customer_id"] not in before
    ]


@case(
    49, "DELTA/changed", "5.1", "Customer.region",
    "customer_id:text old:text new:text", keys="customer_id",
    query="Q_delta('2024-01-01', '2024-06-30', CHANGED_PROPERTY(c, region))",
    why="C1 moved. C2 changed segment, not region.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    before = {c["customer_id"]: c["region"] for c in customers(s, datetime(2024, 1, 1))}
    for c in customers(s, t):
        old = before.get(c["customer_id"], c["region"])
        if old != c["region"]:
            yield c["customer_id"], old, c["region"]


# --------------------------------------------------------------------------
# Two facts
# --------------------------------------------------------------------------

BOTH_BY_CUSTOMER = f"""{CUSTOMER_LINES}
PathJoin(c, VerbHop(Customer, 'returned', ReturnLine), r)"""
BOTH_BY_PRODUCT = f"""{PRODUCT_LINES}
PathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)"""
BUY_RETURN = "OrderLine.revenue ReturnLine.refund Customer placed returned"
BUY_RETURN_P = "OrderLine.revenue ReturnLine.refund Product ordered_in returned_in"
SINCE_APRIL = """Where: AND(ScalarPred(PropRef(o.ordered_at), (>= '2024-04-01')),
           ScalarPred(PropRef(r.returned_at), (>= '2024-04-01')))"""
_APRIL = datetime(2024, 4, 1)
NONE = (0, None)
"""What an absent branch gives for COUNT and SUM (DA4)."""


def bought(
    s: Shop, key: str, since: datetime = datetime.min
) -> dict[Any, tuple[Any, ...]]:
    return counted([r for r in lines(s) if r["ordered_at"] >= since], key, "revenue")


def gave_back(
    s: Shop, key: str, since: datetime = datetime.min
) -> dict[Any, tuple[Any, ...]]:
    return counted([r for r in returns(s) if r["returned_at"] >= since], key, "refund")


@case(
    50, "DRILL-ACROSS/aligned", "5.2.2", BUY_RETURN,
    "customer_id:text bought:decimal refunded:decimal", keys="customer_id", at="2024-03-31",
    query=f"""{BOTH_BY_CUSTOMER}
GroupBy: [ c.customer_id ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="Each sum is over its own fact. Joined row to row, the three lines and two "
    "returns of C1 would be six rows. C4 has neither fact and is in no branch.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "customer_id"), NONE), (gave_back(s, "customer_id"), NONE)
    )
    return [(c, v, w) for c, (_n, v, _m, w) in both.items()]


@case(
    51, "DRILL-ACROSS/absent-branch", "5.2.2", BUY_RETURN,
    "customer_id:text orders:integer bought:decimal refunded:decimal", keys="customer_id",
    at="2024-03-31",
    query=f"""{BOTH_BY_CUSTOMER}
{SINCE_APRIL}
GroupBy: [ c.customer_id ]
Agg: orders := COUNT(o), bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="Since April C5 has a return and no purchase: the count of the absent branch "
    "is 0 and its sum is NULL (DA4).",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "customer_id", _APRIL), NONE),
        (gave_back(s, "customer_id", _APRIL), NONE),
    )
    return [(c, n, v, w) for c, (n, v, _m, w) in both.items()]


@case(
    52, "DRILL-ACROSS/ratio-by-zero", "5.2.2", BUY_RETURN,
    "customer_id:text rate:real~0.000001", keys="customer_id", at="2024-03-31",
    query=f"""{BOTH_BY_CUSTOMER}
{SINCE_APRIL}
GroupBy: [ c.customer_id ]
Agg: rate := COUNT(r) / COUNT(o)""",
    why="C5 returned and did not buy. Division by 0 is NULL (§4.1), not an error and "
    "not 0.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "customer_id", _APRIL), NONE),
        (gave_back(s, "customer_id", _APRIL), NONE),
    )
    return [(c, o.ratio(m, n)) for c, (n, _v, m, _w) in both.items()]


@case(
    53, "DRILL-ACROSS/no-group", "5.2.2", BUY_RETURN_P, "bought:decimal refunded:decimal",
    query=f"""{BOTH_BY_PRODUCT}
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="With no GroupBy each branch gives one row, and the two are paired.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    sums = (r["revenue"] for r in lines(s)), (r["refund"] for r in returns(s))
    return [tuple(o.total(x) for x in sums)]


@case(
    54, "DRILL-ACROSS/branch-filter", "5.2.2", BUY_RETURN_P,
    "product_id:text bought:decimal refunded:decimal", keys="product_id",
    query=f"""{BOTH_BY_PRODUCT}
Where: ScalarPred(PropRef(r.returned_at), (< '2024-03-01'))
GroupBy: [ p.product_id ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="The filter reads returns, so it applies to that branch only (DA3). Every "
    "purchase still counts.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    early = [r for r in returns(s) if r["returned_at"] < datetime(2024, 3, 1)]
    both = o.drill_across(
        (bought(s, "product_id"), NONE), (counted(early, "product_id", "refund"), NONE)
    )
    return [(p, v, w) for p, (_n, v, _m, w) in both.items()]


@case(
    55, "DRILL-ACROSS/two-grains", "5.2.2",
    "OrderLine.quantity ShipmentLine.quantity Date.month ordered_on shipped_on",
    "month:text ordered:integer shipped:integer", keys="month",
    query="""Anchor(Date, d)
PathJoin(d, VerbHop(Date, 'ordered_on', OrderLine), o)
PathJoin(d, VerbHop(Date, 'shipped_on', ShipmentLine), s)
GroupBy: [ d.month ]
Agg: ordered := SUM(o.quantity), shipped := SUM(s.quantity)""",
    why="The grain of one fact is the order line, that of the other the parcel. The "
    "units of L1 count once as ordered and are split over two parcels.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    def units(rows: Iterable[Row], day: str) -> dict[Any, tuple[Any, ...]]:
        months = o.grouped(rows, lambda r: f"{r[day]:%Y-%m}")
        return {m: (o.total(r["quantity"] for r in g),) for m, g in months.items()}

    ordered = units(s["fact_order_line"], "ordered_on")
    return table(
        o.drill_across(
            (ordered, (None,)), (units(s["fact_shipment_line"], "shipped_on"), (None,))
        )
    )


@case(
    56, "DRILL-ACROSS/neither-fact", "5.2.2", BUY_RETURN,
    "customer_id:text bought:decimal refunded:decimal", at="2024-03-31",
    query=f"""{BOTH_BY_CUSTOMER}
Where: ScalarPred(PropRef(c.customer_id), (= 'C4'))
GroupBy: [ c.customer_id ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="C4 never bought or returned, so no branch has a row for the customer.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "customer_id"), NONE), (gave_back(s, "customer_id"), NONE)
    )
    return [(c, v, w) for c, (_n, v, _m, w) in both.items() if c == "C4"]


reject(
    57, "DRILL-ACROSS/two-branch-aggregate", BUY_RETURN_P,
    f"""{BOTH_BY_PRODUCT}
GroupBy: [ p.product_id ]
Agg: net := SUM(o.revenue - r.refund)""",
    "DA1",
    "The argument pairs a line with a return. The difference of two sums is valid.",
)  # fmt: skip
reject(
    58, "DRILL-ACROSS/two-branch-filter", BUY_RETURN_P,
    f"""{BOTH_BY_PRODUCT}
Where: ScalarPred(PropRef(o.revenue), (> PropRef(r.refund)))
GroupBy: [ p.product_id ]
Agg: bought := SUM(o.revenue)""",
    "DA3", "The comparison pairs a line with a return, which the model does not relate.",
)  # fmt: skip
reject(
    59, "DRILL-ACROSS/key-of-one-branch", f"{BUY_RETURN_P} OrderLine.order_number",
    f"""{BOTH_BY_PRODUCT}
GroupBy: [ o.order_number ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    "DA2", "A return has no order number, so the branches cannot be aligned on it.",
)  # fmt: skip


@case(
    60, "DRILL-ACROSS/undeclared-branches", "5.2.2", BUY_RETURN_P,
    "product_id:text bought:decimal refunded:decimal", keys="product_id",
    query=f"""{BOTH_BY_PRODUCT}
GroupBy: [ p.product_id ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="Nothing says that the query compares two facts. The Join does, and the result "
    "is the drill-across all the same.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "product_id"), NONE), (gave_back(s, "product_id"), NONE)
    )
    return [(p, v, w) for p, (_n, v, _m, w) in both.items()]


reject(
    61, "DRILL-ACROSS/not-conformed",
    "ShipmentLine DeliveryEvent Carrier.name carries reports",
    """Anchor(Carrier, k)
PathJoin(k, VerbHop(Carrier, 'carries', ShipmentLine), s)
PathJoin(k, VerbHop(Carrier, 'reports', DeliveryEvent), e)
GroupBy: [ k.name ]
Agg: parcels := COUNT(s), scans := COUNT(e)""",
    "DA2",
    "Carrier is not declared conformed: the codes of the scans come from another "
    "system.",
)  # fmt: skip


@case(
    62, "DRILL-ACROSS/current-region", "5.2.2", f"{BUY_RETURN} Customer.region",
    "region:text bought:decimal refunded:decimal", keys="region", at="2024-03-31",
    query=f"""{AS_IS}{BOTH_BY_CUSTOMER}
GroupBy: [ c.region ]
Agg: bought := SUM(o.revenue), refunded := SUM(r.refund)""",
    why="Both facts are read by the region of the customer at τ, whichever key they "
    "store.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    buys = summed(current(s, lines(s), t), "region", "revenue")
    backs = summed(current(s, returns(s), t), "region", "refund")
    return table(o.drill_across((buys, (None,)), (backs, (None,))))


@case(
    63, "DRILL-ACROSS/ranked", "5.2.2", BUY_RETURN,
    "customer_id:text rate:real~0.000001 place:integer", keys="customer_id", at="2024-03-31",
    query=f"""{BOTH_BY_CUSTOMER}
GroupBy: [ c.customer_id ]
Agg: rate := COUNT(r) / COUNT(o)
Window: place := RANK() OVER (ORDER BY rate DESC)""",
    why="The rank is over the aligned rows. C5 and C6 returned as often as they "
    "bought and share the first place.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    both = o.drill_across(
        (bought(s, "customer_id"), NONE), (gave_back(s, "customer_id"), NONE)
    )
    rates = [o.ratio(m, n) for n, _v, m, _w in both.values()]
    return list(zip(both, rates, o.ranks(rates)))


# --------------------------------------------------------------------------
# Path predicates and NULL
# --------------------------------------------------------------------------


def path_query(anchor: str, quantifier: str, path: str, phi: str, key: str,
               rest: str = "") -> str:  # fmt: skip
    alias = anchor[anchor.index(",") + 2 : -1]
    return f"""Anchor{anchor}
Where: PathPred({alias}, {path},
                {quantifier}, ALL, {phi}){rest}
GroupBy: [ {key} ]"""


PLACED = "VerbHop(Customer, 'placed', OrderLine, node_alias = o)"
LARGE = "ScalarPred(PropRef(o.revenue), (>= 60))"
WHO = {"columns": "customer_id:text", "keys": "customer_id", "at": "2024-03-31"}


def large(s: Shop, customer: Row) -> list[o.Truth]:
    """Whether each line of the customer is large."""
    return [
        compare(r["revenue"], ">=", 60)
        for r in s["fact_order_line"]
        if r["customer_id"] == customer["customer_id"]
    ]


@case(
    64, "PATHPRED/exists", "4.1", "Customer OrderLine.revenue placed", **WHO,
    query=path_query("(Customer, c)", "EXISTS", PLACED, LARGE, "c.customer_id"),
    why="One line of 60.00 or more is enough.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(c["customer_id"],) for c in customers(s, t) if o.exists(large(s, c))]


@case(
    65, "PATHPRED/forall", "4.1", "Customer OrderLine.revenue placed", **WHO,
    query=path_query("(Customer, c)", "FORALL", PLACED, LARGE, "c.customer_id"),
    why="C1 also bought small lines. C4 bought nothing, and FORALL needs a witness.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(c["customer_id"],) for c in customers(s, t) if o.forall(large(s, c))]


@case(
    66, "PATHPRED/not-exists", "4.1", "Customer ReturnLine.returned_at returned", **WHO,
    query=path_query(
        "(Customer, c)", "EXISTS",
        "VerbHop(Customer, 'returned', ReturnLine, node_alias = r)",
        "ScalarPred(PropRef(r.returned_at), (>= '2024-04-01'))", "c.customer_id",
    ).replace("Where: PathPred(", "Where: NOT(PathPred(").replace(")\nGroupBy", "))\nGroupBy"),
    why="Every customer but C1 and C5. The return of C6 came before the period, and "
    "C2, C3 and C4 never returned anything.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    late = {r["customer_id"] for r in returns(s) if r["returned_at"] >= _APRIL}
    return [
        (c["customer_id"],) for c in customers(s, t) if c["customer_id"] not in late
    ]


@case(
    67, "PATHPRED/not-forall", "4.1", "Customer OrderLine.revenue placed", **WHO,
    query=path_query("(Customer, c)", "FORALL", PLACED, LARGE, "c.customer_id")
    .replace("Where: PathPred(", "Where: NOT(PathPred(").replace(")\nGroupBy", "))\nGroupBy"),
    why="The complement of AB-SEM-065: C1 and C6 bought a small line, and C4 nothing.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(c["customer_id"],) for c in customers(s, t) if not o.forall(large(s, c))]


@case(
    68, "PATHPRED/no-witness", "4.1", "Customer.region OrderLine.revenue placed", **WHO,
    query=path_query("(Customer, c)", "FORALL", PLACED, LARGE, "c.customer_id").replace(
        "Where: PathPred(", "Where: ScalarPred(PropRef(c.region), (= 'North'))\n   AND PathPred("
    ),
    why="Of the customers in the North at τ, C4 has no line, so nothing witnesses that "
    "every one is large. Only C2 remains.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    north = [c for c in customers(s, t) if c["region"] == "North"]
    return [(c["customer_id"],) for c in north if o.forall(large(s, c))]


FULFILLED = "BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine, node_alias = s)"
LINE = {"columns": "order_line_id:text", "keys": "order_line_id"}


@case(
    69, "PATHPRED/outer-reference", "4.1",
    "OrderLine.quantity ShipmentLine.quantity fulfilled_by", **LINE,
    query=path_query(
        "(OrderLine, o)", "EXISTS", FULFILLED,
        "ScalarPred(PropRef(s.quantity), (< PropRef(o.quantity)))", "o.order_line_id",
    ),
    why="A parcel that holds fewer units than its line ordered. The condition reads "
    "the start of the path.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for line in s["fact_order_line"]:
        parts = parcels_of(s, line)
        if o.exists(compare(p["quantity"], "<", line["quantity"]) for p in parts):
            yield (line["order_line_id"],)


@case(
    70, "PATHPRED/no-start-qualifies", "4.1", "Customer OrderLine.revenue placed",
    "customer_id:text", at="2024-03-31",
    query=path_query("(Customer, c)", "EXISTS", PLACED,
                     "ScalarPred(PropRef(o.revenue), (>= 1000))", "c.customer_id"),
    why="No line reaches 1000.00. The answer has no rows.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(r["customer_id"],) for r in s["fact_order_line"] if r["revenue"] >= 1000]


reject(
    71, "PATHPRED/alias-clash", "Customer OrderLine placed",
    f"""{CUSTOMER_LINES}
Where: PathPred(c, {PLACED},
                EXISTS, ALL, {LARGE})
GroupBy: [ c.customer_id ]""",
    "a path alias is not an alias of the context",
    "`o` is a line of the context and also a line of the path. The filter could read "
    "either.",
)  # fmt: skip


@case(
    72, "PATHPRED/vacuous", "4.1", "Customer OrderLine.revenue placed", **WHO,
    query=path_query("(Customer, c)", "FORALL", PLACED, f"on_empty = VACUOUS, {LARGE}",
                     "c.customer_id"),
    why="The query accepts that FORALL holds over no line, so C4 joins the customers of "
    "AB-SEM-065.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [
        (c["customer_id"],)
        for c in customers(s, t)
        if o.forall(large(s, c), vacuous=True)
    ]


def freight(s: Shop, line: Row, op: str, limit: int) -> list[o.Truth]:
    return [compare(p["freight_cost"], op, limit) for p in parcels_of(s, line)]


@case(
    73, "NULL/exists-unknown", "4.1", "OrderLine ShipmentLine.freight_cost fulfilled_by",
    **LINE,
    query=path_query("(OrderLine, o)", "EXISTS", FULFILLED,
                     "ScalarPred(PropRef(s.freight_cost), (> 10))", "o.order_line_id"),
    why="One parcel of L1 cost 12.50 and the cost of the other is not known. The first "
    "is a witness.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    found = [r for r in s["fact_order_line"] if o.exists(freight(s, r, ">", 10))]
    return [(r["order_line_id"],) for r in found]


@case(
    74, "NULL/forall-unknown", "4.1", "OrderLine ShipmentLine.freight_cost fulfilled_by",
    **LINE,
    query=path_query("(OrderLine, o)", "FORALL", FULFILLED,
                     "ScalarPred(PropRef(s.freight_cost), (>= 5))", "o.order_line_id"),
    why="A cost that is not known counts against “every”, so L1 is out. L4 has no "
    "parcel and L2 a cheap one.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    found = [r for r in s["fact_order_line"] if o.forall(freight(s, r, ">=", 5))]
    return [(r["order_line_id"],) for r in found]


@case(
    75, "NULL/comparison-unknown", "4.1", "ShipmentLine.freight_cost",
    "shipment_line_id:text", keys="shipment_line_id",
    query="""Anchor(ShipmentLine, s)
Where: OR(ScalarPred(PropRef(s.freight_cost), (>= 5)),
          NOT(ScalarPred(PropRef(s.freight_cost), (>= 5))))
GroupBy: [ s.shipment_line_id ]""",
    why="In two-valued logic every parcel passes. The cost of S2 is NULL: both sides "
    "are UNKNOWN and a filter keeps only TRUE.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for p in s["fact_shipment_line"]:
        dear = compare(p["freight_cost"], ">=", 5)
        if o.exists((dear, o.negated(dear))):
            yield (p["shipment_line_id"],)


@case(
    76, "NULL/is-null", "4.1", "OrderLine ShipmentLine fulfilled_by", **LINE,
    query="""Anchor(OrderLine, o)
PathJoin(o, BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine), s, optional = true)
Where: ScalarPred(PropRef(s.shipment_line_id), IS_NULL)
GroupBy: [ o.order_line_id ]""",
    why="The optional PathJoin keeps a line with no parcel, with its parcel NULL.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(r["order_line_id"],) for r in s["fact_order_line"] if not parcels_of(s, r)]


reject(
    77, "NULL/equals-null", "ShipmentLine.delivered_at",
    """Anchor(ShipmentLine, s)
Where: ScalarPred(PropRef(s.delivered_at), (= NULL))
GroupBy: [ s.shipment_line_id ]""",
    "NULL is not a literal",
    "The comparison would be UNKNOWN on every row. IS_NULL asks the question meant.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Temporal modes
# --------------------------------------------------------------------------

NEXT_SCAN = "BridgeHop(DeliveryEvent, 'followed_by', DeliveryEvent, node_alias = n)"
ONWARD = f"Repeat({NEXT_SCAN}, 1, UNBOUNDED)"
EVENT = {"columns": "event_id:text", "keys": "event_id"}
SCANS = "DeliveryEvent.status followed_by"


def mode_query(quantifier: str, mode: str, phi: str, path: str = ONWARD,
               picked_up: bool = True) -> str:  # fmt: skip
    first = "ScalarPred(PropRef(e.status), (= PICKED_UP))\n   AND " if picked_up else ""
    return f"""Anchor(DeliveryEvent, e)
Where: {first}PathPred(e, {path},
                {quantifier}, ALL, {mode}, {phi})
GroupBy: [ e.event_id ]"""


def status(name: str) -> str:
    return f"ScalarPred(PropRef(n.status), (= {name}))"


def is_(name: str) -> o.Test:
    return lambda e: compare(e["status"], "=", name)


def on_time(e: Row) -> o.Truth:
    return compare(e["on_time"], "=", True)


def scan_traces(s: Shop, start: Row, past: bool = False) -> list[list[Row]]:
    """The maximal traces of ``followed_by`` from a scan, onward or into the past."""
    scan = by(s["fact_delivery_event"], "event_id")
    edges = [
        (e["event_id"], e["next_event_id"]) for e in scan.values() if e["next_event_id"]
    ]
    if past:
        edges = [(b, a) for a, b in edges]
    return [[scan[i] for i in t] for t in o.traces(edges, start["event_id"])]


def scans_where(
    s: Shop,
    test: Callable[[list[list[Row]]], bool],
    past: bool = False,
    picked_up: bool = True,
) -> list[tuple[str]]:
    starts = [
        e
        for e in s["fact_delivery_event"]
        if not picked_up or e["status"] == "PICKED_UP"
    ]
    return [(e["event_id"],) for e in starts if test(scan_traces(s, e, past))]


@case(
    78, "TEMPORAL-MODE/exists-eventually", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", "EVENTUALLY", status("EXCEPTION")),
    why="From the pick-up of S2, S4 and S7 the scans reach an exception.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(s, lambda ts: any(o.eventually(x, is_("EXCEPTION")) for x in ts))


@case(
    79, "TEMPORAL-MODE/forall-eventually", "4.1", SCANS, **EVENT,
    query=mode_query("FORALL", "EVENTUALLY", status("DELIVERED")),
    why="S7 stopped at an exception. S8 has no scan after the pick-up, so there is no "
    "trace, and FORALL needs one.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(
        s, lambda ts: bool(ts) and all(o.eventually(x, is_("DELIVERED")) for x in ts)
    )


@case(
    80, "TEMPORAL-MODE/exists-globally", "4.1", "DeliveryEvent.on_time followed_by", **EVENT,
    query=mode_query("EXISTS", "GLOBALLY", "ScalarPred(PropRef(n.on_time), (= true))"),
    why="S2 arrived late. S8 has no trace that could stay on time.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(s, lambda ts: any(o.globally(x, on_time) for x in ts))


@case(
    81, "TEMPORAL-MODE/forall-globally", "4.1", "DeliveryEvent.on_time followed_by", **EVENT,
    query=mode_query(
        "FORALL", "GLOBALLY", "ScalarPred(PropRef(n.on_time), (= true))", picked_up=False
    ),
    why="Every scan is a start here. The last scan of a parcel has no trace after it, "
    "and the late arrival E7 spoils every scan of S2 before it.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(
        s,
        lambda ts: bool(ts) and all(o.globally(x, on_time) for x in ts),
        picked_up=False,
    )


@case(
    82, "TEMPORAL-MODE/next", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", "NEXT", status("EXCEPTION"), NEXT_SCAN),
    why="The scan right after the pick-up is an exception. In S2 that scan was loaded "
    "last: the order is that of the edge, not of the load.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(s, lambda ts: any(x[0]["status"] == "EXCEPTION" for x in ts))


@case(
    83, "TEMPORAL-MODE/until", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", f"UNTIL({status('DELIVERED')})", status("IN_TRANSIT")),
    why="Every scan before the arrival is in transit. UNTIL is strong: S7 has no "
    "arrival, so it does not hold.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(
        s, lambda ts: any(o.until(x, is_("IN_TRANSIT"), is_("DELIVERED")) for x in ts)
    )


@case(
    84, "TEMPORAL-MODE/once", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", "ONCE", status("EXCEPTION"), picked_up=False),
    why="An exception came before the scan. The scan itself is not a position.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(
        s, lambda ts: any(o.eventually(x, is_("EXCEPTION")) for x in ts), True, False
    )


@case(
    85, "TEMPORAL-MODE/previously", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", "PREVIOUSLY", status("EXCEPTION"), NEXT_SCAN, picked_up=False),
    why="The scan right before is an exception. E7 has one further back.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(
        s, lambda ts: any(x[0]["status"] == "EXCEPTION" for x in ts), True, False
    )


@case(
    86, "TEMPORAL-MODE/since", "4.1", SCANS, **EVENT,
    query=mode_query("EXISTS", f"SINCE({status('PICKED_UP')})",
                     "ScalarPred(PropRef(n.status), (≠ EXCEPTION))", picked_up=False),
    why="Back to the pick-up, no scan is an exception. The pick-up itself has nothing "
    "before it.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    def calm(e: Row) -> o.Truth:
        return o.negated(is_("EXCEPTION")(e))

    return scans_where(
        s, lambda ts: any(o.until(x, calm, is_("PICKED_UP")) for x in ts), True, False
    )


ONE_UNIT = "ScalarPred(PropRef(s.quantity), (= 1))"


def first_parcel_of_one_unit(s: Shop, _t: datetime) -> Any:
    """The parcel that a strategy of one path selects: all have one hop, so the
    least entity key decides (§3.3)."""
    parcel = by(s["fact_shipment_line"], "shipment_line_id")
    for line in s["fact_order_line"]:
        start = line["order_line_id"]
        found = o.least((start, p["shipment_line_id"]) for p in parcels_of(s, line))
        if any(parcel[path[-1]]["quantity"] == 1 for path in found):
            yield (start,)


ONE_PATH = {"spec": "3.3", "elements": "OrderLine ShipmentLine.quantity fulfilled_by"}

case(
    87, "TEMPORAL-MODE/mode-after-strategy", "4.1 3.3", ONE_PATH["elements"], **LINE,
    query=path_query("(OrderLine, o)", "EXISTS", FULFILLED, f"EVENTUALLY, {ONE_UNIT}",
                     "o.order_line_id").replace("EXISTS, ALL", "EXISTS, SHORTEST"),
    why="The strategy selects S1 for L1, and the mode reads that path only. The parcel "
    "of one unit, S2, is not seen.",
)(first_parcel_of_one_unit)  # fmt: skip

reject(
    88, "TEMPORAL-MODE/past-without-time", "Category child_of",
    """Anchor(Category, k)
Where: PathPred(k, Repeat(BridgeHop(Category, 'child_of', Category, node_alias = a),
                          1, UNBOUNDED),
                EXISTS, ALL, ONCE, ScalarPred(PropRef(a.name), (= 'Shoes')))
GroupBy: [ k.category_id ]""",
    "a past mode needs a time-ordered path",
    "`child_of` is structural. A parent does not come before or after its child.",
)  # fmt: skip
reject(
    89, "TEMPORAL-MODE/forall-since", SCANS,
    mode_query("FORALL", f"SINCE({status('PICKED_UP')})", status("IN_TRANSIT"),
               picked_up=False),
    "FORALL is not combined with ONCE or SINCE",
    "Its dual needs a past-time GLOBALLY, which the language does not have.",
)  # fmt: skip


@case(
    90, "TEMPORAL-MODE/composed-repeat", "4.1", f"ShipmentLine {SCANS} tracked_by",
    "shipment_line_id:text", keys="shipment_line_id",
    query=path_query(
        "(ShipmentLine, s)", "EXISTS",
        "Compose(BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent),\n"
        f"                        Repeat({NEXT_SCAN}, 0, UNBOUNDED))",
        f"EVENTUALLY, {status('EXCEPTION')}", "s.shipment_line_id",
    ),
    why="Some scan of the parcel is an exception, whether or not another came first.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for parcel in s["fact_shipment_line"]:
        whole = [
            [e, *x] for e in scans_of(s, parcel) for x in scan_traces(s, e) or [[]]
        ]
        if any(o.eventually(x, is_("EXCEPTION")) for x in whole):
            yield (parcel["shipment_line_id"],)


# --------------------------------------------------------------------------
# Monitors
# --------------------------------------------------------------------------


def monitor_query(more: str) -> str:
    return f"""Anchor(ShipmentLine, s)
GroupBy: [ s.shipment_line_id ]
Agg: verdict := Monitor(LIVENESS({status("DELIVERED")}),
       Compose(BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent),
               Repeat({NEXT_SCAN}, 0, UNBOUNDED)){more})"""


def verdicts(s: Shop, expired: Callable[[Row], bool]) -> Any:
    for p in s["fact_shipment_line"]:
        arrived = any(e["status"] == "DELIVERED" for e in scans_of(s, p))
        late = "VIOLATED" if expired(p) else "UNDETERMINED"
        yield p["shipment_line_id"], "SATISFIED" if arrived else late


@case(
    91, "MONITOR/undetermined", "4.1", f"ShipmentLine {SCANS} tracked_by",
    "shipment_line_id:text verdict:text", keys="shipment_line_id",
    query=monitor_query(""),
    why="S7 and S8 may still arrive. While the log is open, not yet is not never.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return verdicts(s, lambda p: False)


@case(
    92, "MONITOR/deadline-expired", "4.1", f"ShipmentLine.due_at {SCANS} tracked_by",
    "shipment_line_id:text verdict:text", keys="shipment_line_id", at="2024-06-06",
    query=monitor_query(", deadline = (s.due_at, 0 days)"),
    why="S7 was due on 2024-05-08 and τ is later. S8 is due on 2024-06-09 and may still "
    "arrive in time.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return verdicts(s, lambda p: t > p["due_at"])


# --------------------------------------------------------------------------
# Repetition
# --------------------------------------------------------------------------

PARENT = "BridgeHop(Category, 'child_of', Category)"
BACKUP = "BridgeHop(Warehouse, 'backed_up_by', Warehouse)"
ABOVE = {"columns": "category_id:text", "keys": "category_id"}


def ancestors_query(low: int, high: str, start: str = "K4") -> str:
    return f"""Anchor(Category, k)
PathJoin(k, Repeat({PARENT}, {low}, {high}), a)
Where: ScalarPred(PropRef(k.category_id), (= '{start}'))
GroupBy: [ a.category_id ]"""


def child_of(s: Shop) -> list[tuple[str, str]]:
    rows = s["dim_category"]
    return [(k["category_id"], k["parent_id"]) for k in rows if k["parent_id"]]


def above(s: Shop, low: int, high: int | None = None) -> list[tuple[str]]:
    return [(p.end,) for p in o.instances(child_of(s), "K4", low, high)]


@case(
    93, "REPEAT/ancestors", "3.2", "Category child_of", **ABOVE,
    query=ancestors_query(1, "UNBOUNDED"),
    why="Hiking boots are boots, shoes and all products.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return above(s, 1)


@case(
    94, "REPEAT/exact-depth", "3.2", "Category child_of", **ABOVE,
    query=ancestors_query(2, "2"),
    why="Two levels above hiking boots are shoes, and nothing else.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return above(s, 2, 2)


@case(
    95, "REPEAT/zero-iterations", "3.2", "Category child_of", **ABOVE,
    query=ancestors_query(0, "UNBOUNDED"),
    why="With min = 0 the instance of no hop is the start itself.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return above(s, 0)


def backups(number: int, slug: str, bounds: str, mode: str, why: str,
            high: int | None = None) -> None:  # fmt: skip
    def answer(s: Shop, t: datetime) -> Any:
        rows = s["dim_warehouse"]
        edges = [(w["warehouse_id"], w["backup_id"]) for w in rows if w["backup_id"]]
        paths = o.instances(edges, "W1", 1, high, mode)
        return [(w, len(p)) for w, p in o.grouped(paths, lambda p: p.end).items()]

    query = f"""Anchor(Warehouse, w)
PathJoin(w, Repeat({BACKUP}, {bounds}, mode = {mode}), x)
Where: ScalarPred(PropRef(w.warehouse_id), (= 'W1'))
GroupBy: [ x.warehouse_id ]
Agg: paths := COUNT(x, over = PATHS)"""
    case(number, f"REPEAT/{slug}", "3.2", "Warehouse backed_up_by",
         "warehouse_id:text paths:integer", keys="warehouse_id", query=query,
         why=why)(answer)  # fmt: skip


backups(
    96, "cycle-simple", "1, UNBOUNDED", "SIMPLE",
    "W1 and W2 back each other up. SIMPLE does not come back to W1.",
)  # fmt: skip
backups(
    97, "cycle-trail", "1, UNBOUNDED", "TRAIL",
    "TRAIL may come back to W1, by the edge it had not used, and then stops.",
)  # fmt: skip
backups(
    98, "walk-bounded", "1, 4", "WALK",
    "WALK goes round: of the walks of 1 to 4 hops, two end in each warehouse.", 4,
)  # fmt: skip


@case(
    99, "REPEAT/roll-up", "3.2",
    "OrderLine.revenue Product Category ordered_in classified_in child_of",
    "category_id:text revenue:decimal", keys="category_id",
    query=f"""Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'ordered_in', Product), p)
PathJoin(p, BridgeHop(Product, 'classified_in', Category), k)
PathJoin(k, Repeat({PARENT}, 0, UNBOUNDED), a)
GroupBy: [ a.category_id ]
Agg: revenue := SUM(o.revenue)""",
    why="A sale counts once under its own category and under each one above. The gift "
    "wrap has no category and is in none.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    under = [
        {**line, "above": path.end}
        for line in lines(s)
        if line["category_id"]
        for path in o.instances(child_of(s), line["category_id"], 0, None)
    ]
    return table(summed(under, "above", "revenue"))


reject(
    100, "REPEAT/bounds", "Category child_of", ancestors_query(3, "2"),
    "R2", "At least three and at most two hops: no path can match.",
)  # fmt: skip
reject(
    101, "REPEAT/nested", "Category child_of",
    ancestors_query(1, "UNBOUNDED").replace(PARENT, f"Repeat({PARENT}, 1, 2)"),
    "R3", "One repetition says everything that two would.",
)  # fmt: skip
reject(
    102, "REPEAT/walk-unbounded", "Warehouse backed_up_by",
    f"""Anchor(Warehouse, w)
PathJoin(w, Repeat({BACKUP}, 1, UNBOUNDED, mode = WALK), x)
GroupBy: [ x.warehouse_id ]
Agg: paths := COUNT(x, over = PATHS)""",
    "R4", "W1 and W2 form a cycle, which has infinitely many walks.",
)  # fmt: skip


@case(
    103, "REPEAT/depth", "3.2", "Category child_of",
    "category_id:text levels:integer", keys="category_id",
    query="""Anchor(Category, k)
PathJoin(k, Repeat(BridgeHop(Category, 'child_of', Category), 1, UNBOUNDED,
                   depth_alias = lvl), a)
GroupBy: [ k.category_id ]
Agg: levels := MAX(lvl)""",
    why="The number of hops to the top. K1 is the top: it has no path, and no row.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for k in s["dim_category"]:
        depths = [
            len(p.hops) for p in o.instances(child_of(s), k["category_id"], 1, None)
        ]
        if depths:
            yield k["category_id"], max(depths)


@case(
    104, "REPEAT/two-hop-body", "3.2", "Category child_of",
    "category_id:text name:text", keys="category_id",
    query=f"""Anchor(Category, k)
PathJoin(k, Repeat(Compose({PARENT},
                           {PARENT}), 1, UNBOUNDED), a)
GroupBy: [ k.category_id, a.name ]""",
    why="The body is two hops, so only even distances match: boots reach the top, and "
    "hiking boots reach shoes.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    names = {k["category_id"]: k["name"] for k in s["dim_category"]}
    for start in names:
        for p in o.instances(child_of(s), start, 2, None):
            if len(p.hops) % 2 == 0:
                yield start, names[p.end]


@case(
    105, "REPEAT/hierarchy-at-instant", "3.2", "Category child_of", **ABOVE,
    at="2024-02-15", fixture="variant/dated-hierarchy",
    query="-- `child_of` is held in a table with a validity window\n"
    + ancestors_query(1, "UNBOUNDED"),
    why="Until March hiking boots were filed under bags. Each hop follows the edges "
    "valid at τ.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    edges = [(b["category_id"], b["parent_id"]) for b in s["bridge_category_parent"]
             if o.valid(b, t)]  # fmt: skip
    return [(p.end,) for p in o.instances(edges, "K4", 1, None)]


# --------------------------------------------------------------------------
# Strategies, promotion, signatures, graph measures
# --------------------------------------------------------------------------


def one_path(number: int, slug: str, strategy: str, why: str) -> None:
    query = path_query(
        "(OrderLine, o)", "EXISTS", FULFILLED, ONE_UNIT, "o.order_line_id"
    )
    case(number, f"STRATEGY/{slug}", "3.3", ONE_PATH["elements"], **LINE, why=why,
         query=query.replace("EXISTS, ALL", f"EXISTS, {strategy}"),
         )(first_parcel_of_one_unit)  # fmt: skip


one_path(
    106, "shortest-tie", "SHORTEST",
    "Both paths of L1 have one hop, and S1 has the lesser key. It holds two units.",
)  # fmt: skip

TRACKED = "BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent, node_alias = e)"


def arrivals(number: int, slug: str, strategy: str, why: str, k: int | None) -> None:
    def answer(s: Shop, t: datetime) -> Any:
        scan = by(s["fact_delivery_event"], "event_id")
        for p in s["fact_shipment_line"]:
            paths = [(p["shipment_line_id"], e["event_id"]) for e in scans_of(s, p)]
            kept = o.least(paths, k) if k else paths
            if any(scan[path[-1]]["status"] == "DELIVERED" for path in kept):
                yield (p["shipment_line_id"],)

    query = path_query(
        "(ShipmentLine, s)", "EXISTS", TRACKED,
        "ScalarPred(PropRef(e.status), (= DELIVERED))", "s.shipment_line_id",
    ).replace("EXISTS, ALL", f"EXISTS, {strategy}")  # fmt: skip
    case(number, f"STRATEGY/{slug}", "3.3", "ShipmentLine DeliveryEvent.status tracked_by",
         "shipment_line_id:text", keys="shipment_line_id", query=query,
         why=why)(answer)  # fmt: skip


arrivals(
    107, "k-shortest", "K_SHORTEST(2)",
    "Of the scans of a parcel, all one hop away, the two with the least keys are kept. "
    "S1, S2 and S4 have their arrival later in that order.", 2,
)  # fmt: skip
arrivals(
    108, "all", "ALL", "Every scan is read, so every parcel that arrived qualifies.", None
)  # fmt: skip
one_path(
    109, "lightest-unweighted", "MIN_WEIGHT",
    "`fulfilled_by` has no weight, so each hop counts 1 and the tie of L1 is broken by "
    "its keys, as under SHORTEST.",
)  # fmt: skip
reject(
    110, "STRATEGY/k-zero", ONE_PATH["elements"],
    path_query("(OrderLine, o)", "EXISTS", FULFILLED, ONE_UNIT, "o.order_line_id").replace(
        "EXISTS, ALL", "EXISTS, K_SHORTEST(0)"
    ),
    "K_SHORTEST k ≥ 1", "The strategy would select no path at all.",
)  # fmt: skip


@case(
    111, "STRATEGY/lightest-weighted", "3.3", "Warehouse.name route_to.weight",
    "warehouse_id:text", keys="warehouse_id",
    query="""Anchor(Warehouse, w)
Where: PathPred(w,
         Compose(BridgeHop(Warehouse, 'route_to', Warehouse, node_alias = m),
                 BridgeHop(Warehouse, 'route_to', Warehouse, node_alias = x)),
         EXISTS, MIN_WEIGHT, ScalarPred(PropRef(m.name), (= 'Hill')))
GroupBy: [ w.warehouse_id ]""",
    why="From W1 two routes of two legs lead to W4: 5.0 hours by the port and 3.5 by "
    "the hill. By length alone they tie, and the port has the lesser key.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    hours = {
        (r["from_id"], r["to_id"]): r["hours"] for r in s["bridge_warehouse_route"]
    }
    names = {w["warehouse_id"]: w["name"] for w in s["dim_warehouse"]}

    def weight(p: tuple[Any, ...]) -> float:
        return sum(hours[hop] for hop in zip(p, p[1:]))

    for start in names:
        routes = [p.nodes for p in o.instances(list(hours), start, 2, 2, "WALK")]
        if any(names[p[1]] == "Hill" for p in o.least(routes, weight=weight)):
            yield (start,)


@case(
    112, "PROMOTE/promoted-measure", "3.5",
    "OrderLine.revenue ShipmentLine Carrier.name fulfilled_by carries",
    "name:text revenue:decimal", keys="name",
    query="""Anchor(OrderLine, o)
Where: PathPred(o,
         Compose(BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine, node_alias = s),
                 VerbHop⁻¹(ShipmentLine, 'carries', Carrier, node_alias = k)),
         EXISTS, SHORTEST, promote = true, ScalarPred(PropRef(k.carrier_id), IS_NOT_NULL))
GroupBy: [ k.name ]
Agg: revenue := SUM(o.revenue)""",
    why="The path selected for a line gives its carrier to the rest of the query. A line "
    "has one such path, so its revenue is under one carrier.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    names = {k["carrier_id"]: k["name"] for k in s["dim_carrier"]}
    parcel = by(s["fact_shipment_line"], "shipment_line_id")
    chosen = []
    for line in s["fact_order_line"]:
        paths = ((line["order_line_id"], p["shipment_line_id"], p["carrier_id"])
                 for p in parcels_of(s, line))  # fmt: skip
        for path in o.least(paths):
            chosen.append({**line, "carrier": names[parcel[path[1]]["carrier_id"]]})
    return table(summed(chosen, "carrier", "revenue"))


@case(
    113, "SIGNATURE/prefix", "4.1", "DeliveryEvent followed_by", **EVENT,
    query=f"""Anchor(DeliveryEvent, e)
PathJoin(e, {ONWARD}, n)
Where: SignaturePred(n, ['followed_by', 'followed_by'], PREFIX)
GroupBy: [ e.event_id ]""",
    why="The path has at least two hops, so the scan is followed by two others.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return scans_where(s, lambda ts: any(len(x) >= 2 for x in ts), picked_up=False)


@case(
    114, "GRAPH-ALGORITHM/degree", "4.2", "Supplier supplied_by",
    "supplier_id:text products:integer", keys="supplier_id", at="2024-02-15",
    query="""Anchor(Supplier, f)
GroupBy: [ f.supplier_id ]
Agg: products := NodeExpr(DEGREE(IN), f)""",
    why="`supplied_by` is the only edge type that enters a supplier, so the in-degree is "
    "the number of products it supplies at τ. F2 starts in April and has 0.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    now = [f for _, f in supplied(s, t)]
    return [(f["supplier_id"], now.count(f["supplier_id"])) for f in s["dim_supplier"]]


@case(
    115, "GRAPH-ALGORITHM/reachable", "4.2 3.4", "Category child_of",
    "category_id:text under:boolean", keys="category_id",
    query="""CrossJoin(Anchor(Category, k), Anchor(Category, a))
Where: AND(ScalarPred(PropRef(k.category_id), (= 'K4')),
           ScalarPred(PropRef(a.category_id), (≠ 'K4')))
GroupBy: [ a.category_id ]
Agg: under := PairExpr(REACHABLE, k, a)""",
    why="Every category but bags is above hiking boots.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    found = {p.end for p in o.instances(child_of(s), "K4", 1, None)}
    others = [k["category_id"] for k in s["dim_category"] if k["category_id"] != "K4"]
    return [(k, k in found) for k in others]


# --------------------------------------------------------------------------
# Bands
# --------------------------------------------------------------------------

_REVENUE = "ScalarPred(AggRef(revenue), (> 100))"
_PLACE = "ScalarPred(WinRef(place), (<= 2))"
_ANY_PARCEL = f"PathPred(o, {FULFILLED},\n                EXISTS, ALL, {ONE_UNIT})"


def band(number: int, slug: str, clause: str, rule: str, why: str) -> None:
    clauses = {
        "Where": "", "GroupBy": "[ p.product_id ]", "Agg": "revenue := SUM(o.revenue)",
        "Having": "", "Window": "place := RANK() OVER (ORDER BY revenue DESC)",
        "Qualify": "",
    }  # fmt: skip
    name, _, text = clause.partition(": ")
    body = "\n".join(f"{k}: {v}" for k, v in {**clauses, name: text}.items() if v)
    reject(number, f"BANDS/{slug}", "OrderLine.revenue Product ordered_in",
           f"{PRODUCT_LINES}\n{body}", rule, why)  # fmt: skip


band(
    116, "aggregate-in-where", f"Where: {_REVENUE}", "Where reads PropRef only",
    "Where runs before there is any aggregate.",
)  # fmt: skip
band(
    117, "window-in-where", f"Where: {_PLACE}", "Where reads PropRef only",
    "Where runs before there is any rank.",
)  # fmt: skip
band(
    118, "property-in-having", "Having: ScalarPred(PropRef(o.revenue), (> 100))",
    "Having reads AggRef only", "After the GroupBy a group has many lines, and no one "
    "revenue.",
)  # fmt: skip
band(
    119, "path-in-having", f"Having: {_ANY_PARCEL}", "Having takes no PathPred",
    "A group is not a node, so no path starts from it.",
)  # fmt: skip
band(
    120, "window-in-having", f"Having: {_PLACE}", "Having reads AggRef only",
    "Having runs before the ranking.",
)  # fmt: skip
band(
    121, "aggregate-in-qualify", f"Qualify: {_REVENUE}", "Qualify reads WinRef only",
    "The condition on an aggregate belongs in Having.",
)  # fmt: skip
band(
    122, "path-in-qualify", f"Qualify: {_ANY_PARCEL}", "Qualify takes no PathPred",
    "A ranked row is not a node, so no path starts from it.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Ranking
# --------------------------------------------------------------------------


@case(
    123, "RANKING/top-per-group", "5.2.3", "Customer OrderLine.revenue placed",
    "customer_id:text order_line_id:text revenue:decimal place:integer",
    keys="customer_id", at="2024-03-31",
    query=f"""{CUSTOMER_LINES}
GroupBy: [ c.customer_id, o.order_line_id ]
Agg: revenue := SUM(o.revenue)
Window: place := ROW_NUMBER() OVER (PARTITION BY c.customer_id ORDER BY revenue DESC)
Qualify: ScalarPred(WinRef(place), (= 1))""",
    why="The largest line of each customer who bought. No customer has two equal ones.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for customer, rows in o.grouped(
        s["fact_order_line"], lambda r: r["customer_id"]
    ).items():
        best = max(rows, key=lambda r: r["revenue"])
        yield customer, best["order_line_id"], best["revenue"], 1


@case(
    124, "RANKING/rank-ties", "5.2.3", "OrderLine.revenue",
    "order_line_id:text revenue:decimal place:integer", keys="order_line_id",
    query="""Anchor(OrderLine, o)
Where: ScalarPred(PropRef(o.revenue), (>= 60))
GroupBy: [ o.order_line_id ]
Agg: revenue := SUM(o.revenue)
Window: place := RANK() OVER (ORDER BY revenue DESC)""",
    why="L3 and L5 both have 91.00 and share the second place. The next one is fourth.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    rows = [r for r in s["fact_order_line"] if r["revenue"] >= 60]
    values = [r["revenue"] for r in rows]
    return list(zip((r["order_line_id"] for r in rows), values, o.ranks(values)))


@case(
    125, "RANKING/running-total", "5.2.3", "OrderLine.revenue Product ordered_in",
    "product_id:text order_line_id:text revenue:decimal so_far:decimal",
    keys="order_line_id",
    query=f"""{PRODUCT_LINES}
GroupBy: [ p.product_id, o.order_line_id ]
Agg: revenue := SUM(o.revenue)
Window: so_far := RunningAgg(SUM, revenue, partition = [p.product_id],
                             order = [(o.order_line_id, ASC)])""",
    why="The total starts again for each product.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    for product, rows in o.grouped(lines(s), lambda r: r["product_id"]).items():
        ordered = sorted(rows, key=lambda r: r["order_line_id"])
        for i, r in enumerate(ordered):
            so_far = o.total(x["revenue"] for x in ordered[: i + 1])
            yield product, r["order_line_id"], r["revenue"], so_far


@case(
    126, "RANKING/previous-value", "5.2.3", "OrderLine.revenue Date.month ordered_on",
    "month:text revenue:decimal before:decimal", keys="month",
    query="""Anchor(Date, d)
PathJoin(d, VerbHop(Date, 'ordered_on', OrderLine), o)
GroupBy: [ d.month ]
Agg: revenue := SUM(o.revenue)
Window: before := LAG(revenue, 1) OVER (ORDER BY d.month)""",
    why="LAG reads the previous row, and April has none: before May comes March. The "
    "first month has nothing before it, which is NULL.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    months = o.grouped(s["fact_order_line"], lambda r: f"{r['ordered_on']:%Y-%m}")
    before = None
    for month in sorted(months):
        revenue = o.total(r["revenue"] for r in months[month])
        yield month, revenue, before
        before = revenue


@case(
    127, "RANKING/rank-of-aggregate", "5.2.3", REGION_PARTS,
    "region:text revenue:decimal place:integer", keys="region",
    query=f"""{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)
Window: place := RANK() OVER (ORDER BY revenue DESC)""",
    why="The rank reads the sums of AB-SEM-027.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    rows = revenue_by_event_region(s)
    return [(*r, n) for r, n in zip(rows, o.ranks([r[1] for r in rows]))]


reject(
    128, "RANKING/consumed-alias", "OrderLine.revenue Product ordered_in",
    f"""{PRODUCT_LINES}
GroupBy: [ p.product_id ]
Agg: revenue := SUM(o.revenue)
Window: place := ROW_NUMBER() OVER (ORDER BY o.revenue DESC)""",
    "Band 3 reads no consumed alias",
    "At the grain of a product there is no line left to read.",
)  # fmt: skip

# --------------------------------------------------------------------------
# Questions combined
# --------------------------------------------------------------------------

_LEAF = {
    "placed": ("OrderLine", "o"),
    "returned": ("ReturnLine", "r"),
}


def leaf(name: str, verb: str, where: str = "") -> str:
    """The customers with a fact of one kind, as a question of the algebra."""
    fact, alias = _LEAF[verb]
    clause = f"\n      Where: ScalarPred({where})" if where else ""
    return f"""{name} := Anchor(Customer, c)
      PathJoin(c, VerbHop(Customer, '{verb}', {fact}), {alias}){clause}
      GroupBy: [ c.customer_id ]"""


BUYERS, RETURNERS = leaf("Q1", "placed"), leaf("Q2", "returned")


def of_customers(s: Shop, since: datetime = datetime.min) -> tuple[set[str], set[str]]:
    return set(bought(s, "customer_id", since)), set(gave_back(s, "customer_id", since))


@case(
    129, "ALGEBRA/union", "8.13", BUY_RETURN, **WHO,
    query=f"""{leaf("Q1", "placed", "PropRef(o.ordered_at), (>= '2024-04-01')")}
{leaf("Q2", "returned", "PropRef(r.returned_at), (>= '2024-04-01')")}
Q1 UNION Q2""",
    why="C1 bought and returned since April, and is there once: UNION is of sets.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    buyers, returners = of_customers(s, _APRIL)
    return [(c,) for c in sorted(buyers | returners)]


@case(
    130, "ALGEBRA/intersect", "8.13", BUY_RETURN, **WHO,
    query=f"{BUYERS}\n{RETURNERS}\nQ1 INTERSECT Q2",
    why="C1, C5 and C6 are in both answers.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    buyers, returners = of_customers(s)
    return [(c,) for c in sorted(buyers & returners)]


@case(
    131, "ALGEBRA/except", "8.13", BUY_RETURN, **WHO,
    query=f"{BUYERS}\n{RETURNERS}\nQ1 EXCEPT Q2",
    why="C2 and C3 bought and never returned. C4 never bought.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    buyers, returners = of_customers(s)
    return [(c,) for c in sorted(buyers - returners)]


@case(
    132, "ALGEBRA/join", "8.13", BUY_RETURN_P,
    "product_id:text brand:text bought:decimal brand_bought:decimal", keys="product_id",
    query=f"""Q1 := {PRODUCT_LINES}
      GroupBy: [ p.product_id, p.brand ]
      Agg: bought := SUM(o.revenue)
Q2 := {PRODUCT_LINES}
      GroupBy: [ p.brand ]
      Agg: brand_bought := SUM(o.revenue)
Q1 JOIN Q2 ON brand""",
    why="Each product next to the total of its brand: two questions at two grains. The "
    "key that joins them is one column.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    brand = {p["product_id"]: p["brand"] for p in s["dim_product"]}
    brands = summed(lines(s), "brand", "revenue")
    for product, (v,) in summed(lines(s), "product_id", "revenue").items():
        yield product, brand[product], v, brands[brand[product]][0]


@case(
    133, "ALGEBRA/disjoint", "8.13", "Customer OrderLine.unit_price placed",
    "customer_id:text", at="2024-03-31",
    query=f"""{leaf("Q1", "placed", "PropRef(o.unit_price), (< 1)")}
{leaf("Q2", "placed", "PropRef(o.unit_price), (= 30)")}
Q1 INTERSECT Q2""",
    why="C1 bought the gift wrap, and C3 and C6 the tote. Nobody bought both.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    rows = s["fact_order_line"]
    cheap = {r["customer_id"] for r in rows if r["unit_price"] < 1}
    tote = {r["customer_id"] for r in rows if r["unit_price"] == 30}
    return [(c,) for c in sorted(cheap & tote)]


# --------------------------------------------------------------------------
# Added after the first run
# --------------------------------------------------------------------------


@case(
    134, "VALIDITY/path-condition", "2.6 5.1", "Product Supplier supplied_by",
    "product_id:text", keys="product_id",
    query="""Anchor(Product, p)
Where: PathPred(p, BridgeHop(Product, 'supplied_by', Supplier, node_alias = f),
         EXISTS, ALL, ScalarPred(PropRef(f.supplier_id), (= 'F1')))
GroupBy: [ p.product_id ]""",
    why="F1 supplied P1 until April. At τ that edge is not valid, so it is no path, and "
    "only P2 has F1 as a supplier (#300).",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(p,) for p, f in supplied(s, t) if f == "F1"]


@case(
    135, "VALIDITY/join-at-another-instant", "2.6 5.1", "Product Supplier supplied_by",
    "product_id:text supplier_id:text", keys="product_id supplier_id",
    query="""Anchor(Product, p)
PathJoin(p, TemporalJoin(BridgeHop(Product, 'supplied_by', Supplier),
                         as_of = '2024-01-31'), f)
GroupBy: [ p.product_id, f.supplier_id ]""",
    why="The contracts of January, asked in June. The instant of a TemporalJoin replaces "
    "τ for its join only: F1 still supplied P1.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return supplied(s, datetime(2024, 1, 31))


reject(
    136, "RANKING/rank-without-order", REGION_PARTS,
    f"""{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)
Window: place := RankFn(RANK, partition = [], order = [])""",
    "a rank function needs an order",
    "Nothing says which region comes first.",
)  # fmt: skip


reject(
    137, "RANKING/no-groups", REGION_PARTS,
    f"""{LINE_CUSTOMER}
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)
Window: part := RankFn(NTILE(0), partition = [], order = [revenue DESC])""",
    "NTILE n ≥ 1",
    "The regions cannot be cut into zero groups.",
)  # fmt: skip
