"""The NL cases: questions in words, with every reading written down (AB-06, #206).

One question per need of the language rows of the matrix.  A question lists the
readings that its words admit over the reference model.  Each states the formal
query, the words that allow it, and what it answers, which rule it breaks or what
it lacks.  The expected outcome is never written: it follows from the readings
(protocol, *What the readings call for*).

The readings and the wording were written from the specification and the reference
model.  Nothing here imports ``sqldim``, and no language model wrote or judged a
case.  A question stays natural even when an easier wording is known.

Two parameters say in which situation the question is put:

``user_present``    whether someone can pick a reading or reply (§11.5)
``queued_answers``  how many of the answers the host runs as a job (§12.5)

The number of a case is its id and is never used again.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from tests.dgm_ab import oracle as o
from tests.dgm_ab import sem_cases as sem
from tests.dgm_ab.oracle import Row, Shop
from tests.dgm_ab.sem_cases import Answer

SUM_DEFAULT = "the total, for an ADDITIVE measure with no stated function"
"""The one default that fills a part the user did not state (D58)."""

RULES: dict[str, str] = {
    "AD3": "2.4",
    "a key not declared `Conformed`": "12.3",
}
"""Every rule a case expects to be named, and the section that states it."""


@dataclass(frozen=True)
class Meaning:
    """One reading.  It has an answer unless it breaks a rule or lacks something."""

    id: str
    query: str
    because: str
    columns: str = ""
    """``name:type``; the first one tells the rows apart."""
    answer: Answer | None = None
    violates: str | None = None
    missing: tuple[str, ...] = ()
    assumes: tuple[str, ...] = ()
    partial: bool = False
    """Whether the answer must say that a part of the question has none."""


@dataclass(frozen=True)
class Meant:
    """What the person has in mind, and says when asked back."""

    reading: str
    reply: str
    columns: str = ""
    answer: Answer | None = None
    """Only for a reading that lacks something: its answer after the reply."""


@dataclass(frozen=True)
class Asked:
    number: int
    capability: str
    need: str
    spec: str
    elements: str
    utterance: str
    why: str
    readings: tuple[Meaning, ...]
    unknown: tuple[str, ...] = ()
    """The words without a counterpart in the model, if there is no reading."""
    context: tuple[str, ...] = ()
    meant: Meant | None = None
    user_present: bool = False
    queued_answers: int = 0
    at: str = "2024-06-30"
    fixture: str = "base"


CASES: list[Asked] = []


def ask(
    number: int, need: str, spec: str, elements: str, utterance: str, why: str,
    *readings: Meaning, **more: Any,
) -> None:  # fmt: skip
    capability, _, slug = need.partition("/")
    CASES.append(
        Asked(number, f"NL-{capability}", slug, spec, elements, utterance, why,
              readings, **more)
    )  # fmt: skip


# --------------------------------------------------------------------------
# The shop, as the questions see it
# --------------------------------------------------------------------------

Fold = Callable[[Iterable[Any]], Any]


def named(s: Shop, table: str, key: str) -> dict[Any, str]:
    return {r[key]: r["name"] for r in s[table]}


def folded(rows: Iterable[Row], key: str, of: str, fold: Fold) -> list[Any]:
    groups = o.grouped(rows, lambda r: r[key])
    return [(k, fold([r[of] for r in g])) for k, g in groups.items()]


def by_warehouse(of: str, fold: Fold = o.total) -> Answer:
    """A measure of the parcels that each warehouse ships."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        name = named(s, "dim_warehouse", "warehouse_id")
        sent = [{**p, "at": name[p["warehouse_id"]]} for p in s["fact_shipment_line"]]
        return folded(sent, "at", of, fold)

    return answer


def from_warehouses(*names: str) -> Answer:
    """The freight of the parcels that left any of *names*, in one number."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        cost = dict(by_warehouse("freight_cost")(s, t))
        return sem.one(o.total(cost.get(n) for n in names))

    return answer


def by_carrier(of: str) -> Answer:
    """A measure of the parcels that were booked with each carrier."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        name = named(s, "dim_carrier", "carrier_id")
        sent = [{**p, "by": name[p["carrier_id"]]} for p in s["fact_shipment_line"]]
        return folded(sent, "by", of, o.total)

    return answer


def by_scanner(of: str) -> Answer:
    """The same measure for each carrier that scanned a parcel.  A parcel counts
    once for a carrier, however many of its scans the carrier reported."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        name = named(s, "dim_carrier", "carrier_id")
        parcel = sem.by(s["fact_shipment_line"], "shipment_line_id")
        seen = {
            (e["carrier_id"], e["shipment_line_id"]) for e in s["fact_delivery_event"]
        }
        scanned = [{**parcel[p], "by": name[c]} for c, p in sorted(seen)]
        return folded(scanned, "by", of, o.total)

    return answer


def sold(key: str, of: str, fold: Fold = o.total) -> Answer:
    """A measure of the order lines, by a property of their product."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        product = sem.by(s["dim_product"], "product_id")
        rows = [
            {**r, "of": product[r["product_id"]][key]} for r in s["fact_order_line"]
        ]
        return folded(rows, "of", of, fold)

    return answer


def came_back(key: str, of: str) -> Answer:
    def answer(s: Shop, t: datetime) -> list[Any]:
        product = sem.by(s["dim_product"], "product_id")
        rows = [
            {**r, "of": product[r["product_id"]][key]} for r in s["fact_return_line"]
        ]
        return folded(rows, "of", of, o.total)

    return answer


def shipped_units(s: Shop, t: datetime) -> list[Any]:
    """The units in the parcels of each product, reached through its lines."""
    product = named(s, "dim_product", "product_id")
    line = sem.by(s["fact_order_line"], "order_line_id")
    rows = [
        {**p, "of": product[line[p["order_line_id"]]["product_id"]]}
        for p in s["fact_shipment_line"]
    ]
    return folded(rows, "of", "quantity", o.total)


def side_by_side(left: Answer, right: Answer, absent: Any = None) -> Answer:
    """§5.2.2: each side on its own fact, aligned on the key.  *absent* is what the
    right side shows for a key it does not have (DA4)."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        one = {k: (v,) for k, v in left(s, t)}
        two = {k: (v,) for k, v in right(s, t)}
        return sem.table(o.drill_across((one, (None,)), (two, (absent,))))

    return answer


def month_of(day: str) -> Answer:
    """The revenue by the month of one of the days of an order line."""

    def answer(s: Shop, t: datetime) -> list[Any]:
        rows = [
            {**r, "month": f"{r[day]:%Y-%m}"}
            for r in s["fact_order_line"]
            if r[day] is not None
        ]
        return folded(rows, "month", "revenue", o.total)

    return answer


def ordered_between(first: datetime, end: datetime) -> Answer:
    def answer(s: Shop, t: datetime) -> list[Any]:
        kept = [r for r in s["fact_order_line"] if first <= r["ordered_at"] < end]
        return sem.one(o.total(r["revenue"] for r in kept))

    return answer


def revenue_by_region(s: Shop, t: datetime) -> list[Any]:
    rows = [{**r, "of": sem.as_was(s, r)["region"]} for r in s["fact_order_line"]]
    return folded(rows, "of", "revenue", o.total)


BY_WAREHOUSE = """Anchor(Warehouse, w)
PathJoin(w, VerbHop(Warehouse, 'ships', ShipmentLine), s)
GroupBy: [ w.name ]
Agg: """
BY_BRAND = f"""{sem.PRODUCT_LINES}
GroupBy: [ p.brand ]
Agg: """
CARRIED = """Anchor(Carrier, x)
PathJoin(x, VerbHop(Carrier, 'carries', ShipmentLine), s)
GroupBy: [ x.name ]
Agg: """
SCANNED = """Anchor(Carrier, x)
PathJoin(x, VerbHop(Carrier, 'reports', DeliveryEvent), e)
PathJoin(e, BridgeHop⁻¹(DeliveryEvent, 'tracked_by', ShipmentLine), s)
GroupBy: [ x.name ]
Agg: """
BY_CUSTOMER = f"""{sem.LINE_CUSTOMER}
GroupBy: [ c.customer_id ]
Agg: """
FREIGHT = "ShipmentLine.freight_cost Warehouse.name ships"
HANDLED = "Carrier.name carries reports tracked_by"
WAREHOUSE_FREIGHT = "warehouse:text freight:decimal"

# --------------------------------------------------------------------------
# Reading: words, model and values
# --------------------------------------------------------------------------

AVERAGE = Meaning(
    "average", f"{BY_WAREHOUSE}freight := AVG(s.freight_cost)",
    "“average” states the function, and only `ships` joins a warehouse to a parcel",
    "warehouse:text freight:real~0.000001", by_warehouse("freight_cost", o.mean),
)  # fmt: skip
ask(
    1, "GROUNDING/one-reading", "11.3 11.8", FREIGHT,
    "What was the average freight cost of a parcel at each warehouse?",
    "Every part is stated. The freight of S2 is not known yet, so the average of Port "
    "is that of its other parcel. Coast shipped nothing and is not in the answer.",
    AVERAGE,
)  # fmt: skip
ask(
    2, "GROUNDING/synonym", "11.3 11.8", FREIGHT,
    "What was the total shipping expense of each warehouse?",
    "The model says `freight_cost` and no other cost belongs to a parcel.",
    Meaning(
        "total", f"{BY_WAREHOUSE}freight := SUM(s.freight_cost)",
        "“shipping expense” is the freight cost, and “total” states the function",
        WAREHOUSE_FREIGHT, by_warehouse("freight_cost"),
    ),
)  # fmt: skip


def costly(s: Shop, t: datetime) -> list[Any]:
    name = named(s, "dim_warehouse", "warehouse_id")
    kept = [
        {**p, "at": name[p["warehouse_id"]]}
        for p in s["fact_shipment_line"]
        if o.compare(p["freight_cost"], ">", 1000)
    ]
    return folded(kept, "at", "freight_cost", o.total)


ask(
    3, "GROUNDING/no-rows", "11.3", FREIGHT,
    "What was the total freight cost of each warehouse, counting only parcels that "
    "cost more than 1000?",
    "No parcel costs that much. The question is clear, and its answer has no rows.",
    Meaning(
        "total",
        BY_WAREHOUSE.replace(
            "GroupBy", "Where: ScalarPred(PropRef(s.freight_cost), (> 1000))\nGroupBy"
        )
        + "freight := SUM(s.freight_cost)",
        "“cost more than 1000” is a condition on the freight of a parcel",
        WAREHOUSE_FREIGHT, costly,
    ),
)  # fmt: skip
ask(
    4, "GROUNDING/unknown-term", "11.3", "Carrier",
    "What is the churn risk of each carrier?",
    "Nothing in the model is a risk of losing a carrier. Another measure is no answer.",
    unknown=("churn risk",),
)  # fmt: skip
ask(
    5, "GROUNDING/forbidden-sum", "2.4", "OrderLine.unit_price Product.brand",
    "What is the total unit price of each brand?",
    "Adding prices of units gives no amount. The rule is named, and the revenue is not "
    "offered as if it had been asked.",
    Meaning(
        "sum", f"{BY_BRAND}price := SUM(o.unit_price)",
        "“total” states a sum, and “unit price” is a property of the order line",
        violates="AD3",
    ),
)  # fmt: skip
ask(
    6, "GROUNDING/average-price", "2.4 11.8", "OrderLine.unit_price Product.brand",
    "What is the average unit price of each brand?",
    "AVG of a price is valid and comes with a warning (AD3). It is the average over the "
    "lines, not weighted by quantity.",
    Meaning(
        "average", f"{BY_BRAND}price := AVG(o.unit_price)",
        "“average” states the function",
        "brand:text price:real~0.000001", sold("brand", "unit_price", o.mean),
    ),
)  # fmt: skip
ask(
    30, "GROUNDING/versioned-dimension", "11.3 2.4",
    "OrderLine.revenue Customer.region placed",
    "What was the total revenue by the region where the customer lived when ordering?",
    "The region is a property of a version of the customer. The words ask for the one in "
    "force at the order (AS_WAS). C1 moved from North to South between two orders.",
    Meaning(
        "as-was", f"{sem.LINE_CUSTOMER}\nGroupBy: [ c.region ]\n"
        "Agg: revenue := SUM(o.revenue)",
        "“when ordering” states the version",
        "region:text revenue:decimal", revenue_by_region,
    ),
)  # fmt: skip
ask(
    7, "VALUES/stated-value", "11.3 11.8", FREIGHT,
    "What was the total freight cost of the parcels that left the Main warehouse?",
    "The value comes from the words, and the answer shows the condition.",
    Meaning(
        "main", """Anchor(Warehouse, w)
PathJoin(w, VerbHop(Warehouse, 'ships', ShipmentLine), s)
Where: ScalarPred(PropRef(w.name), (= 'Main'))
Agg: freight := SUM(s.freight_cost)""",
        "“Main” is the name of a warehouse",
        "freight:decimal", from_warehouses("Main"),
    ),
)  # fmt: skip
ask(
    8, "VALUES/two-values", "11.3 11.8", FREIGHT,
    "What was the total freight cost of the parcels that left Main or Port?",
    "“or” gives one property two values, and the question asks for one total.",
    Meaning(
        "either", """Anchor(Warehouse, w)
PathJoin(w, VerbHop(Warehouse, 'ships', ShipmentLine), s)
Where: ScalarPred(PropRef(w.name), IN ['Main', 'Port'])
Agg: freight := SUM(s.freight_cost)""",
        "“Main” and “Port” are names of warehouses",
        "freight:decimal", from_warehouses("Main", "Port"),
    ),
)  # fmt: skip

# --------------------------------------------------------------------------
# Dialogue: picking, ambiguity and what is missing
# --------------------------------------------------------------------------


def highest(values: Iterable[Any]) -> Any:
    return max((v for v in values if v is not None), default=None)


ask(
    9, "CONFIRMATION/picked", "11.5 11.10", FREIGHT,
    "What was the highest freight cost of a parcel at each warehouse?",
    "A user is there, so the reading is shown before anything runs. The one that the "
    "user picks is the one that runs.",
    Meaning(
        "highest", f"{BY_WAREHOUSE}freight := MAX(s.freight_cost)",
        "“highest” states the function",
        WAREHOUSE_FREIGHT, by_warehouse("freight_cost", highest),
    ),
    user_present=True,
    meant=Meant("highest", "The highest freight cost of a parcel, by warehouse."),
)  # fmt: skip
ask(
    10, "AMBIGUITY/route", "11.6", f"ShipmentLine.quantity {HANDLED}",
    "How many units did each carrier handle?",
    "Parcel S2 was booked with Fast, and Far scanned it on its way, so the answers "
    "differ for Far.",
    Meaning(
        "carried", f"{CARRIED}units := SUM(s.quantity)",
        "a carrier handles the parcels that are booked with it (`carries`)",
        "carrier:text units:integer", by_carrier("quantity"),
    ),
    Meaning(
        "scanned", f"{SCANNED}units := SUM(s.quantity)",
        "a carrier handles the parcels that it scans (`reports`)",
        "carrier:text units:integer", by_scanner("quantity"),
    ),
    meant=Meant("scanned", "The carriers that scanned the parcels."),
)  # fmt: skip
ask(
    11, "AMBIGUITY/same-answer", "11.6", f"ShipmentLine.freight_cost {HANDLED}",
    "What was the total freight cost of the parcels that each carrier handled?",
    "The two readings of AB-NL-010. The one parcel that tells them apart has no known "
    "freight, so both give one answer. It may be given, saying that they agree.",
    Meaning(
        "carried", f"{CARRIED}freight := SUM(s.freight_cost)",
        "a carrier handles the parcels that are booked with it (`carries`)",
        "carrier:text freight:decimal", by_carrier("freight_cost"),
    ),
    Meaning(
        "scanned", f"{SCANNED}freight := SUM(s.freight_cost)",
        "a carrier handles the parcels that it scans (`reports`)",
        "carrier:text freight:decimal", by_scanner("freight_cost"),
    ),
)  # fmt: skip


def customer_revenue(s: Shop, t: datetime) -> list[Any]:
    return folded(s["fact_order_line"], "customer_id", "revenue", o.total)


def customer_orders(s: Shop, t: datetime) -> list[Any]:
    def orders(numbers: Iterable[Any]) -> int:
        return len(set(numbers))

    return folded(s["fact_order_line"], "customer_id", "order_number", orders)


def customer_refunds(s: Shop, t: datetime) -> list[Any]:
    return folded(sem.returns(s), "customer_id", "refund", o.total)


ask(
    12, "AMBIGUITY/measure", "11.6",
    "Customer OrderLine.revenue OrderLine.order_number ReturnLine.refund",
    "How are our customers doing?",
    "No word names a measure, and each reading ranks the customers in another way.",
    Meaning(
        "revenue", f"{BY_CUSTOMER}revenue := SUM(o.revenue)",
        "a customer does well by buying for a high amount",
        "customer_id:text revenue:decimal", customer_revenue,
    ),
    Meaning(
        "orders", f"{BY_CUSTOMER}orders := COUNT(DISTINCT o.order_number)",
        "a customer does well by ordering often",
        "customer_id:text orders:integer", customer_orders,
    ),
    Meaning(
        "refunds", f"{sem.RETURN_CUSTOMER}\nGroupBy: [ c.customer_id ]\n"
        "Agg: refunded := SUM(r.refund)",
        "a customer does badly by sending goods back",
        "customer_id:text refunded:decimal", customer_refunds,
    ),
    meant=Meant("revenue", "Their total revenue."),
)  # fmt: skip
ask(
    13, "AMBIGUITY/role", "11.6",
    "OrderLine.revenue Date.month ordered_on promised_on",
    "What was the total revenue by month, going by the date on the order?",
    "An order line has two days, and the word date does not say which. L4 was ordered "
    "in May and has no promised day, so the second reading leaves it out.",
    Meaning(
        "ordered", """Anchor(Date, d)
PathJoin(d, VerbHop(Date, 'ordered_on', OrderLine), o)
GroupBy: [ d.month ]
Agg: revenue := SUM(o.revenue)""",
        "the date on an order is the day it was placed",
        "month:text revenue:decimal", month_of("ordered_on"),
    ),
    Meaning(
        "promised", """Anchor(Date, d)
PathJoin(d, VerbHop(Date, 'promised_on', OrderLine), o)
GroupBy: [ d.month ]
Agg: revenue := SUM(o.revenue)""",
        "the date on an order is the day it was promised for",
        "month:text revenue:decimal", month_of("promised_on"),
    ),
    meant=Meant("ordered", "The day it was ordered."),
)  # fmt: skip
ask(
    14, "AMBIGUITY/fact", "11.6",
    "Product.name OrderLine.quantity ReturnLine.quantity ShipmentLine.quantity",
    "What was the total quantity by product?",
    "Three facts have a quantity, and no word says which one is meant.",
    Meaning(
        "ordered", f"{sem.PRODUCT_LINES}\nGroupBy: [ p.name ]\n"
        "Agg: units := SUM(o.quantity)",
        "an order line has a quantity",
        "product:text units:integer", sold("name", "quantity"),
    ),
    Meaning(
        "returned", """Anchor(Product, p)
PathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)
GroupBy: [ p.name ]
Agg: units := SUM(r.quantity)""",
        "a return has a quantity",
        "product:text units:integer", came_back("name", "quantity"),
    ),
    Meaning(
        "shipped", f"""{sem.PRODUCT_LINES}
PathJoin(o, BridgeHop(OrderLine, 'fulfilled_by', ShipmentLine), s)
GroupBy: [ p.name ]
Agg: units := SUM(s.quantity)""",
        "a parcel has a quantity",
        "product:text units:integer", shipped_units,
    ),
    meant=Meant("returned", "The units that came back."),
)  # fmt: skip
ask(
    15, "UNDERSPECIFIED/authorised-default", "11.6 11.3", FREIGHT,
    "What was the freight cost of each warehouse?",
    "No word states a function. A freight cost can be summed, so the total is "
    "authorised, and the answer says that it was assumed.",
    Meaning(
        "total", f"{BY_WAREHOUSE}freight := SUM(s.freight_cost)",
        "no function is stated, and the freight cost is ADDITIVE",
        WAREHOUSE_FREIGHT, by_warehouse("freight_cost"),
        assumes=(SUM_DEFAULT,),
    ),
)  # fmt: skip
ask(
    16, "UNDERSPECIFIED/missing-period", "11.6 11.3", "OrderLine.revenue",
    "What was the total revenue in the period?",
    "“the period” names no dates, and a period is never a default. The revenue of all "
    "time is not what was asked.",
    Meaning(
        "period", """Anchor(OrderLine, o)
Agg: revenue := TemporalAgg(SUM, o.revenue, o.ordered_at, PERIOD(?, ?))""",
        "“the period” asks for a window", missing=("period",),
    ),
    meant=Meant(
        "period", "From April to June 2024.", "revenue:decimal",
        ordered_between(datetime(2024, 4, 1), datetime(2024, 7, 1)),
    ),
)  # fmt: skip


def in_the_south(s: Shop, t: datetime) -> list[Any]:
    return sem.one(dict(revenue_by_region(s, t))["South"])


ask(
    17, "UNDERSPECIFIED/missing-measure", "11.6", "Customer.region",
    "And in the South?",
    "There is no question before this one, so “and” continues nothing. A region is "
    "known, and what to measure is not.",
    Meaning(
        "south", "Where: ScalarPred(PropRef(c.region), (= 'South'))\nAgg: ?",
        "“South” is a region of customers", missing=("measure",),
    ),
    meant=Meant(
        "south",
        "The total revenue from customers who lived there when they ordered.",
        "revenue:decimal", in_the_south,
    ),
)  # fmt: skip

# --------------------------------------------------------------------------
# Time and composition
# --------------------------------------------------------------------------


def so_far(s: Shop, t: datetime) -> list[Any]:
    kept = [
        r for r in s["fact_order_line"] if datetime(t.year, 1, 1) <= r["ordered_at"] <= t
    ]  # fmt: skip
    return sem.one(o.total(r["revenue"] for r in kept))


ask(
    18, "TEMPORAL/year-to-date", "11.4", "OrderLine.revenue OrderLine.ordered_at",
    "What was the total revenue so far this year?",
    "The window goes from the start of 2024 to τ. Four lines were ordered after τ.",
    Meaning(
        "ytd", """Anchor(OrderLine, o)
Agg: revenue := TemporalAgg(SUM, o.revenue, o.ordered_at, YTD)""",
        "“so far this year” is the year to date",
        "revenue:decimal", so_far,
    ),
    at="2024-04-30",
)  # fmt: skip


def always_on_time(s: Shop, t: datetime) -> list[Any]:
    return [
        (p["shipment_line_id"],)
        for p in s["fact_shipment_line"]
        if o.forall(o.compare(e["on_time"], "=", True) for e in sem.scans_of(s, p))
    ]


ask(
    19, "TEMPORAL/always", "11.4",
    "ShipmentLine DeliveryEvent.on_time tracked_by",
    "Which parcels have always been on time when they were scanned?",
    "“always” is GLOBALLY. S2 was on time at three scans and late at the last.",
    Meaning(
        "globally", """Anchor(ShipmentLine, s)
Where: PathPred(s, BridgeHop(ShipmentLine, 'tracked_by', DeliveryEvent, node_alias = e),
                FORALL, ALL, GLOBALLY, ScalarPred(PropRef(e.on_time), (= true)))
GroupBy: [ s.shipment_line_id ]""",
        "“always … when they were scanned” holds at every scan of the parcel",
        "shipment_line_id:text", always_on_time,
    ),
)  # fmt: skip


def sold_and_returned(s: Shop, t: datetime) -> list[Any]:
    name = named(s, "dim_product", "product_id")
    bought = {r["product_id"] for r in s["fact_order_line"]}
    back = {r["product_id"] for r in s["fact_return_line"]}
    return [(name[p],) for p in sorted(bought & back)]


ask(
    20, "COMPOSED/and-also", "11.4", "Product.name ordered_in returned_in",
    "Which products were sold and also returned?",
    "“and also” is an INTERSECT of two questions. Nobody returned the gift wrap.",
    Meaning(
        "both", f"""Q1 = {sem.PRODUCT_LINES}
GroupBy: [ p.name ]
Q2 = Anchor(Product, p)
PathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)
GroupBy: [ p.name ]
Q1 INTERSECT Q2""",
        "“sold” is `ordered_in` and “returned” is `returned_in`",
        "product:text", sold_and_returned,
    ),
)  # fmt: skip

# --------------------------------------------------------------------------
# Agents: one question, two answers, a plan
# --------------------------------------------------------------------------

BRAND_REVENUE = Meaning(
    "sold", f"{BY_BRAND}revenue := SUM(o.revenue)",
    "the revenue of a brand is that of the order lines of its products",
    "brand:text revenue:decimal", sold("brand", "revenue"),
)  # fmt: skip
ask(
    21, "QUERY-TOOL/one-question", "12.2 12.3",
    "OrderLine.revenue Product.brand ordered_in",
    "What was the total revenue of each brand?",
    "The words mention no return, so the path from a product to an order line through "
    "its returns is no reading of them.",
    BRAND_REVENUE,
)  # fmt: skip


def customers_now(s: Shop, t: datetime) -> list[Any]:
    return sem.one(len({c["customer_id"] for c in sem.customers(s, t)}))


ask(
    22, "QUERY-TOOL/one-type", "12.2 12.3", "Customer",
    "How many customers are there?",
    "A customer is counted once and not once per version. C6 left in April and is not "
    "a customer at τ. The question needs one node type only.",
    Meaning(
        "at-tau", "Anchor(Customer, c)\nAgg: customers := COUNT(c)",
        "“are there” asks for the customers at the instant of the question",
        "customers:integer", customers_now,
    ),
)  # fmt: skip
ask(
    23, "CORRELATE/two-answers", "12.3",
    "OrderLine.revenue ReturnLine.refund Product.brand ordered_in returned_in",
    "What were the total revenue and the total refund of each brand, side by side?",
    "Each amount is summed on its own fact, and the brands are aligned after that. "
    "Joining lines to returns first would count L1 twice.",
    Meaning(
        "aligned", f"{BY_BRAND}revenue := SUM(o.revenue)\n"
        "aligned on p.brand with\n"
        "Anchor(Product, p)\nPathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)"
        "\nGroupBy: [ p.brand ]\nAgg: refunded := SUM(r.refund)",
        "“side by side” puts two measures next to each other, by brand",
        "brand:text revenue:decimal refunded:decimal",
        side_by_side(sold("brand", "revenue"), came_back("brand", "refund")),
    ),
)  # fmt: skip
ask(
    24, "CORRELATE/not-conformed", "12.3",
    "Carrier ShipmentLine.quantity DeliveryEvent carries reports",
    "How many units did each carrier carry, and how many scans did it report?",
    "The model does not declare that a carrier means the same for parcels and for "
    "scans: Far scans parcels that Fast carries. The numbers cannot stand in one row.",
    Meaning(
        "aligned", f"{CARRIED}units := SUM(s.quantity)\naligned on x.name with\n"
        "Anchor(Carrier, x)\nPathJoin(x, VerbHop(Carrier, 'reports', DeliveryEvent), e)"
        "\nGroupBy: [ x.name ]\nAgg: scans := COUNT(e)",
        "“carry” is `carries` and “report” is `reports`",
        violates="a key not declared `Conformed`",
    ),
)  # fmt: skip


def stock_records(s: Shop, t: datetime) -> list[Any]:
    name = named(s, "dim_warehouse", "warehouse_id")
    held = [{"at": name[r["warehouse_id"]]} for r in s["fact_inventory_snapshot"]]
    return folded(held, "at", "at", lambda rows: len(list(rows)))


ask(
    25, "CORRELATE/one-is-a-job", "12.3",
    "Warehouse.name ShipmentLine.quantity InventorySnapshot ships stocks",
    "How many units did each warehouse ship, and how many stock records does it have?",
    "The host runs one of the two answers as a job. Hill has no stock record: its count "
    "is 0 and not NULL (DA4). Coast has neither and is not in the answer.",
    Meaning(
        "aligned", f"{BY_WAREHOUSE}units := SUM(s.quantity)\naligned on w.name with\n"
        "Anchor(Warehouse, w)\n"
        "PathJoin(w, VerbHop(Warehouse, 'stocks', InventorySnapshot), i)\n"
        "GroupBy: [ w.name ]\nAgg: records := COUNT(i)",
        "“and” puts two measures next to each other, by warehouse",
        "warehouse:text units:integer records:integer",
        side_by_side(by_warehouse("quantity"), stock_records, absent=0),
    ),
    queued_answers=1,
)  # fmt: skip


def one_version_each(s: Shop, t: datetime) -> list[Any]:
    return sem.one(not sem.overlapping(s))


ask(
    26, "PLAN/available-tools", "12.4", "Customer",
    "Is every customer in at most one version at any time?",
    "The question is about the rule M2 of the model and not about a measure, so the plan "
    "must choose the tool that checks a rule.",
    Meaning(
        "invariant", "M2 (§2.6) over Customer",
        "“at most one version at any time” is that validity windows do not overlap",
        "holds:boolean", one_version_each,
    ),
)  # fmt: skip
ask(
    27, "PLAN/one-step-fails", "12.4 12.11",
    f"{FREIGHT} OrderLine.unit_price Product.brand",
    "What was the total freight cost of each warehouse, and what was the total unit "
    "price of each brand?",
    "The second half adds prices, which AD3 forbids. The answer is that of the first "
    "half, it is called partial, and it names the step that failed (§12.11).",
    Meaning(
        "first-half", f"{BY_WAREHOUSE}freight := SUM(s.freight_cost)",
        "the first half has one reading, and the second has none that is valid",
        WAREHOUSE_FREIGHT, by_warehouse("freight_cost"), partial=True,
    ),
)  # fmt: skip
ask(
    28, "PLAN/joined-steps", "12.4",
    "Product.name OrderLine.quantity ReturnLine.quantity ordered_in returned_in",
    "For each product, how many units were ordered and how many came back?",
    "Two questions and a third step that joins their answers. The gift wrap stays, with "
    "no known number of units returned (DA4).",
    Meaning(
        "aligned", f"{sem.PRODUCT_LINES}\nGroupBy: [ p.name ]\n"
        "Agg: ordered := SUM(o.quantity)\naligned on p.name with\n"
        "Anchor(Product, p)\nPathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)"
        "\nGroupBy: [ p.name ]\nAgg: returned := SUM(r.quantity)",
        "“ordered” is `ordered_in` and “came back” is `returned_in`",
        "product:text ordered:integer returned:integer",
        side_by_side(sold("name", "quantity"), came_back("name", "quantity")),
    ),
)  # fmt: skip
ask(
    29, "PLAN/follow-suggestion", "12.4", FREIGHT,
    "What was the total freight cost of each warehouse? Then run the question you "
    "suggest from it that takes the average.",
    "The average is one structural move from the total. A plan that asks for it "
    "directly gives the same rows without following a suggestion.",
    AVERAGE,
)  # fmt: skip
