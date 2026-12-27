"""The DIS cases, written from the specification (AB-06, #206).

One definition per need of the discovery rows of the matrix.  The question is a set
in the notation of §5.1 and §8.11, or a request to a contract tool of §12.3.  Its
answer is always a table.  What the tools return is richer, so each table below names
its columns and ``dis_runtime.py`` reads them out of the result.

The answers come from ``space.py``, which describes the shop a second time, and from
the rows of the fixture.  Nothing here imports ``sqldim``.

A number is the id of a case and is never used again.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from tests.dgm_ab import oracle as o
from tests.dgm_ab import sem_cases as sem
from tests.dgm_ab import space
from tests.dgm_ab.oracle import Shop
from tests.dgm_ab.sem_cases import Answer, Definition
from tests.dgm_ab.space import SHOP, Question

CASES: list[Definition] = []

RULES: dict[str, str] = {
    "AS1": "3.4.6", "AS2": "3.4.6", "AS3": "3.4.6",
    "not an anchor set (AS1–AS3)": "12.3",
    "a value outside `Π_valid(q)`": "12.3",
}  # fmt: skip
"""Every rule a case expects to be named, and the section that states it."""

HOPS, ANCHORS, LISTED, EXPLORED = 4, 3, 200, 50
"""The policy of the deployment: MAX_ENUM_HOPS, MAX_ANCHORS, MAX_ENUM_QUESTIONS and
MAX_EXPLORE."""


def case(
    number: int, need: str, spec: str, elements: str, columns: str, **more: Any
) -> Callable[[Answer], Answer]:
    """A case with an answer, which the decorated function computes."""
    capability, _, slug = need.partition("/")

    def add(answer: Answer) -> Answer:
        CASES.append(
            Definition(number, f"DIS-{capability}", slug, spec, elements,
                       columns=columns, answer=answer, **more)
        )  # fmt: skip
        return answer

    return add


def reject(
    number: int, need: str, elements: str, rule: str, why: str, **more: Any
) -> None:
    capability, _, slug = need.partition("/")
    CASES.append(
        Definition(number, f"DIS-{capability}", slug, RULES[rule], elements,
                   why=why, rule=rule, **more)
    )  # fmt: skip


def listing(anchors: str, hops: int, limit: int = LISTED) -> dict[str, Any]:
    """A request to ``dgm_what_can_i_answer``."""
    return {
        "dataset": "shop", "anchors": anchors.split(), "max_hops": hops, "limit": limit
    }  # fmt: skip


LIST, MAP = "dgm_what_can_i_answer", "dgm_map_analytical_space"

# --------------------------------------------------------------------------
# Anchor sets
# --------------------------------------------------------------------------


@case(
    1, "ANCHORS/connected", "3.4.6", "Customer Product Date OrderLine",
    "node_type:text", keys="node_type",
    query="N_𝒜 of 𝒜 = { (Customer, –, c), (Product, –, p), (Date, –, d) }, h = 2",
    why="Every two of them meet at a line and at a return. Product and Date also "
    "meet at the stock count, which Customer does not reach.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(n,) for n in space.scope(SHOP, ("Customer", "Product", "Date"), 2)]


@case(
    2, "ANCHORS/roles", "3.4.6", "Date ordered_on promised_on",
    "node_type:text", keys="node_type",
    query="N_𝒜 of 𝒜 = { (Date, ordered_on, d1), (Date, promised_on, d2) }, h = 2",
    why="RolePlaying declares both roles, so AS2 holds. G_𝒜 is made of types: every "
    "fact with a date lies on a walk of two hops from Date to Date.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(n,) for n in space.scope(SHOP, ("Date", "Date"), 2)]


reject(
    3, "ANCHORS/unconnected", "Customer OrderLine", "AS1",
    "No edge type reaches Currency. The anchor is not dropped in silence.",
    query=listing("Customer OrderLine Currency", HOPS), tool=LIST,
    fixture="variant/unconnected",
)  # fmt: skip
reject(
    4, "ANCHORS/too-far", "Customer Carrier", "AS1",
    "A customer and a carrier are three hops apart, through the line and the parcel.",
    query=listing("Customer Carrier", 2), tool=LIST,
)  # fmt: skip
reject(
    5, "ANCHORS/missing-role", "Date", "AS2",
    "Two dates without a role cannot be told apart.",
    query=listing("Date Date", 2), tool=LIST,
)  # fmt: skip
reject(
    6, "ANCHORS/too-many", "Customer Product OrderLine ReturnLine", "AS3",
    "Every two of the four are joined within two hops, but the deployment takes three.",
    query=listing("Customer Product OrderLine ReturnLine", 2), tool=LIST,
)  # fmt: skip

# --------------------------------------------------------------------------
# Vocabulary
# --------------------------------------------------------------------------


@case(
    7, "VOCABULARY/six-vocabularies", "8.16 12.3", "Customer OrderLine placed",
    "vocabulary:text size:integer", keys="vocabulary",
    query={"dataset": "shop"}, tool=MAP,
    why="V_N, V_E and V_P count what the model declares. V_Pred holds PathPred, "
    "SignaturePred and the seven temporal modes. V_Op holds six aggregates, six "
    "comparisons and three hops. V_Par is counted in families, which are the six of "
    "§8.15. The last row is the number of admissible anchor sets, with the policy of "
    "the deployment: four hops and three anchors.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return space.sizes(SHOP, HOPS, ANCHORS).items()


@case(
    8, "VOCABULARY/no-edges", "8.16 12.3", "Customer OrderLine",
    "vocabulary:text size:integer", keys="vocabulary",
    query={"dataset": "shop"}, tool=MAP, fixture="variant/no-edges",
    why="No two types are connected, so there is no anchor set. The vocabularies of "
    "the types and of the formalism stay. The parameters of a path have no slot left.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return space.sizes(SHOP._replace(edges=()), HOPS, ANCHORS).items()


@case(
    9, "VOCABULARY/grounded-utterance", "8.16 12.3", "OrderLine Product",
    "vocabulary:text member:text", keys="vocabulary member",
    query={"dataset": "shop", "utterance": "total revenue by brand"}, tool=MAP,
    why="Every content word resolves: revenue is a property of OrderLine, brand one of "
    "Product, and total is SUM.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("V_N", "OrderLine"), ("V_N", "Product"), ("V_Op", "SUM"),
            ("V_P", "OrderLine.revenue"), ("V_P", "Product.brand")]  # fmt: skip


# --------------------------------------------------------------------------
# Enumeration
# --------------------------------------------------------------------------


@case(
    10, "ENUMERATION/prefix", "8.11 12.3", "Customer OrderLine placed",
    "listed:integer different:integer first:text second:text complete:boolean",
    query=listing("Customer OrderLine", 1), tool=LIST,
    why="The one Join of one hop comes first, with every tuple and then with none: "
    "TRUE before FALSE. Longer questions follow the 200th, so the list is not "
    "complete, and no question is listed twice.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(LISTED, LISTED, "WHERE TRUE", "WHERE FALSE", False)]


@case(
    11, "ENUMERATION/exhausted", "8.11 12.3", "Product classified_in Category",
    "questions:integer complete:boolean", fixture="variant/no-properties",
    query="{ q ∈ Q_valid({Category, Product}) | q has no Band 2 and no Band 3 }, h = 1",
    why="Without a property the only atoms are the four conditions on the path "
    "(EVENTUALLY, GLOBALLY, NEXT and UNTIL; the edge type is not ordered in time). "
    "A Where is one of the 2^(2^4) functions of them, and there is one Join.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(2 ** (2**4), True)]


reject(
    12, "ENUMERATION/one-anchor", "OrderLine", "not an anchor set (AS1–AS3)",
    "An anchor set has two anchors or more. No second one is chosen for the user.",
    query=listing("OrderLine", 1), tool=LIST,
)  # fmt: skip


@case(
    13, "ENUMERATION/semi-additive-sum", "8.11 2.4", "InventorySnapshot Date counted_on",
    "question:text",
    query="""{ q ∈ Q_valid({Date, InventorySnapshot}) | q is
Anchor(InventorySnapshot, i)
PathJoin(i, VerbHop⁻¹(InventorySnapshot, 'counted_on', Date), d)
GroupBy: [ i.snapshot_date ]
Agg: SUM(i.on_hand) }, h = 1""",
    why="Each group holds one day, so AD2 admits the sum. Coverage (§8.11) says that a "
    "valid query within the bounds is a member.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("SUM InventorySnapshot.on_hand by InventorySnapshot.snapshot_date",)]


@case(
    14, "ENUMERATION/non-additive-average", "8.11 2.4", "OrderLine Product ordered_in",
    "question:text",
    query="""{ q ∈ Q_valid({OrderLine, Product}) | q is
Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'ordered_in', Product), p)
GroupBy: [ p.brand ]
Agg: AVG(o.unit_price) }, h = 1""",
    why="AD3 accepts the average of a price, with the warning that it is unweighted.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("AVG OrderLine.unit_price by Product.brand",)]


# --------------------------------------------------------------------------
# Additivity
# --------------------------------------------------------------------------


def functions_of(measure: str) -> list[tuple[str]]:
    return [(f,) for f in space.functions(SHOP.additivity[measure])]


@case(
    15, "ADDITIVITY/additive", "2.4 8.11", "OrderLine Product ordered_in",
    "function:text", keys="function",
    query="{ f ∈ AggFn | Agg: f(o.revenue) is in Q_valid({OrderLine, Product}) }, h = 1",
    why="AD1 admits SUM under any GroupBy, and AD4 the others.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return functions_of("OrderLine.revenue")


@case(
    16, "ADDITIVITY/non-additive", "2.4 8.11", "OrderLine Product ordered_in",
    "function:text", keys="function",
    query="{ f ∈ AggFn | Agg: f(o.unit_price) is in Q_valid({OrderLine, Product}), "
    "without a warning }, h = 1",
    why="AD3 rejects the sum of a price. AD4 admits COUNT, MIN and MAX.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return functions_of("OrderLine.unit_price")


@case(
    17, "ADDITIVITY/semi-additive", "2.4 8.11", "InventorySnapshot Product",
    "function:text", keys="function",
    query="{ f ∈ AggFn | GroupBy: [ p.brand ], Agg: f(i.on_hand) is in "
    "Q_valid({InventorySnapshot, Product}) }, h = 1",
    why="A group holds several days, so AD2 rejects SUM. AD4 admits AVG, COUNT, MIN "
    "and MAX.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return functions_of("InventorySnapshot.on_hand")


@case(
    18, "ADDITIVITY/factless", "2.4 8.11", "DeliveryEvent Carrier",
    "function:text argument:text", keys="function argument",
    query="{ (f, x) | x is the event or a property of it, Agg: f(x) is in "
    "Q_valid({Carrier, DeliveryEvent}) }, h = 1",
    why="FactlessFact removes SUM, AVG, MIN and MAX over every property of the fact.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    held = [f"DeliveryEvent.{p}" for p in SHOP.types["DeliveryEvent"]]
    return [("COUNT", x) for x in ("DeliveryEvent", *held)]


@case(
    19, "ADDITIVITY/bronze", "2.4 8.11", "Supplier Product supplied_by",
    "key:text", keys="key",
    query="{ k ∈ V_P | GroupBy: [ k ], Agg: COUNT(p) is in "
    "Q_valid({Product, Supplier}) }, h = 1",
    why="Supplier is BRONZE: its name is as the file wrote it, and is no key.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(f"Product.{p}",) for p in SHOP.types["Product"]]


@case(
    20, "ADDITIVITY/conformed", "2.4 8.11", "Customer OrderLine ReturnLine",
    "key:text", keys="key",
    query="""{ k ∈ V_P | the question is in Q_valid({OrderLine, ReturnLine}) }, h = 2
Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'placed', Customer), c)
PathJoin(c, VerbHop(Customer, 'returned', ReturnLine), r)
GroupBy: [ k ]
Agg: COUNT(o), COUNT(r)""",
    why="Customer is conformed for both facts, so the Join has two branches. DA2 "
    "leaves only the attributes of the customer as keys.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(f"Customer.{p}",) for p in SHOP.types["Customer"]]


# --------------------------------------------------------------------------
# Questions that run
# --------------------------------------------------------------------------


@case(
    21, "RUN-QUESTION/measure-by-key", "8.11", "OrderLine Product ordered_in",
    "brand:text revenue:decimal", keys="brand",
    query="""Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'ordered_in', Product), p)
Where: ScalarPred(PropRef(o.quantity), (> 1))
GroupBy: [ p.brand ]
Agg: revenue := SUM(o.revenue)""",
    why="Only the lines of more than one unit count, each under its own brand.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    many = [r for r in sem.lines(s) if r["quantity"] > 1]
    return sem.table(sem.summed(many, "brand", "revenue"))


@case(
    22, "RUN-QUESTION/shared-instance", "8.11",
    "OrderLine ShipmentLine Carrier fulfilled_by carries",
    "name:text ordered:integer", keys="name",
    query="""Anchor(Carrier, x)
PathJoin(x, VerbHop(Carrier, 'carries', ShipmentLine), s)
PathJoin(s, BridgeHop⁻¹(ShipmentLine, 'fulfilled_by', OrderLine), o)
GroupBy: [ x.name ]
Agg: ordered := SUM(o.quantity)""",
    why="A line sent in two parcels by one carrier is reached twice. Over ENTITIES it "
    "counts once for that carrier.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    line, name = (
        sem.by(s["fact_order_line"], "order_line_id"),
        {c["carrier_id"]: c["name"] for c in s["dim_carrier"]},
    )
    met = {(name[p["carrier_id"]], p["order_line_id"]) for p in s["fact_shipment_line"]}
    rows = [{"name": n, "quantity": line[i]["quantity"]} for n, i in met if i in line]
    return sem.table(sem.summed(rows, "name", "quantity"))


@case(
    23, "RUN-QUESTION/versioned", "2.6", "Customer OrderLine placed",
    "region:text revenue:decimal", keys="region",
    query="""Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'placed', Customer), c)
GroupBy: [ c.region ]
Agg: revenue := SUM(o.revenue)""",
    why="The question of AB-SEM-027: without a stated policy it is AS_WAS, and each "
    "line reads the version in force when it was ordered.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return sem.revenue_by_event_region(s)


def by_brand(s: Shop) -> list[tuple[Any, ...]]:
    """§5.2.2: each fact is summed on its own, and the rows meet on the brand."""
    brand = {p["product_id"]: p["brand"] for p in s["dim_product"]}
    back = [{**r, "brand": brand[r["product_id"]]} for r in s["fact_return_line"]]
    sold = sem.summed(sem.lines(s), "brand", "revenue")
    refunded = sem.summed(back, "brand", "refund")
    absent = (None,)
    return [
        (b, *sold.get(b, absent), *refunded.get(b, absent))
        for b in {**sold, **refunded}
    ]


TWO_FACTS = """Anchor(OrderLine, o)
PathJoin(o, VerbHop⁻¹(OrderLine, 'ordered_in', Product), p)
PathJoin(p, VerbHop(Product, 'returned_in', ReturnLine), r)
GroupBy: [ p.brand ]
Agg: revenue := SUM(o.revenue), refunded := SUM(r.refund)"""


@case(
    24, "RUN-QUESTION/two-facts", "8.11",
    "OrderLine ReturnLine Product ordered_in returned_in",
    "brand:text revenue:decimal refunded:decimal", keys="brand",
    query=f"{TWO_FACTS}\nin the question space with h = 3",
    why="Product is conformed for both facts, so each is summed on its own. A line of "
    "a product that nobody returned still counts.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return by_brand(s)


@case(
    37, "RUN-QUESTION/two-facts-near", "8.11",
    "OrderLine ReturnLine Product ordered_in returned_in",
    "brand:text revenue:decimal refunded:decimal", keys="brand",
    query=f"{TWO_FACTS}\nin the question space with h = 2",
    why="The question of AB-DIS-024 in the space that the runtime searches for a "
    "question in words. The declaration of Product also names InventorySnapshot, "
    "which enters N_𝒜 only with a third hop. The bound does not change what a question "
    "means: Product is conformed for both facts.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return by_brand(s)


# --------------------------------------------------------------------------
# Suggestions of the annotations
# --------------------------------------------------------------------------


@case(
    25, "RULES/suppressed", "7.4", "InventorySnapshot",
    "action:text what:text", keys="action what",
    query="the row of §7.4 for Grain(InventorySnapshot, PERIOD)",
    why="The row withholds SUM across periods and adds three things.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("withheld", "SUM"), ("offered", "LATEST"), ("offered", "AVG"),
            ("offered", "Q_delta")]  # fmt: skip


@case(
    26, "RULES/hierarchy", "7.4", "Category child_of",
    "action:text what:text", keys="action what",
    query="the row of §7.4 for Hierarchy(Category, RAGGED)",
    why="Nothing is withheld, and both directions are offered.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("offered", "drill-down"), ("offered", "roll-up")]


@case(
    27, "RULES/degenerate", "7.4", "OrderLine",
    "action:text what:text", keys="action what",
    query="the row of §7.4 for Degenerate(OrderLine, order_number)",
    why="The order number is offered as a key and in a filter. Nothing is withheld.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [("offered", "GroupBy OrderLine.order_number"),
            ("offered", "ScalarPred OrderLine.order_number")]  # fmt: skip


@case(
    28, "RULES/runnable", "7.4", "OrderLine",
    "order_number:text lines:integer", keys="order_number",
    query="""the first suggestion of §7.4 for Degenerate(OrderLine, order_number), run:
Anchor(OrderLine, o)
GroupBy: [ o.order_number ]
Agg: lines := COUNT(o)""",
    why="A roll-up per transaction is a question, and this is its answer.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    groups = o.grouped(s["fact_order_line"], lambda r: r["order_number"])
    return [(k, len(g)) for k, g in groups.items()]


# --------------------------------------------------------------------------
# From a result
# --------------------------------------------------------------------------

FREIGHT = Question("SUM", "ShipmentLine.freight_cost", "Carrier.name")
FREIGHT_BY_CARRIER = """Anchor(Carrier, x)
PathJoin(x, VerbHop(Carrier, 'carries', ShipmentLine), s)
GroupBy: [ x.name ]
Agg: freight := SUM(s.freight_cost)"""
MANY = "ShipmentLine.quantity >"
MANY_PARCELS = FREIGHT_BY_CARRIER.replace(
    "GroupBy", "Where: ScalarPred(PropRef(s.quantity), (> 1))\nGroupBy"
)


@case(
    29, "EXPLORE/neighbours", "8.16.6 12.3",
    "ShipmentLine Carrier carries",
    "move:text to:text", keys="move to",
    query={"source": FREIGHT_BY_CARRIER, "limit": EXPLORED}, tool="dgm_explore_from",
    why="36 comparisons with a value over the six properties in scope, five other keys "
    "and four other functions. No other hop joins the two types.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return space.moves(SHOP, FREIGHT)


@case(
    30, "EXPLORE/unplanned", "8.16.6 12.3",
    "ShipmentLine Carrier carries",
    "move:text to:text", keys="move to",
    query="the neighbours of the question of AB-DIS-029 that add a PathPred",
    why="A PathPred over the pattern is an atom of the Join, with one of four modes. "
    "The three past modes need an edge type ordered in time.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    past = ("SINCE", "ONCE", "PREVIOUSLY")
    return [("add filter", f"EXISTS {m}") for m in space.MODES if m not in past]


def freight(s: Shop, above: int) -> list[tuple[Any, ...]]:
    name = {c["carrier_id"]: c["name"] for c in s["dim_carrier"]}
    sent = [
        {**p, "name": name[p["carrier_id"]]}
        for p in s["fact_shipment_line"]
        if o.compare(p["quantity"], ">", above)
    ]
    return sem.table(sem.summed(sent, "name", "freight_cost"))


SWEEP = "dgm_sensitivity_sweep"


@case(
    31, "SWEEP/threshold", "8.15 12.3",
    "ShipmentLine Carrier carries",
    "above:integer name:text freight:decimal", keys="above name",
    query={"source": MANY_PARCELS, "parameter": MANY, "values": [0, 1, 2]}, tool=SWEEP,
    why="The same question at three values, each answered. A carrier with no parcel "
    "above a threshold has no row there.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [(v, *row) for v in (0, 1, 2) for row in freight(s, v)]


reject(
    32, "SWEEP/outside-domain", "ShipmentLine Carrier carries", "a value outside `Π_valid(q)`",
    "The threshold of a whole number is a whole number. No point is skipped.",
    query={"source": MANY_PARCELS, "parameter": MANY, "values": [1, "many", 2]},
    tool=SWEEP,
)  # fmt: skip

INSTANTS = (datetime(2024, 5, 31), datetime(2024, 6, 15), datetime(2024, 6, 30))


@case(
    33, "SWEEP/instants", "8.15 12.3", "OrderLine Customer placed",
    "as_of:timestamp region:text revenue:decimal", keys="as_of region",
    query={
        "source": f"{sem.AS_IS}{sem.LINE_CUSTOMER}\n"
        "GroupBy: [ c.region ]\nAgg: revenue := SUM(o.revenue)",
        "parameter": "as_of",
        "values": [i.date().isoformat() for i in INSTANTS],
    },
    tool=SWEEP,
    why="as_of is a parameter of Π_temporal (§8.15). At each τ every line reads the "
    "region that its customer has then.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return [
        (i, *row)
        for i in INSTANTS
        for row in sem.table(
            sem.summed(sem.current(s, s["fact_order_line"], i), "region", "revenue")
        )
    ]


# --------------------------------------------------------------------------
# Stored findings
# --------------------------------------------------------------------------

ASKED = FREIGHT._replace(filters=frozenset({MANY}))
FINDINGS: dict[str, tuple[Question, int | None]] = {
    "far": (ASKED._replace(fn="AVG", key="ShipmentLine.quantity"), 1),
    "without the filter": (FREIGHT, None),
    "other threshold": (ASKED, 5),
    "same question": (ASKED, 1),
}
"""Each finding with its question and its threshold, in the order they were stored."""


def _told(name: str) -> str:
    q, value = FINDINGS[name]
    where = f", {MANY} {value}" if value is not None else ""
    return f"{name}: {q.fn}({q.measure}) by {q.key}{where}"


def retrieval(k: int, *names: str) -> str:
    stored = "\n".join(map(_told, names))
    return f"""the findings with d_S ≤ {k} from q' = {ASKED.fn}({ASKED.measure})
by {ASKED.key}, {MANY} 1. Stored, in this order:
{stored}"""


def near(k: int, *names: str) -> list[tuple[Any, ...]]:
    """§12.7: by ``d_S``, then ``d_P``, then the most recent."""
    found = []
    for age, name in enumerate(reversed(names)):
        q, value = FINDINGS[name]
        d_s = space.distance_of(q, ASKED)
        if d_s <= k:
            found.append((d_s, int(value != 1) if d_s == 0 else None, age, name))
    found.sort(key=lambda f: (f[0], f[1] or 0, f[2]))
    return [(i, name, d_s, d_p) for i, (d_s, d_p, _, name) in enumerate(found, 1)]


RELATED = "position:integer finding:text d_S:integer d_P:integer"


@case(
    34, "RELATED/order", "12.7",
    "ShipmentLine Carrier carries", RELATED, keys="position",
    query=retrieval(1, *FINDINGS),
    why="The same question first: at the same threshold, then at another one. Then the "
    "question one move away. The fourth is two moves away.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return near(1, *FINDINGS)


@case(
    35, "RELATED/none-near", "12.7",
    "ShipmentLine Carrier carries", RELATED, keys="position",
    query=retrieval(1, "far"),
    why="The only finding is two moves away. An empty answer is a success.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return near(1, "far")


@case(
    36, "RELATED/default-configuration", "12.7",
    "ShipmentLine Carrier carries", RELATED, keys="position",
    query=f"{retrieval(1, 'same question')}\nwith the tools of the default registry",
    why="The question of AB-DIS-034 with one finding stored. The specification has one "
    "retrieval, whatever the deployment.",
)  # fmt: skip
def _(s: Shop, t: datetime) -> Any:
    return near(1, "same question")
