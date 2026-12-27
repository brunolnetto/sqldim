"""Questions drawn from the lattice with the user's values (#143, ADR 0015).

The oracle of every executed test is the declared data itself, aggregated in
Python with inner-join semantics (one tuple per path instance, §3.3).
"""

from __future__ import annotations

import json
import operator
from collections import defaultdict
from datetime import date
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import DGMQuery, VerbHop
from sqldim.core.query.dgm.annotations import (
    Conformed,
    Grain,
    GrainKind,
    MedallionLayer,
    MedallionLayerKind,
    SCDKind,
    SCDType,
)
from sqldim.core.query.dgm.lattice import QuestionLattice, Skeleton
from sqldim.core.query.dgm.lattice._context import join_ctx
from sqldim.core.query.dgm.lattice._enumerate import joins
from sqldim.core.query.dgm.lattice._lower import lower_skeleton
from sqldim.core.query.dgm.lattice._skeleton import TRUE_FILTER, compress
from sqldim.core.query.dgm.model import (
    DGMModel,
    Derived,
    EdgeKind,
    EdgeType,
    ForeignKey,
    Holder,
    NodeKind,
    NodeTable,
    NodeType,
    PropType,
    Reference,
    RelationTable,
)
from sqldim.core.query.dgm.planner import ExportPlan
from sqldim.core.query.dgm.planner._ir import UnsupportedConstruct
from sqldim.core.query.dgm.planner._targets import QueryTarget
from sqldim.core.query.dgm.runtime import (
    DeclaredQuestion,
    DeclaredQuestionSpace,
    GroundedEntityRegistry,
    GroundedValue,
    Grounding,
    InvalidRuntimeArgument,
    InvalidValue,
    LatticeQuestionSpace,
    NoCandidates,
    Refusal,
    SchemaVocabulary,
    UnknownIdentifier,
    UnsupportedOperation,
    decode_spec,
    read_value,
)
from sqldim.core.query.dgm.runtime._values import check_value
from tests.query._nl_pipeline_fixtures import Conversation, Script, World, world
from tests.query._runtime_fixtures import plan_of, q_customers, q_eu, spec_of

STRING, INTEGER, REAL = PropType("String"), PropType("Integer"), PropType("Real")
KEY = Reference.ENTITY_KEY

# customer id → (region, tier); 4 never ordered
CUSTOMERS = {1: ("EU", "gold"), 2: ("US", "gold"), 3: ("EU", None), 4: ("EU", "tin")}
# (store, till) → city: a composite key
STORES = {(1, 1): "Porto", (1, 2): "Porto", (2, 1): "Lyon"}
# order id → (customer, store, till, day, revenue); 15 has no customer
ORDERS: dict[int, tuple[int | None, int, int, date, float]] = {
    10: (1, 1, 1, date(2024, 1, 5), 100.0),
    11: (1, 1, 2, date(2024, 3, 1), 40.0),
    12: (2, 2, 1, date(2024, 3, 2), 70.0),
    13: (3, 2, 1, date(2024, 4, 1), 40.0),
    14: (3, 1, 1, date(2023, 12, 31), 5.0),
    15: (None, 1, 1, date(2024, 3, 3), 1000.0),
}
CAMPAIGNS = {7: "spring", 8: "summer"}
# (order, campaign): order 10 is reached twice, 12 and 14 never
LINKS = [(10, 7), (10, 8), (11, 7), (13, 8)]


def node(name: str, kind: NodeKind, relation: str, key: Any, **props: Any) -> NodeType:
    columns = {k: k for k in props}
    columns.update({"city": "city_name"} if "city" in props else {})
    return NodeType(name, kind, props, NodeTable(relation, key, columns))


def fk(source: str, target: str, label: str, *columns: str) -> EdgeType:
    held = ForeignKey(Holder.TARGET, columns, KEY)
    return EdgeType(source, target, label, EdgeKind.VERB, mapping=held)


NODES = (
    node(
        "Customer",
        NodeKind.DIM,
        "customers",
        ("id",),
        region=STRING,
        tier=PropType.enum("gold", "tin"),
    ),
    node("Store", NodeKind.DIM, "stores", ("store", "till"), city=STRING),
    node("Campaign", NodeKind.DIM, "campaigns", ("id",), title=STRING),
    node(
        "Order",
        NodeKind.FACT,
        "orders",
        ("id",),
        day=PropType("Date"),
        revenue=REAL,
    ),
)
LINK = RelationTable("links", ("order_id",), ("campaign_id",), KEY)
BRIDGE = EdgeType(
    "Order", "Campaign", "credited to", EdgeKind.BRIDGE, many_to_many=True, mapping=LINK
)
EDGES = (
    fk("Customer", "Order", "placed", "customer_id"),
    fk("Store", "Order", "sold", "store_no", "till_no"),
    BRIDGE,
)
KINDS = {"Grain", "Additivity", "Degenerate", "FactlessFact", "Conformed"}
KINDS |= {"MedallionLayer", "BridgeSemantics", "SCDType", "RolePlaying"}
SIGMA = (Grain("Order", GrainKind.EVENT),)
ALIASES = {"c": "Customer", "s": "Store", "o": "Order", "k": "Campaign"}


def model(
    nodes: Any = NODES, edges: Any = EDGES, sigma: tuple[Any, ...] = SIGMA
) -> DGMModel:
    return DGMModel(nodes, edges, sigma, frozenset(KINDS))


def space(m: DGMModel | None = None, hops: int = 2, **aliases: str):
    registry = GroundedEntityRegistry(
        SchemaVocabulary(m or model()), {**ALIASES, **aliases}
    )
    return LatticeQuestionSpace(registry, max_anchors=4, max_hops=hops)


def V(ref: str, op: str, value: Any, words: str | None = None) -> GroundedValue:
    alias, prop = ref.split(".")
    return GroundedValue(alias, prop, op, words or str(value), value)


def grounding(*refs: str, values: Any = (), nodes: str = "", **kw: Any) -> Grounding:
    resolved = tuple((r.split(".")[0], r.split(".")[1]) for r in refs)
    return Grounding(1, resolved, {n: n for n in nodes}, values=tuple(values), **kw)


@pytest.fixture(scope="module")
def con():
    con = duckdb.connect()
    con.execute("CREATE TABLE customers (id INT, region VARCHAR, tier VARCHAR)")
    con.execute("CREATE TABLE stores (store INT, till INT, city_name VARCHAR)")
    con.execute("CREATE TABLE campaigns (id INT, title VARCHAR)")
    con.execute("CREATE TABLE links (order_id INT, campaign_id INT)")
    con.execute(
        "CREATE TABLE orders (id INT, customer_id INT, store_no INT, till_no INT, "
        "day DATE, revenue DOUBLE)"
    )
    rows = {
        "customers": [(i, *c) for i, c in CUSTOMERS.items()],
        "stores": [(*k, city) for k, city in STORES.items()],
        "campaigns": list(CAMPAIGNS.items()),
        "links": LINKS,
        "orders": [(i, *o) for i, o in ORDERS.items()],
    }
    for table, data in rows.items():
        marks = ", ".join("?" * len(data[0]))
        con.executemany(f"INSERT INTO {table} VALUES ({marks})", data)
    return con


def run(con: Any, question: Any) -> dict[Any, Any]:
    """``group key(s) → aggregate`` of a question (``()`` without keys)."""
    plan = ExportPlan.from_ir(decode_spec(question.spec).ir, QueryTarget.SQL_DUCKDB)
    rows = con.execute(plan.query_text).fetchall()
    return {r[:-1]: r[-1] for r in rows}


def by(question_space: Any, g: Grounding, start: str) -> Any:
    found = question_space.questions(g)
    return next(q for q in found if q.description.startswith(start))


# ---------------------------------------------------------------------------
# Answers
# ---------------------------------------------------------------------------


class TestAnswers:
    def test_measure_by_key_under_the_users_values(self, con: Any) -> None:
        g = grounding(
            "o.revenue",
            "c.region",
            values=[V("o.day", ">=", "2024-03-01"), V("s.city", "=", "Lyon")],
        )
        want: dict[Any, float] = defaultdict(float)
        for cust, store, till, day, revenue in ORDERS.values():
            if cust and day >= date(2024, 3, 1) and STORES[store, till] == "Lyon":
                want[(CUSTOMERS[cust][0],)] += revenue
        assert run(con, by(space(), g, "Total Order revenue")) == want
        assert want == {("US",): 70.0, ("EU",): 40.0}

    def test_an_instance_reached_twice_counts_once(self, con: Any) -> None:
        g = grounding("o.revenue", nodes="k")
        # orders 11 and 13 have the same revenue and are still two orders
        want = sum(ORDERS[o][4] for o in {o for o, _ in LINKS})
        assert run(con, by(space(), g, "Total Order revenue")) == {(): want}

    def test_only_instances_on_a_path_are_counted(self, con: Any) -> None:
        g = grounding("c.region", nodes="o")
        placed = {o[0] for o in ORDERS.values() if o[0]}
        counts = {("EU",): 2, ("US",): 1}
        assert sum(counts.values()) == len(placed)  # customer 4 never ordered
        assert run(con, by(space(), g, "Number of Customer records")) == counts
        orders = run(con, by(space(), g, "Number of Order records"))
        assert orders == {("EU",): 4, ("US",): 1}
        # the same question written by hand gives the same rows (D57)
        placed_by = VerbHop(
            "c", "placed", "o", table="orders", on="o.customer_id = c.id"
        )
        q = DGMQuery().anchor("customers", "c").path_join(placed_by)
        q.group_by("c.region").agg(n="COUNT(c.id)")
        assert {
            (r,): n for r, n in con.execute(plan_of(q).query_text).fetchall()
        } == counts

    def test_composite_key_identifies_the_instance(self, con: Any) -> None:
        g = grounding(values=[V("s.city", "=", "Porto")], nodes="o")
        assert run(con, by(space(), g, "Number of Store records")) == {(): 2}

    def test_two_paths_from_one_fact(self, con: Any) -> None:
        g = grounding("c.region", "k.title")
        want: dict[Any, set[int]] = defaultdict(set)
        for order, campaign in LINKS:
            cust = ORDERS[order][0]
            assert cust is not None
            want[CAMPAIGNS[campaign], CUSTOMERS[cust][0]].add(order)  # key order
        got = run(con, by(space(), g, "Number of Order records"))
        assert got == {k: len(v) for k, v in want.items()}

    @pytest.mark.parametrize(
        ("op", "holds"),
        [
            ("=", operator.eq),
            ("!=", operator.ne),
            ("<", operator.lt),
            ("<=", operator.le),
            (">", operator.gt),
            (">=", operator.ge),
        ],
    )
    def test_every_operator(self, con: Any, op: str, holds: Any) -> None:
        g = grounding(values=[V("s.city", op, "Lyon")], nodes="o")
        want = sum(holds(city, "Lyon") for city in STORES.values())
        assert run(con, by(space(), g, "Number of Store records")) == {(): want}


# ---------------------------------------------------------------------------
# Which questions
# ---------------------------------------------------------------------------


class TestQuestions:
    def test_every_question_uses_the_whole_grounding(self) -> None:
        g = grounding("o.revenue", "c.region", values=[V("s.city", "=", "Lyon")])
        found = space().questions(g)
        assert [q.rank for q in found] == list(range(len(found)))
        assert [q.description.split(";")[0] for q in found] == [
            f"{fn} Order revenue for each Customer region"
            for fn in ("Total", "Average", "Lowest", "Highest")
        ]
        for q in found:
            assert "only where Store city = 'Lyon'" in q.description
            assert "Customer placed Order, Store sold Order" in q.description

    def test_a_question_without_values_says_so(self) -> None:
        found = space().questions(grounding(nodes="co"))
        assert all("; no filter; " in q.description for q in found)

    def test_a_property_bounded_by_a_range_stays_a_key(self) -> None:
        g = grounding("o.day", values=[V("o.day", ">=", "2024-03-01")], nodes="c")
        assert "for each Order day" in space().questions(g)[0].description
        fixed = grounding("c.region", values=[V("c.region", "=", "EU")], nodes="o")
        assert "for each" not in space().questions(fixed)[0].description

    def test_two_bounds_of_one_property(self, con: Any) -> None:
        bounds = [V("o.day", ">=", "2024-03-01"), V("o.day", "<", "2024-04-01")]
        g = grounding(values=bounds, nodes="co")
        assert run(con, by(space(), g, "Number of Order records")) == {(): 2}

    def test_a_numeric_attribute_is_a_measure_or_a_key(self) -> None:
        store = node("Store", NodeKind.DIM, "stores", ("store", "till"), area=INTEGER)
        m = model((NODES[0], store, *NODES[2:]))
        found = [
            q.description for q in space(m).questions(grounding("s.area", "o.day"))
        ]
        assert found[0].startswith("Average Store area for each Order day")
        assert any("records for each" in d and "Store area" in d for d in found)
        assert not any("Total" in d for d in found)  # §2.4: never SUM

    def test_a_boolean_value_is_spelled_out(self) -> None:
        store = node("Store", NodeKind.DIM, "stores", ("store", "till"), open=BOOLEAN)
        g = grounding(values=[V("s.open", "=", True, "open")], nodes="o")
        found = space(model((NODES[0], store, *NODES[2:]))).questions(g)
        assert "Store open = true" in found[0].description

    def test_values_are_part_of_the_plan_identity(self) -> None:
        def spec(city: str) -> Any:
            g = grounding(values=[V("s.city", "=", city)], nodes="o")
            return space().questions(g)[0].spec

        assert spec("Lyon") == spec("Lyon") != spec("Porto")

    def test_no_refinement_supplies_a_value(self) -> None:
        q = space().questions(grounding(nodes="co"))[0]
        assert space().refinements(decode_spec(q.spec).ir) == []


def _why(refused: Any) -> tuple[Any, Any]:
    return refused.value.cause, refused.value.rule


class TestRefusals:
    @pytest.mark.parametrize(
        ("g", "error", "why"),
        [
            (grounding("o.revenue"), NoCandidates, "at least two anchors"),
            (
                grounding(
                    nodes="o",
                    values=[V("c.region", "=", "EU"), V("c.region", "=", "US")],
                ),
                NoCandidates,
                "one of",
            ),
            (grounding("o.revenue", nodes="z"), UnknownIdentifier, "'z'"),
            (grounding("o.nope", nodes="c"), UnknownIdentifier, "o.nope"),
            (
                grounding(nodes="co", temporal={"mode": None, "window_type": "YTD"}),
                UnsupportedOperation,
                "YTD",
            ),
            (
                grounding(nodes="co", compositional={"operation": "UNION"}),
                UnsupportedOperation,
                "composed",
            ),
            (
                grounding(nodes="o", values=[V("c.tier", "=", "silver")]),
                InvalidValue,
                "declared",
            ),
        ],
    )
    def test_refused_with_a_reason(self, g: Grounding, error: Any, why: str) -> None:
        with pytest.raises(error, match=why):
            space().questions(g)

    def test_one_type_under_two_aliases_needs_roles(self) -> None:
        with pytest.raises(NoCandidates, match="AS2") as refused:
            space(b="Customer").questions(grounding(nodes="cbo"))
        assert _why(refused) == (Refusal.UNDERSPECIFIED, "AS2")

    def test_unconnected_anchors(self) -> None:
        with pytest.raises(NoCandidates, match="AS1") as refused:
            space(hops=1).questions(grounding(nodes="cs"))
        assert _why(refused) == (Refusal.REJECTED, "AS1")

    def test_one_type_alone_is_valid_and_not_offered(self) -> None:
        with pytest.raises(NoCandidates, match="at least two anchors") as refused:
            space().questions(grounding(nodes="c"))
        assert _why(refused) == (Refusal.UNSUPPORTED, None)

    def test_undeclared_annotations(self) -> None:
        m = DGMModel(NODES, EDGES, (), frozenset())
        with pytest.raises(UnsupportedOperation):
            space(m).questions(grounding("o.revenue", nodes="c"))

    def test_a_bronze_key_is_rejected(self) -> None:
        m = model(sigma=(*SIGMA, MedallionLayer("Customer", MedallionLayerKind.BRONZE)))
        with pytest.raises(NoCandidates, match="BRONZE") as refused:
            space(m).questions(grounding("c.region", nodes="o"))
        assert _why(refused) == (Refusal.REJECTED, "MedallionLayer")

    def test_a_property_without_a_column(self) -> None:
        table = NodeTable("customers", ("id",), {})
        customer = NodeType("Customer", NodeKind.DIM, {"region": STRING}, table)
        with pytest.raises(NoCandidates, match="no column") as refused:
            space(model((customer, *NODES[1:]))).questions(
                grounding("c.region", nodes="o")
            )
        assert _why(refused) == (Refusal.UNSUPPORTED, None)

    def test_a_registry_is_required(self) -> None:
        with pytest.raises(InvalidRuntimeArgument):
            LatticeQuestionSpace(None, max_anchors=3, max_hops=2)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Lowering refuses what it cannot state
# ---------------------------------------------------------------------------


def _mapped(edge: EdgeType, mapping: Any) -> EdgeType:
    return EdgeType(
        edge.source,
        edge.target,
        edge.label,
        edge.kind,
        many_to_many=edge.many_to_many,
        mapping=mapping,
    )


def _versioned() -> DGMModel:
    table = NodeTable(
        "customers", ("id",), {"region": "region"}, "vk", "valid_from", "valid_to"
    )
    customer = NodeType("Customer", NodeKind.DIM, {"region": STRING}, table)
    sigma = (*SIGMA, SCDType("Customer", SCDKind.SCD2))
    return model((customer, *NODES[1:]), sigma=sigma)


class TestLoweringRefusals:
    @pytest.mark.parametrize(
        ("m", "why"),
        [
            (_versioned(), "versioned"),
            (model((NodeType("Customer", NodeKind.DIM, {}), *NODES[1:])), "NodeTable"),
            (
                model(edges=(_mapped(EDGES[0], None), *EDGES[1:])),
                "not a ForeignKey",
            ),
            (
                model(
                    edges=(_mapped(EDGES[0], Derived("v", ("a",), ("b",))), *EDGES[1:])
                ),
                "not a ForeignKey",
            ),
            (
                model(
                    edges=(
                        _mapped(
                            EDGES[0],
                            ForeignKey(Holder.TARGET, ("x",), Reference.VERSION_KEY),
                        ),
                        *EDGES[1:],
                    )
                ),
                "version key",
            ),
            (
                model(
                    edges=(
                        _mapped(EDGES[0], ForeignKey(Holder.TARGET, ("x", "y"), KEY)),
                        *EDGES[1:],
                    )
                ),
                "1 key columns with 2",
            ),
        ],
    )
    def test_mapping(self, m: DGMModel, why: str) -> None:
        with pytest.raises(NoCandidates, match=why):
            space(m).questions(grounding(nodes="co"))

    def test_edge_with_a_validity_window(self) -> None:
        dated = RelationTable(
            "links", ("order_id",), ("campaign_id",), KEY, valid_from="since"
        )
        m = model(edges=(*EDGES[:2], _mapped(BRIDGE, dated)))
        with pytest.raises(NoCandidates, match="validity window"):
            space(m).questions(grounding(nodes="ok"))

    def _point(self) -> tuple[Any, Any]:
        lattice = QuestionLattice(model(), max_anchors=3, max_hops=2)
        s = lattice.space(("Customer", "Order"))
        ctx = join_ctx(s, next(joins(s)))
        return ctx, s

    def _lower(
        self, where: Any = TRUE_FILTER, b2: Any = None, b3: Any = None, **b: Any
    ):
        ctx, s = self._point()
        sk = Skeleton(s.anchor_names, ctx.join, where, b2, b3)
        return lower_skeleton(ctx, sk, b.get("bindings", {}))

    def test_points_without_a_lowering(self) -> None:
        ctx, _ = self._point()
        universe = ctx.where_universe
        params = [i for i, a in enumerate(universe) if a[0] == "cmp"][:2]
        path = next(i for i, a in enumerate(universe) if a[0] == "path")
        slot = (params[0], False, True)
        either = (params[0], (params[1], False, True), True)
        count = ("agg", "COUNT", ("node", "a2"))
        prod = ("agg", "PROD", ("prop", "a2", "revenue"))
        window = (("win", ("rank", "RANK"), (), ((("prop", "a2", "day"), "ASC"),)),)
        cases = [
            ({"where": compress(universe, either)}, "not a conjunction"),
            ({"where": compress(universe, slot)}, "no value"),
            ({"where": compress(universe, (path, False, True))}, "no lowering"),
            ({"where": ((), False)}, "selects nothing"),
            ({"b2": ((), (prod,), TRUE_FILTER)}, "PROD"),
            ({"b3": (window, TRUE_FILTER)}, "Band 3"),
            (
                {
                    "b2": ((), (count,), TRUE_FILTER),
                    "bindings": {("cmp", count, ">", ("param", "Int")): 1},
                },
                "no slot",
            ),
        ]
        for kw, why in cases:
            with pytest.raises(UnsupportedConstruct, match=why):
                self._lower(**kw)

    def test_having_and_negation(self, con: Any) -> None:
        ctx, _ = self._point()
        universe = ctx.where_universe
        region = ("cmp", ("prop", "a1", "region"), "=", ("param", "String"))
        i = universe.index(region)
        count = ("agg", "COUNT", ("node", "a2"))
        many = ("cmp", count, "≥", ("param", "Int"))
        b2 = ((("prop", "a1", "region"),), (count,), ((many,), (0, False, True)))
        ir = self._lower(
            compress(universe, (i, True, False)), b2, bindings={region: "US", many: 2}
        )
        sql = ExportPlan.from_ir(ir, QueryTarget.SQL_DUCKDB).query_text
        assert con.execute(sql).fetchall() == [("EU", 4)]

    def test_constellation_needs_drill_across(self) -> None:
        refund = node("Refund", NodeKind.FACT, "refunds", ("id",), amount=REAL)
        m = model(
            (*NODES, refund),
            (*EDGES, fk("Customer", "Refund", "asked", "customer_id")),
            (
                *SIGMA,
                Grain("Refund", GrainKind.EVENT),
                Conformed("Customer", frozenset({"Order", "Refund"})),
            ),
        )
        with pytest.raises(NoCandidates, match="drill-across"):
            space(m, r="Refund").questions(grounding(nodes="cor"))

    def test_two_facts_need_a_conformed_dimension(self) -> None:
        """#337: without the declaration nothing says that a customer is the same."""
        refund = node("Refund", NodeKind.FACT, "refunds", ("id",), amount=REAL)
        m = model(
            (*NODES, refund),
            (*EDGES, fk("Customer", "Refund", "asked", "customer_id")),
            (*SIGMA, Grain("Refund", GrainKind.EVENT)),
        )
        with pytest.raises(NoCandidates, match="Customer, which is not") as exc:
            space(m, r="Refund").questions(grounding(nodes="cor"))
        assert (exc.value.cause, exc.value.rule) == (Refusal.REJECTED, "§3.2")

    def test_the_hop_bound_does_not_join_two_facts_row_to_row(self) -> None:
        """#305: a third fact of the declaration is out of reach of the question."""
        fact = [node(n, NodeKind.FACT, n.lower(), ("id",)) for n in ("Refund", "Visit")]
        far = node("Desk", NodeKind.DIM, "desks", ("id",), floor=INTEGER)
        m = model(
            (*NODES, *fact, far),
            (
                *EDGES,
                fk("Customer", "Refund", "asked", "customer_id"),
                fk("Desk", "Visit", "received", "desk_id"),
            ),
            (
                *SIGMA,
                *(Grain(n.name, GrainKind.EVENT) for n in fact),
                Conformed("Customer", frozenset({"Order", "Refund", "Visit"})),
            ),
        )
        with pytest.raises(NoCandidates, match="drill-across"):
            space(m, r="Refund").questions(grounding(nodes="cor"))


# ---------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------

TIMESTAMP, DATE, BOOLEAN = PropType("Timestamp"), PropType("Date"), PropType("Boolean")
STATUS = PropType.enum("IN_TRANSIT", "LOST")


class TestReadValue:
    @pytest.mark.parametrize(
        ("type_", "op", "words", "value", "text", "read"),
        [
            (STRING, "=", "retail", "Retail", "my retail customers", "Retail"),
            (STRING, "!=", "New  York", "New York", "outside new york", "New York"),
            (INTEGER, ">", "1,300", 1300, "more than 1,300 units", 1300),
            (INTEGER, "=", "-3", -3, "a delta of -3.", -3),
            (REAL, "<", "0.5", 0.5, "score under 0.5", 0.5),
            (REAL, "<=", "5", 5, "at most 5", 5.0),
            (
                STATUS,
                "=",
                "in transit",
                "IN_TRANSIT",
                "parcels in transit",
                "IN_TRANSIT",
            ),
            (BOOLEAN, "=", "active", True, "active warehouses", True),
            (DATE, "=", "1 March 2024", "2024-03-01", "on 1 March 2024", "2024-03-01"),
            (
                TIMESTAMP,
                ">=",
                "2024-03-01",
                "2024-03-01",
                "since 2024-03-01",
                "2024-03-01 00:00:00",
            ),
            (
                TIMESTAMP,
                ">",
                "2024-03-01 10:30",
                "2024-03-01T10:30:00",
                "after 2024-03-01 10:30",
                "2024-03-01 10:30:00",
            ),
        ],
    )
    def test_read(
        self, type_: PropType, op: str, words: str, value: Any, text: str, read: Any
    ) -> None:
        got = read_value(type_, op, words, value, text)
        assert got == read and type(got) is type(read)
        assert read_value(type_, op, words, got) == got  # reading again agrees

    @pytest.mark.parametrize(
        ("type_", "op", "words", "value", "text", "why"),
        [
            (STRING, "=", "wholesale", "wholesale", "retail customers", "not occur"),
            (STRING, "=", "tail", "tail", "retail customers", "not occur"),
            (STRING, "=", " ", " ", "retail customers", "not occur"),
            (STRING, "=", "retail", "wholesale", "retail customers", "those words"),
            (STRING, "=", "3", 3, "tier 3", "those words"),
            (INTEGER, ">", "3", 3, "over 30 units", "not occur"),
            (INTEGER, ">", "3", 3, "over 3,000 units", "not occur"),
            (INTEGER, ">", "3", 3, "over -3 units", "not occur"),
            (INTEGER, ">", "000", 0, "over 3,000 units", "not occur"),
            (INTEGER, ">", "03", 3, "in 2024-03", "not occur"),
            (INTEGER, ">", "2024", 2024, "in 2024-03", "not occur"),
            (INTEGER, ">", "3", 4, "over 3 units", "reads as 3"),
            (INTEGER, "=", "1", True, "tier 1", "reads as 1"),
            (INTEGER, ">", "two", 2, "over two units", "digits"),
            (INTEGER, ">", "3.5", 3, "over 3.5 units", "whole number"),
            (REAL, ">", "a lot", 9.0, "over a lot", "digits"),
            (REAL, ">", "9" * 400, 1.0, "over " + "9" * 400, "out of range"),
            (STATUS, "=", "late", "LATE", "late parcels", "declared values"),
            (STATUS, "=", "late", "LOST", "late parcels", "does not name"),
            (STATUS, "<", "lost", "LOST", "before lost", "is not compared with '<'"),
            (BOOLEAN, "=", "active", "yes", "active ones", "true or false"),
            (BOOLEAN, ">", "active", True, "active ones", "is not compared with '>'"),
            (STRING, "LIKE", "ret", "ret", "like ret", "is not compared with 'LIKE'"),
            (DATE, ">", "March 2024", "2024-03-01", "after March 2024", "full date"),
            (DATE, ">", "2024-03-01", "2024-03-02", "after 2024-03-01", "reads as"),
            (
                TIMESTAMP,
                ">",
                "2024-03-01",
                "2024-03-01",
                "after 2024-03-01",
                "whole day",
            ),
            (TIMESTAMP, "=", "2024-03-01", "2024-03-01", "on 2024-03-01", "whole day"),
            (TIMESTAMP, "<", "noon", "2024-03-01", "before noon", "date and time"),
            (TIMESTAMP, "<", "2024-03-01", "soon", "before 2024-03-01", "reads as"),
        ],
    )
    def test_refused(
        self, type_: PropType, op: str, words: str, value: Any, text: str, why: str
    ) -> None:
        with pytest.raises(InvalidValue, match=why):
            read_value(type_, op, words, value, text)

    @pytest.mark.parametrize("op", ["=", "<=", ">", "!="])
    def test_a_refusal_suggests_no_other_comparison(self, op: str) -> None:
        """A language model would take it, and change the question (#328)."""
        day = "2024-07-01"
        for type_, words in ((TIMESTAMP, day), (STATUS, "lost")):
            if type_ == STATUS and op in ("=", "!="):
                continue
            with pytest.raises(InvalidValue) as refused:
                read_value(type_, op, words, words.upper(), f"to {words}")
            rest = str(refused.value).replace(op, "", 1)
            assert not any(sign in rest for sign in "<>=≤≥≠")


class TestCheckValue:
    """A value given as data, for a slot of a declared type (§8.15)."""

    @pytest.mark.parametrize(
        ("type_", "op", "value", "read"),
        [
            (INTEGER, "=", -1234567, -1234567),
            (REAL, "<", 1e-7, 1e-7),
            (REAL, "<", 1e20, 1e20),
            (REAL, ">", 3, 3.0),
            (STRING, "=", "New York", "New York"),
            (PropType("Boolean"), "=", False, False),
            (PropType("Enum", ("NEW", "OLD")), "=", "NEW", "NEW"),
            (PropType("Date"), ">=", "2024-03-01", "2024-03-01"),
            (PropType("Timestamp"), "<", "2024-03-01", "2024-03-01 00:00:00"),
            (PropType("Timestamp"), "=", "2024-03-01 08:30", "2024-03-01 08:30:00"),
        ],
    )
    def test_inside_the_domain(
        self, type_: PropType, op: str, value: Any, read: Any
    ) -> None:
        got = check_value(type_, op, value)
        assert (got, type(got)) == (read, type(read))

    @pytest.mark.parametrize(
        ("type_", "op", "value"),
        [
            (INTEGER, "=", 2.5),
            (INTEGER, "=", "2"),
            (INTEGER, "=", True),
            (REAL, "<", float("inf")),
            (REAL, "<", float("nan")),
            (STRING, "=", 5),
            (STRING, "=", None),
            (STRING, "=", ["a"]),
            (PropType("Boolean"), "<", True),
            (PropType("Boolean"), "=", 1),
            (PropType("Enum", ("NEW", "OLD")), "=", "new"),
            (PropType("Date"), ">=", "2024-02-30"),
            (PropType("Date"), ">=", "1 March 2024"),
            (PropType("Timestamp"), "=", "2024-03-01"),  # a day is no instant
            (PropType("Timestamp"), "<", "2024-03-01T08:30+02:00"),
        ],
    )
    def test_outside_the_domain(self, type_: PropType, op: str, value: Any) -> None:
        with pytest.raises(InvalidValue):
            check_value(type_, op, value)


class TestWithParameter:
    GROUNDING = grounding(
        "o.revenue",
        "c.tier",
        values=(V("c.region", "=", "EU"), V("o.revenue", ">", 5, "5")),
    )

    def test_the_same_question_at_another_value(self, con: Any) -> None:
        s = space()
        for q in s.questions(self.GROUNDING):
            assert q.point is not None
            point = json.loads(json.dumps(q.point))  # what a stored result holds
            assert s.with_parameter(point, "Customer.region =", "EU").spec == q.spec
            moved = s.with_parameter(point, "Customer.region =", "US")
            asked = grounding(
                "o.revenue",
                "c.tier",
                values=(V("c.region", "=", "US"), V("o.revenue", ">", 5, "5")),
            )
            assert moved.spec in [p.spec for p in s.questions(asked)]
            assert moved.description == q.description.replace("'EU'", "'US'")
            assert moved.point is not None
            assert moved.point["skeleton"] == point["skeleton"]
            assert moved.point["parameters"] == {
                **point["parameters"],
                "Customer.region =": "US",
            }
            assert run(con, moved) != run(con, q)

    def test_refusals(self) -> None:
        s = space()
        point = s.questions(self.GROUNDING)[0].point
        assert point is not None
        with pytest.raises(UnknownIdentifier, match="Customer.region ="):
            s.with_parameter(point, "Customer.region", "US")
        with pytest.raises(InvalidValue, match="Customer.region ="):
            s.with_parameter(point, "Customer.region =", 5)
        skeleton = [["Nowhere"], *point["skeleton"][1:]]
        with pytest.raises(InvalidRuntimeArgument, match="not a question"):
            s.with_parameter({**point, "skeleton": skeleton}, "Customer.region =", "US")
        with pytest.raises(UnsupportedOperation, match="no parameters"):
            DeclaredQuestionSpace().with_parameter(point, "Customer.region =", "US")


class TestDeclaredSpaceKeepsValues:
    SPACE = DeclaredQuestionSpace(
        (
            DeclaredQuestion(spec_of(q_customers()), "All"),
            DeclaredQuestion(spec_of(q_eu()), "EU"),
        )
    )

    def _found(self, *values: GroundedValue) -> list[str]:
        g = grounding(nodes="c", values=values)
        return [q.description for q in self.SPACE.questions(g)]

    def test_a_question_that_would_drop_a_value_is_not_offered(self) -> None:
        assert self._found() == ["All", "EU"]
        assert self._found(V("c.region", "=", "EU")) == ["EU"]
        assert self._found(V("c.region", "=", "US")) == []
        assert self._found(V("c.region", "!=", "EU")) == []


# ---------------------------------------------------------------------------
# Through the pipeline
# ---------------------------------------------------------------------------


def pipeline_world(con: Any) -> World:
    registry = GroundedEntityRegistry(SchemaVocabulary(model()), ALIASES)
    return world(
        con=con,
        registry=registry,
        space=LatticeQuestionSpace(registry, max_anchors=4, max_hops=2),
        relations={
            "customers": "crm",
            "orders": "sales",
            "stores": "sales",
            "campaigns": "sales",
            "links": "sales",
        },
    )


def entity(value: Any, words: str) -> dict[str, Any]:
    region = {"alias": "c", "prop": "region"}
    return {
        "resolved": [{"alias": "o", "prop": "revenue"}],
        "values": [{"ref": region, "op": "=", "words": words, "value": value}],
        "functions": [{"fn": "SUM", "alias": "o", "prop": "revenue", "words": "total"}],
        "unresolved": [],
        "node_aliases": {},
    }


class TestThroughThePipeline:
    async def test_the_filter_is_shown_then_applied(self, con: Any) -> None:
        w = pipeline_world(con)
        c = Conversation(w, Script(entity=entity("EU", "eu")))
        shown = await c.ask("total revenue of my EU customers")
        first = shown["options"][0]["description"]
        assert first.startswith(
            "Total Order revenue; only where Customer region = 'EU'"
        )
        assert w.backend.statements == []  # nothing runs before the user picks
        s = await c.pick(shown, first)
        assert s.error is None and s.final_result.rows == [[185.0]]

    @pytest.mark.parametrize(("value", "words"), [("US", "EU"), ("US", "US")])
    async def test_a_value_the_user_did_not_state_fails(
        self, con: Any, value: str, words: str
    ) -> None:
        w = pipeline_world(con)
        script = Script(entity=entity(value, words))
        s = await Conversation(w, script).ask("total revenue of my EU customers")
        assert (s.error.code, s.error.node) == ("AGENT_OUTPUT", "entity_resolution")
        assert len(script.prompts("entity")) == 3  # the first answer and two retries
        assert w.backend.statements == [] and s.options is None
