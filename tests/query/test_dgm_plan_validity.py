"""``DGMPlanner(model=…)`` against the rules of §2.1, §2.4 and §5.2.2 (#236).

Each rejected query stands next to a valid neighbour that is executed on
DuckDB and compared with a value computed by hand.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    UNBOUNDED,
    AND,
    AggRef,
    BridgeHop,
    Compose,
    DGMPlanner,
    DGMQuery,
    PathPred,
    PropRef,
    QueryTarget,
    Repeat,
    ScalarPred,
    VerbHop,
    VerbHopInverse,
)
from sqldim.core.query.dgm.algebra import ComposeOp, QuestionAlgebra
from sqldim.core.query.dgm.annotations import (
    Additivity,
    AdditivityKind,
    Conformed,
    Degenerate,
    FactlessFact,
    Grain,
    GrainKind,
)
from sqldim.core.query.dgm.model import (
    DGMModel,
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
from sqldim.core.query.dgm.planner import (
    ExportPlan,
    InvalidQuery,
    UnsafeFragment,
    UnsupportedConstruct,
)
from sqldim.core.query.dgm.preds import RawPred

REAL, INT, STRING = PropType("Real"), PropType("Integer"), PropType("String")
DIM, FACT = NodeKind.DIM, NodeKind.FACT
VERB, BRIDGE = EdgeKind.VERB, EdgeKind.BRIDGE

SCHEMA = """
CREATE TABLE customer (id VARCHAR, region VARCHAR, age DOUBLE, referrer_id VARCHAR);
INSERT INTO customer VALUES ('C1','N',30,NULL), ('C2','N',40,'C1'), ('C3','S',50,'C1');
CREATE TABLE sale (id VARCHAR, customer_id VARCHAR, store_id VARCHAR, revenue DOUBLE,
                   unit_price DOUBLE, order_no INTEGER, channel VARCHAR);
INSERT INTO sale VALUES ('S1','C1','T1',100,10,7,'web'), ('S2','C1','T1',200,20,7,'shop'),
                        ('S3','C2','T2',50,10,8,'web');
CREATE TABLE refund (id VARCHAR, customer_id VARCHAR, store_id VARCHAR, amount DOUBLE);
INSERT INTO refund VALUES ('R1','C1','T1',10), ('R2','C1','T1',20), ('R3','C3','T2',5);
CREATE TABLE balance (id VARCHAR, customer_id VARCHAR, level DOUBLE, day VARCHAR,
                      seats DOUBLE, note VARCHAR);
INSERT INTO balance VALUES ('B1','C1',5,'2024-01-01',3,'x'), ('B2','C1',7,'2024-01-02',4,'x'),
                           ('B3','C2',1,'2024-01-01',2,'x');
CREATE TABLE visit (id VARCHAR, customer_id VARCHAR, minutes DOUBLE);
INSERT INTO visit VALUES ('V1','C1',9), ('V2','C1',9);
CREATE TABLE store (id VARCHAR, city VARCHAR);
INSERT INTO store VALUES ('T1','X'), ('T2','Y');
CREATE TABLE campaign (id VARCHAR, name VARCHAR);
INSERT INTO campaign VALUES ('K1','spring'), ('K2','summer');
CREATE TABLE touch (customer_id VARCHAR, campaign_id VARCHAR);
INSERT INTO touch VALUES ('C1','K1'), ('C1','K2'), ('C2','K1');
"""


def _type(name: str, kind: NodeKind, event: str | None = None, /, **props) -> NodeType:
    table = NodeTable(name.lower(), ("id",), {c: c for c in props}, event_time=event)
    return NodeType(name, kind, props, table)


def _fk(source: str, target: str, label: str, column: str, kind=VERB) -> EdgeType:
    m = ForeignKey(Holder.TARGET, (column,), Reference.ENTITY_KEY)
    return EdgeType(source, target, label, kind, mapping=m)


KINDS = frozenset({"Grain", "Additivity", "Conformed", "Degenerate", "FactlessFact"})
MODEL = DGMModel(
    (
        _type("Customer", DIM, region=STRING, age=REAL),
        _type("Store", DIM, city=STRING),
        _type("Campaign", DIM, name=STRING),
        _type("Sale", FACT, revenue=REAL, unit_price=REAL, order_no=INT,
              channel=STRING),
        _type("Refund", FACT, amount=REAL),
        _type("Balance", FACT, "day", level=REAL, day=STRING, seats=REAL, note=STRING),
        _type("Visit", FACT, minutes=REAL),
    ),
    (
        _fk("Customer", "Sale", "placed", "customer_id"),
        _fk("Customer", "Refund", "claimed", "customer_id"),
        _fk("Customer", "Balance", "holds", "customer_id"),
        _fk("Customer", "Visit", "made", "customer_id"),
        _fk("Store", "Sale", "sold", "store_id"),
        _fk("Store", "Refund", "took_back", "store_id"),
        EdgeType("Customer", "Customer", "referred_by", BRIDGE,
                 mapping=ForeignKey(Holder.SOURCE, ("referrer_id",),
                                    Reference.ENTITY_KEY)),
        EdgeType("Customer", "Campaign", "touched_by", BRIDGE, many_to_many=True,
                 mapping=RelationTable("touch", ("customer_id",), ("campaign_id",),
                                       Reference.ENTITY_KEY)),
    ),
    (
        Grain("Sale", GrainKind.EVENT),
        Grain("Refund", GrainKind.EVENT),
        Grain("Balance", GrainKind.PERIOD),
        Additivity("Sale", "unit_price", AdditivityKind.NON_ADDITIVE),
        Additivity("Balance", "seats", AdditivityKind.SEMI_ADDITIVE, {"Customer"}),
        Degenerate("order_no", "Sale"),
        FactlessFact("Visit"),
        Conformed("Customer", {"Sale", "Refund"}),
    ),
    KINDS,
)  # fmt: skip


def without(kind: str) -> DGMModel:
    """MODEL with Σ undeclared for *kind*."""
    sigma = tuple(a for a in MODEL.sigma if type(a).__name__ != kind)
    return replace(MODEL, sigma=sigma, sigma_kinds=KINDS - {kind})


def plan(q: DGMQuery, model: DGMModel | None = MODEL) -> ExportPlan:
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=model)  # type: ignore[arg-type]
    return planner.plan_query(q)


@pytest.fixture(scope="module")
def con() -> Any:
    c = duckdb.connect()
    c.execute(SCHEMA)
    yield c
    c.close()


def hop(label: str, table: str, alias: str, start: str = "c") -> VerbHop:
    return VerbHop(start, label, alias, table=table, on=f"{alias}.customer_id = c.id")


def customers() -> DGMQuery:
    return DGMQuery().anchor("customer", "c")


def sales() -> DGMQuery:
    return customers().path_join(hop("placed", "sale", "s"))


def balances() -> DGMQuery:
    return customers().path_join(hop("holds", "balance", "b"))


def both() -> DGMQuery:
    return sales().path_join(hop("claimed", "refund", "r"))


def eq(ref: str, value: object) -> ScalarPred:
    return ScalarPred(PropRef(ref), "=", value)


def rejected(q: DGMQuery, rule: str, text: str = "") -> None:
    with pytest.raises(InvalidQuery, match=text) as e:
        plan(q)
    assert e.value.rule == rule


def undecided(q: DGMQuery, text: str, model: DGMModel = MODEL) -> None:
    with pytest.raises(UnsupportedConstruct, match=text):
        plan(q, model)


DAY1 = "2024-01-01"


class TestAdditivity:
    @pytest.mark.parametrize(
        ("q", "rule"),
        [
            (sales().agg(v="SUM(s.unit_price)"), "AD3"),
            (sales().agg(v="sum(s.UNIT_PRICE) / COUNT(s.id)"), "AD3"),
            (sales().agg(v="SUM(CASE WHEN s.channel = 'web' THEN s.unit_price END)"),
             "AD3"),
            (sales().agg(v="SUM(s.revenue + COALESCE(s.unit_price, 0))"), "AD3"),
            (sales().agg(v="PRODUCT(s.unit_price)"), "AD3"),
            (sales().agg(v="SUM(-CAST(s.unit_price AS INTEGER) * 2)"), "AD3"),
            (balances().agg(v="SUM(b.level)"), "AD2"),
            (balances().group_by("c.region").agg(v="SUM(b.level)"), "AD2"),
            (balances().group_by("substr(b.day, 1, 7) AS m").agg(v="SUM(b.level)"),
             "AD2"),
            (balances().where(ScalarPred(PropRef("b.day"), ">", DAY1))
             .agg(v="SUM(b.level)"), "AD2"),
            (balances().where(RawPred(f"b.day = '{DAY1}' OR c.region = 'N'"))
             .agg(v="SUM(b.level)"), "AD2"),
            (balances().group_by("b.day").agg(v="SUM(b.seats)"), "AD2"),
            (balances().group_by("c.region").agg(v="SUM(b.seats)"), "AD2"),
            (customers().agg(v="SUM(c.age)"), "§2.4"),
            (sales().agg(v="SUM(c.age)"), "§2.4"),
            (sales().agg(v="SUM(s.order_no)"), "§2.4"),
            (balances().agg(v="SUM(b.note)"), "§4.2"),
            (customers().path_join(hop("made", "visit", "v")).agg(x="SUM(v.minutes)"),
             "Rule 1b"),
            (customers().path_join(hop("made", "visit", "v")).agg(x="MAX(v.minutes)"),
             "Rule 1b"),
        ],
    )  # fmt: skip
    def test_rejected(self, q: DGMQuery, rule: str) -> None:
        rejected(q, rule)

    @pytest.mark.parametrize(
        ("q", "rows"),
        [
            (sales().group_by("c.region").agg(v="SUM(s.revenue)"),
             [("N", 350), ("S", None)]),
            (sales().agg(v="SUM(s.revenue * 2) / 100"), [(7,)]),
            (sales().agg(v="SUM(CASE WHEN s.unit_price > 10 THEN s.revenue ELSE 0 END)"),
             [(200,)]),
            (sales().agg(lo="MIN(s.unit_price)", hi="MAX(s.unit_price)"), [(10, 20)]),
            (balances().group_by("b.day").where(eq("c.region", "N"))
             .agg(v="SUM(b.level)"), [(DAY1, 6), ("2024-01-02", 7)]),
            (balances().where(eq("b.day", DAY1)).agg(v="SUM(b.level)"), [(6,)]),
            (balances().where(AND(RawPred(f"'{DAY1}' = b.day"), eq("c.region", "N")))
             .agg(v="SUM(b.level)"), [(6,)]),
            (balances().where(eq("c.region", "N")).agg(v="AVG(b.level)"), [(13 / 3,)]),
            (balances().group_by("c.id").agg(v="SUM(b.seats)"),
             [("C1", 7), ("C2", 2), ("C3", None)]),
            (balances().where(eq("b.customer_id", "C1")).agg(v="SUM(b.seats)"), [(7,)]),
            (customers().agg(a="AVG(c.age)", lo="MIN(c.age)", n="COUNT(c.age)"),
             [(40, 30, 3)]),
            (DGMQuery().anchor("balance").group_by("day").sum("level"),
             [(DAY1, 6), ("2024-01-02", 7)]),
            (DGMQuery().anchor("balance", "b").agg(
                v=f"SUM(b.level) FILTER (WHERE b.day = '{DAY1}')"), [(6,)]),
            (customers().path_join(hop("made", "visit", "v")).agg(n="COUNT(v.minutes)"),
             [(2,)]),
        ],
    )  # fmt: skip
    def test_valid_neighbours_are_answered(self, con, q, rows) -> None:
        got = con.execute(plan(q).query_text).fetchall()
        assert sorted(got, key=str) == rows

    def test_having_and_ranking_are_checked_too(self) -> None:
        q = sales().group_by("c.id").agg(v="SUM(s.revenue)")
        rejected(q.having(RawPred("SUM(s.unit_price) > 1")), "AD3")
        q = sales().group_by("c.id").agg(v="SUM(s.revenue)")
        rejected(q.window(p="RANK() OVER (ORDER BY SUM(s.unit_price))"), "AD3")

    def test_a_window_sums_over_its_partition(self, con: Any) -> None:
        def q(partition: str) -> DGMQuery:
            over = f"SUM(level) OVER (PARTITION BY {partition})"
            return DGMQuery().anchor("balance").window(v=over)

        rejected(q("customer_id"), "AD2")
        rows = con.execute(plan(q("day")).query_text).fetchall()
        assert sorted((r[0], r[-1]) for r in rows) == [("B1", 6), ("B2", 7), ("B3", 6)]

    def test_summing_a_sum_again_needs_the_axis_too(self, con: Any) -> None:
        def q(over: str) -> DGMQuery:
            grouped = balances().where(RawPred("b.id IS NOT NULL"))
            grouped.group_by("b.day", "c.region").agg(v="SUM(b.level)")
            return grouped.window(total=f"SUM(v) OVER ({over})")

        rejected(q(""), "AD2")
        rows = con.execute(plan(q("PARTITION BY b.day")).query_text).fetchall()
        assert sorted(r[-1] for r in rows) == [6, 7]

    def test_an_aggregate_named_as_the_column_it_reads(self, con: Any) -> None:
        q = DGMQuery().anchor("sale").agg(revenue="SUM(revenue)")
        assert con.execute(plan(q).query_text).fetchall() == [(350,)]
        q = DGMQuery().anchor("balance").group_by("day").agg(level="SUM(level)")
        rejected(q.window(total="SUM(level) OVER ()"), "AD2")

    def test_names_no_sum_depends_on_need_no_alias(self, con: Any) -> None:
        q = sales().where(RawPred("channel = 'web'")).group_by("channel")
        rows = con.execute(plan(q.agg(n="COUNT(s.id)", again="channel")).query_text)
        assert rows.fetchall() == [("web", 2, "web")]

    def test_the_average_of_a_rate_carries_a_warning(self) -> None:
        got = plan(sales().agg(v="AVG(s.unit_price)")).warnings
        assert len(got) == 1 and got[0].startswith("AD3: AVG(s.unit_price)")
        assert plan(sales().agg(v="AVG(s.revenue)")).warnings == ()


class TestUndecided:
    """What the model does not decide is refused, never taken as allowed."""

    @pytest.mark.parametrize(
        ("expr", "text"),
        [
            ("SUM(s.revenue * s.unit_price)", "product, a ratio"),
            ("SUM(s.revenue / s.unit_price)", "product, a ratio"),
            ("SUM(ln(s.revenue))", "product, a ratio"),
            ("list_sum(list(s.revenue))", "neither a GroupBy key nor inside"),
            ("MEDIAN(s.revenue)", "neither a GroupBy key nor inside"),
            ("SUM(s.store_id)", "no property of Sale"),
            ("SUM(revenue)", "qualify it"),
            ("SUM(s.revenue +)", "not one SQL expression"),
        ],
    )
    def test_an_aggregate_that_cannot_be_decided(self, expr: str, text: str) -> None:
        undecided(sales().agg(v=expr), text)

    @pytest.mark.parametrize("sql", ["SUM(s.revenue), 1", "1 WHERE TRUE", "1 LIMIT 1"])
    def test_text_that_is_not_one_expression(self, sql: str) -> None:
        with pytest.raises(UnsupportedConstruct):
            plan(sales().agg(v=sql))

    def test_a_fragment_that_reads_a_relation_keeps_its_own_error(self) -> None:
        with pytest.raises(UnsafeFragment):
            plan(sales().agg(v="SUM(s.revenue) FROM sale"))

    @pytest.mark.parametrize(
        ("kind", "q"),
        [
            ("Additivity", sales().agg(v="SUM(s.revenue)")),
            ("Grain", sales().agg(v="SUM(s.revenue)")),
            ("Degenerate", sales().agg(v="SUM(s.revenue)")),
            ("FactlessFact", sales().agg(v="MAX(s.revenue)")),
            ("Conformed", both().group_by("c.id").agg(v="SUM(s.revenue)")),
        ],
    )
    def test_an_annotation_kind_the_model_leaves_open(self, kind, q) -> None:
        undecided(q, f"does not declare {kind}", without(kind))

    def test_only_the_kinds_a_query_needs_are_asked_for(self) -> None:
        bare = replace(MODEL, sigma=(), sigma_kinds=frozenset())
        plan(sales().group_by("c.region").agg(n="COUNT(s.id)"), bare)

    def test_a_fact_without_a_grain(self) -> None:
        sigma = tuple(a for a in MODEL.sigma if a != Grain("Sale", GrainKind.EVENT))
        undecided(sales().agg(v="SUM(s.revenue)"), "no Grain",
                  replace(MODEL, sigma=sigma))  # fmt: skip

    def test_a_periodic_fact_without_an_event_time(self) -> None:
        nodes = tuple(
            replace(n, mapping=replace(n.mapping, event_time=None))  # type: ignore[type-var]
            for n in MODEL.node_types
        )
        q = balances().group_by("b.day").agg(v="SUM(b.level)")
        undecided(q, "event_time", replace(MODEL, node_types=nodes))

    def test_a_relation_the_model_does_not_map(self) -> None:
        undecided(DGMQuery().anchor("ledger", "l"), "maps no node type")

    def test_a_relation_of_two_node_types(self) -> None:
        twin = replace(MODEL.node_types[0], name="Person")
        two = replace(MODEL, node_types=(*MODEL.node_types, twin))
        undecided(customers(), "several node types", two)

    def test_a_property_of_an_edge(self) -> None:
        q = customers().path_join(
            BridgeHop("c", "touched_by", "t", table="touch", on="t.customer_id = c.id")
        )
        undecided(q.agg(v="SUM(t.customer_id)"), "property of an edge")

    def test_without_a_model_nothing_is_checked(self) -> None:
        assert plan(sales().agg(v="SUM(s.unit_price)"), None).warnings == ()


class TestEntityAxis:
    """AD2 over a dimension reached by several verb edges."""

    def model(self) -> DGMModel:
        second = _fk("Customer", "Balance", "guarantees", "guarantor_id")
        return replace(MODEL, edge_types=(*MODEL.edge_types, second))

    def test_one_role_does_not_confine_the_other(self) -> None:
        q = balances().group_by("c.id").agg(v="SUM(b.seats)")
        with pytest.raises(InvalidQuery, match="not summable across Customer"):
            plan(q, self.model())
        q = balances().group_by("c.id", "b.guarantor_id").agg(v="SUM(b.seats)")
        plan(q, self.model())

    def test_a_customer_further_away_does_not_confine(self) -> None:
        up = BridgeHop("c", "referred_by", "p", table="customer",
                       on="p.id = c.referrer_id")  # fmt: skip
        rejected(balances().path_join(up).group_by("p.id").agg(v="SUM(b.seats)"), "AD2")


class TestHops:
    @pytest.mark.parametrize(
        ("h", "text"),
        [
            (hop("invented", "sale", "s"), "invented"),
            (hop("claimed", "sale", "s"), "from Customer to Sale"),
            (VerbHopInverse("c", "placed", "s", table="sale",
                            on="s.customer_id = c.id"), "is traversed this way with VerbHop"),
            (BridgeHop("c", "placed", "s", table="sale", on="s.customer_id = c.id"),
             "bridge hop"),
            (BridgeHop("c", "sold", "t", table="touch", on="t.customer_id = c.id"),
             ""),
        ],
    )  # fmt: skip
    def test_a_hop_over_no_declared_edge(self, h: Any, text: str) -> None:
        if h.table == "touch":  # the bridge table does reach a Customer
            plan(customers().path_join(h))
        else:
            rejected(customers().path_join(h), "§2.1", text)

    def test_a_bridge_table_joins_the_types_it_stores(self, con: Any) -> None:
        def q(label: str, table: str) -> DGMQuery:
            into = BridgeHop("c", "touched_by", "t", table="touch",
                             on="t.customer_id = c.id")  # fmt: skip
            out = BridgeHop("t", label, "k", table=table, on="k.id = t.campaign_id")
            return customers().path_join(into).path_join(out)

        got = q("touched_by", "campaign").group_by("k.name").agg(n="COUNT(c.id)")
        rows = con.execute(plan(got).query_text).fetchall()
        assert sorted(rows, key=str) == [("spring", 2), ("summer", 1), (None, 1)]
        rejected(q("touched_by", "store"), "§2.1", "touched_by and Store")

    def test_a_hop_whose_on_leaves_its_start_out(self) -> None:
        h = VerbHop("c", "placed", "s", table="sale", on="s.id = s.id")
        undecided(customers().path_join(h), "does not relate 'c' to 's'")

    def test_a_hop_from_an_alias_outside_the_context(self) -> None:
        h = VerbHop("z", "placed", "s", table="sale", on="s.customer_id = c.id")
        undecided(customers().path_join(h), "")

    def test_a_dimension_join_needs_an_edge(self, con: Any) -> None:
        def q(table: str, fk: str, fact: str = "sale") -> DGMQuery:
            joined = DGMQuery().anchor(fact, "s").as_of("2024-01-01")
            return joined.join_dim(table, fk, "id", mode="AS_IS")

        plan(q("store", "store_id").group_by("d_store.city").agg(v="SUM(s.revenue)"))
        rejected(q("store", "store_id", "balance"), "§2.1", "from Balance to Store")

    @pytest.mark.parametrize(("label", "ok"), [("placed", True), ("invented", False)])
    def test_the_hops_of_a_path_predicate(self, label: str, ok: bool) -> None:
        pred = PathPred("c", hop(label, "sale", "x"), eq("x.channel", "web"))
        q = customers().where(AND(pred, eq("c.region", "N")))
        plan(q) if ok else rejected(q, "§2.1", "invented")

    @pytest.mark.parametrize(("label", "ok"), [("referred_by", True), ("knows", False)])
    def test_the_body_of_a_repeat(self, label: str, ok: bool) -> None:
        up = BridgeHop("c", label, "p", table="customer", on="p.id = c.referrer_id")
        q = customers().path_join(Repeat(up, 1, UNBOUNDED)).group_by("p.id")
        q.agg(n="COUNT(c.id)")
        plan(q) if ok else rejected(q, "§2.1", "knows")


class TestConstellation:
    def test_undeclared_branches_are_evaluated_by_drill_across(self, con: Any) -> None:
        q = both().group_by("c.id")
        q.agg(over="PATHS", v="SUM(s.revenue)", w="SUM(r.amount)", n="COUNT(r.id)")
        rows = [r for r in con.execute(plan(q).query_text).fetchall() if any(r[1:])]
        assert sorted(rows) == [
            ("C1", 300, 30, 2), ("C2", 50, None, 0), ("C3", None, 5, 1),
        ]  # fmt: skip
        assert q._branches == ()  # the caller's query is left as it was

    def test_the_same_plan_as_the_declared_one(self) -> None:
        def q() -> DGMQuery:
            return both().group_by("c.id").agg(v="SUM(s.revenue)", w="SUM(r.amount)")

        assert plan(q()).ir == plan(q().drill_across(["s"], ["r"])).ir

    def test_a_filter_and_having_go_to_the_drill_across(self, con: Any) -> None:
        q = both().where(eq("s.channel", "web")).group_by("c.id")
        q.agg(v="SUM(s.revenue)", w="SUM(r.amount)")
        q.having(ScalarPred(AggRef("v"), ">", 60))
        assert con.execute(plan(q).query_text).fetchall() == [("C1", 100, 30)]

    def test_no_aggregate_would_pair_the_facts(self) -> None:
        rejected(both(), "§3.2", "pair facts")

    def test_a_dimension_that_is_not_conformed(self) -> None:
        q = DGMQuery().anchor("store", "t")
        q.path_join(VerbHop("t", "sold", "s", table="sale", on="s.store_id = t.id"))
        q.path_join(VerbHop("t", "took_back", "r", table="refund",
                            on="r.store_id = t.id"))  # fmt: skip
        q.group_by("t.city").agg(v="SUM(s.revenue)")
        rejected(q, "§3.2", "through Store")
        rejected(q.drill_across(["s"], ["r"]), "§3.2", "through Store")

    def test_a_key_of_another_dimension(self) -> None:
        up = BridgeHop("c", "referred_by", "p", table="customer",
                       on="p.id = c.referrer_id")  # fmt: skip
        touched = BridgeHop("c", "touched_by", "t", table="touch",
                            on="t.customer_id = c.id")  # fmt: skip
        named = BridgeHop("t", "touched_by", "k", table="campaign",
                          on="k.id = t.campaign_id")  # fmt: skip
        plan(both().path_join(up).group_by("p.region").agg(v="SUM(s.revenue)"))
        q = both().path_join(touched).path_join(named).group_by("k.name")
        rejected(q.agg(v="SUM(s.revenue)"), "DA2", "Campaign|k.name")

    def test_branches_that_are_not_those_of_the_joins(self) -> None:
        q = both().path_join(hop("holds", "balance", "b")).group_by("c.id")
        q.drill_across(["s", "r"], ["b"]).agg(n="COUNT(s.id)", m="COUNT(b.id)")
        wider = Conformed("Customer", {"Sale", "Refund", "Balance"})
        sigma = tuple(a for a in MODEL.sigma if not isinstance(a, Conformed))
        with pytest.raises(InvalidQuery, match="make the fact branches b | r | s"):
            plan(q, replace(MODEL, sigma=(*sigma, wider)))

    def test_two_facts_on_one_path_are_one_branch(self, con: Any) -> None:
        returned = EdgeType("Sale", "Refund", "returned_as", BRIDGE)
        m = replace(MODEL, edge_types=(*MODEL.edge_types, returned))
        h = BridgeHop("s", "returned_as", "r", table="refund",
                      on="r.store_id = s.store_id AND r.customer_id = s.customer_id")  # fmt: skip
        q = sales().path_join(h).group_by("c.id")
        q.agg(v="SUM(s.revenue)", n="COUNT(r.id)")
        rows = con.execute(plan(q, m).query_text).fetchall()
        assert sorted(rows) == [("C1", 300, 2), ("C2", 50, 0), ("C3", None, 0)]


def test_every_query_of_an_algebra_is_checked() -> None:
    def alg(expr: str) -> QuestionAlgebra:
        a = QuestionAlgebra()
        a.add("x", sales().group_by("c.id").agg(v="SUM(s.revenue)"))
        a.add("y", sales().group_by("c.id").agg(v=expr))
        a.compose("x", ComposeOp.UNION, "y", name="z")
        return a

    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=MODEL)  # type: ignore[arg-type]
    with pytest.raises(InvalidQuery, match="AD3"):
        planner.plan_query(alg("SUM(s.unit_price)"), final="z")
    assert planner.plan_query(alg("AVG(s.unit_price)"), final="z").warnings


def test_a_composed_path_is_checked_hop_by_hop() -> None:
    back = VerbHopInverse("x", "sold", "t", table="store", on="t.id = x.store_id")
    q = customers()
    plan(q.where(PathPred("c", Compose(hop("placed", "sale", "x"), back),
                          eq("t.city", "X"))))  # fmt: skip
