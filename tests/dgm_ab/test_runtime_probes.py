"""What the runtime does at the edges of the capability matrix.

These tests describe the runtime; they do not say it is right.  Those in
``TestOutsideSupport`` are the evidence of the rows and limits the matrix
calls unsupported.  When one fails because the runtime improved, change the
matrix row, not the test alone.

Every query goes through the entry point the protocol fixes:
``DGMPlanner(model=…).plan_query(q)`` for ``SQL_DUCKDB``, run on DuckDB.
"""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

import duckdb
import pytest

import sqldim
from sqldim.core.query import dgm
from sqldim.core.query.dgm import (
    PAGE_RANK,
    UNBOUNDED,
    AggRef,
    BridgeHop,
    DGMPlanner,
    DGMQuery,
    NodeExpr,
    PathPred,
    PropRef,
    QueryTarget,
    Repeat,
    ScalarPred,
    VerbHop,
    VerbHopInverse,
    WinRef,
)
from sqldim.core.query.dgm._missing_version import missing_version
from sqldim.core.query.dgm.annotations import (
    Additivity,
    AdditivityKind,
    Conformed,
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
)
from sqldim.core.query.dgm.nl.pipeline import TurnOutcome
from sqldim.core.query.dgm.planner import InvalidQuery, UnsupportedConstruct
from sqldim.core.query.dgm.temporal import (
    ADDED_NODES,
    BEFORE,
    MEETS,
    ROLLING,
    YTD,
    DeltaQuery,
    TemporalAgg,
)
from sqldim.exceptions import SemanticError
from tests.dgm_ab import edge_data, model

REAL, STRING = PropType("Real"), PropType("String")

TABLES = {
    "customer": ("id VARCHAR, region VARCHAR, age DOUBLE", [("C1", "N", 30)]),
    "sale": (
        "id VARCHAR, customer_id VARCHAR, revenue DOUBLE, unit_price DOUBLE",
        [("S1", "C1", 100, 10), ("S2", "C1", 200, 10)],
    ),
    "refund": (
        "id VARCHAR, customer_id VARCHAR, amount DOUBLE",
        [("R1", "C1", 10), ("R2", "C1", 20)],
    ),
    "balance": (
        "id VARCHAR, customer_id VARCHAR, level DOUBLE, day VARCHAR, seats DOUBLE",
        [("B1", "C1", 5, "2024-01-01", 3), ("B2", "C1", 7, "2024-01-02", 4)],
    ),
    # a customer who moves, two order lines, the first split into two parcels
    "member": (
        "vk INTEGER, id VARCHAR, region VARCHAR, valid_from TIMESTAMP, "
        "valid_to TIMESTAMP, is_current BOOLEAN",
        [
            (1, "M1", "South", "2023-01-01", "2024-03-01", False),
            (2, "M1", "North", "2024-03-01", None, True),
        ],
    ),
    "line": (
        "id VARCHAR, member_id VARCHAR, category_id VARCHAR, sold_on TIMESTAMP, "
        "revenue DOUBLE",
        [
            ("L1", "M1", "shoes", "2023-06-01", 600),
            ("L2", "M1", "toys", "2024-05-01", 400),
        ],
    ),
    "parcel": (
        "id VARCHAR, line_id VARCHAR",
        [("P1", "L1"), ("P2", "L1"), ("P3", "L2")],
    ),
    # a ragged hierarchy: shoes < wear < all, toys < all
    "category": (
        "id VARCHAR, parent_id VARCHAR",
        [("shoes", "wear"), ("wear", "all"), ("toys", "all"), ("all", None)],
    ),
}


def _type(
    name: str, kind: NodeKind, event: str | None = None, /, **props: PropType
) -> NodeType:
    columns = {"id": STRING, **props}
    table = NodeTable(name.lower(), ("id",), {c: c for c in columns}, event_time=event)
    return NodeType(name, kind, columns, table)


def _verb(target: str, label: str) -> EdgeType:
    return _edge("Customer", target, label, Holder.TARGET, "customer_id")


def _edge(source: str, target: str, label: str, holder: Holder, key: str) -> EdgeType:
    kind = EdgeKind.VERB if label not in ("split_into", "within") else EdgeKind.BRIDGE
    mapping = ForeignKey(holder, (key,), Reference.ENTITY_KEY)
    return EdgeType(source, target, label, kind, mapping=mapping)


MEMBER = NodeType(
    "Member",
    NodeKind.DIM,
    {"id": STRING, "region": STRING},
    NodeTable(
        "member",
        ("id",),
        {"id": "id", "region": "region"},
        version_key="vk",
        effective_from="valid_from",
        effective_to="valid_to",
    ),
)


MODEL = DGMModel(
    (
        _type("Customer", NodeKind.DIM, region=STRING, age=REAL),
        _type("Sale", NodeKind.FACT, revenue=REAL, unit_price=REAL),
        _type("Refund", NodeKind.FACT, amount=REAL),
        _type("Balance", NodeKind.FACT, "day", level=REAL, day=STRING, seats=REAL),
        MEMBER,
        _type("Line", NodeKind.FACT, revenue=REAL),
        _type("Parcel", NodeKind.FACT),
        _type("Category", NodeKind.DIM),
    ),
    (
        _verb("Sale", "placed"),
        _verb("Refund", "claimed"),
        _verb("Balance", "holds"),
        _edge("Member", "Line", "ordered", Holder.TARGET, "member_id"),
        _edge("Line", "Parcel", "split_into", Holder.TARGET, "line_id"),
        _edge("Category", "Line", "classifies", Holder.TARGET, "category_id"),
        _edge("Category", "Category", "within", Holder.SOURCE, "parent_id"),
    ),
    (
        Grain("Sale", GrainKind.EVENT),
        Grain("Refund", GrainKind.EVENT),
        Grain("Balance", GrainKind.PERIOD),
        Grain("Line", GrainKind.EVENT),
        Additivity("Sale", "unit_price", AdditivityKind.NON_ADDITIVE),
        Additivity("Balance", "seats", AdditivityKind.SEMI_ADDITIVE, {"Customer"}),
        Conformed("Customer", {"Sale", "Refund"}),  # and not with Balance
    ),
    frozenset({"Grain", "Additivity", "Conformed", "Degenerate", "FactlessFact"}),
)


def plan(q: DGMQuery) -> str:
    target = QueryTarget.SQL_DUCKDB
    planner = DGMPlanner(None, None, None, None, target, model=MODEL)  # type: ignore[arg-type]
    return planner.plan_query(q).query_text


def run(q: DGMQuery) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    for name, (columns, rows) in TABLES.items():
        con.execute(f"CREATE TABLE {name} ({columns})")
        marks = ", ".join("?" for _ in rows[0])
        con.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)
    return con.execute(plan(q)).fetchall()


def hop(label: str, table: str, alias: str) -> VerbHop:
    return VerbHop("c", label, alias, table=table, on=f"{alias}.customer_id = c.id")


def customers() -> DGMQuery:
    return DGMQuery().anchor("customer", "c")


def sales() -> DGMQuery:
    return customers().path_join(hop("placed", "sale", "s"))


def balances() -> DGMQuery:
    return customers().path_join(hop("holds", "balance", "b"))


def split_lines(**version: str) -> DGMQuery:
    """Revenue of the lines and their parcels, by the region of the member."""
    split = BridgeHop("l", "split_into", "p", table="parcel", on="p.line_id = l.id")
    q = DGMQuery().anchor("line", "l").join_dim("member", "member_id", "id", **version)
    q.path_join(split).group_by("d_member.region")
    return q.agg(v="SUM(l.revenue)", parcels="COUNT(p.id)")


class TestWithinSupport:
    """Values computed by hand, for what no conformance case executes."""

    def test_min_max_avg_and_count_of_a_measure(self) -> None:
        q = sales().group_by("c.region")
        q.agg(lo="MIN(s.revenue)", hi="MAX(s.revenue)", mid="AVG(s.revenue)")
        assert run(q.agg(n="COUNT(s.id)")) == [("N", 100, 200, 150, 2)]

    def test_equal_measures_of_two_facts_are_two_values(self) -> None:
        q = sales().group_by("c.region").agg(mid="AVG(s.unit_price)", n="COUNT(s.id)")
        assert run(q) == [("N", 10, 2)]

    def test_a_period_measure_summed_within_one_period(self) -> None:
        q = balances().group_by("c.region", "b.day").agg(v="SUM(b.level)")
        assert sorted(run(q)) == [("N", "2024-01-01", 5), ("N", "2024-01-02", 7)]

    def test_a_period_measure_summed_with_its_period_pinned(self) -> None:
        pinned = balances().where(ScalarPred(PropRef("b.day"), "=", "2024-01-02"))
        assert run(pinned.group_by("c.region").agg(v="SUM(b.level)")) == [("N", 7)]

    def test_an_aggregate_without_a_key_is_one_row(self) -> None:
        assert run(DGMQuery().anchor("sale", "s").agg(v="SUM(s.revenue)")) == [(300,)]

    def test_having_keeps_groups_by_their_aggregate(self) -> None:
        q = sales().group_by("s.id").agg(v="SUM(s.revenue)")
        assert run(q.having(ScalarPred(AggRef("v"), ">", 150))) == [("S2", 200)]

    def test_a_filter_that_keeps_nothing_gives_no_rows(self) -> None:
        nowhere = ScalarPred(PropRef("c.region"), "=", "nowhere")
        assert run(sales().where(nowhere).group_by("c.id").agg(n="COUNT(s.id)")) == []

    def test_a_drill_across_over_nothing_gives_no_rows(self) -> None:
        q = sales().path_join(hop("claimed", "refund", "r")).drill_across(["s"], ["r"])
        q.where(ScalarPred(PropRef("c.region"), "=", "nowhere")).group_by("c.region")
        assert run(q.agg(v="SUM(s.revenue)", w="SUM(r.amount)")) == []

    def test_two_facts_without_declared_branches_are_drilled_across(self) -> None:
        q = sales().path_join(hop("claimed", "refund", "r")).group_by("c.id")
        q.agg(over="PATHS", v="SUM(s.revenue)")
        assert run(q) == [("C1", 300)]  # joined row to row it would be 600

    def test_rank_over_the_aggregated_rows(self) -> None:
        q = sales().group_by("s.id").agg(v="SUM(s.revenue)")
        q.window(place="RANK() OVER (ORDER BY v DESC)")
        q.qualify(ScalarPred(WinRef("place"), "<=", 1))
        assert run(q) == [("S2", 200, 1)]

    def test_a_split_line_counts_once_in_the_version_it_reads(self) -> None:
        as_was = split_lines(event_time="sold_on")
        assert sorted(run(as_was)) == [("North", 400, 1), ("South", 600, 2)]
        assert run(split_lines(mode="AS_IS")) == [("North", 1000, 3)]

    def test_a_table_with_no_window_is_valid_at_every_instant(self) -> None:
        # the model declares no window for Parcel, so only the customer depends on τ
        at = split_lines(mode="AS_IS").as_of("2024-06-30")
        assert run(at) == [("North", 1000, 3)]

    def test_revenue_rolls_up_a_ragged_hierarchy(self) -> None:
        own = VerbHopInverse(
            "l", "classifies", "k", table="category", on="k.id = l.category_id"
        )
        up = BridgeHop("k", "within", "a", table="category", on="a.id = k.parent_id")
        q = DGMQuery().anchor("line", "l").path_join(own)
        q.path_join(Repeat(up, 1, UNBOUNDED)).group_by("a.id").agg(v="SUM(l.revenue)")
        assert sorted(run(q)) == [("all", 1000), ("wear", 600)]

    def test_lag_is_null_at_the_start_of_its_partition(self) -> None:
        q = DGMQuery().anchor("sale", "s")
        q.window(before="LAG(s.revenue) OVER (ORDER BY s.id)")
        assert [(r[0], r[-1]) for r in sorted(run(q))] == [("S1", None), ("S2", 100)]


def _shop_plan(q: DGMQuery) -> str:
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB,
                         model=model.build_model())  # type: ignore[arg-type]  # fmt: skip
    return planner.plan_query(q).query_text


class TestRejectedByTheModel:
    """What the declared model forbids is refused, naming the rule (ADR 0018)."""

    def _rejects(self, q: DGMQuery, rule: str) -> None:
        with pytest.raises(InvalidQuery) as caught:
            plan(q)
        assert rule in caught.value.rule

    def test_a_consumed_alias_in_band_3(self) -> None:
        q = sales().group_by("c.id").agg(v="SUM(s.revenue)")
        q.window(place="ROW_NUMBER() OVER (ORDER BY s.revenue)")
        with pytest.raises(InvalidQuery, match="consumed 's'"):
            run(q)

    def test_a_rank_without_an_order(self) -> None:
        q = sales().group_by("c.id").agg(v="SUM(s.revenue)")
        with pytest.raises(InvalidQuery, match="RANK needs an ORDER BY"):
            run(q.window(place="RANK() OVER ()"))

    def test_a_missing_version_without_a_policy(self) -> None:
        """No customer has a version in 2022, and neither policy is a default."""
        q = DGMQuery().anchor("fact_order_line", "o").as_of("2022-12-31")
        q.join_dim("dim_customer", "customer_id", "customer_id", mode="AS_IS")
        q.group_by("d_dim_customer.region").agg(n="COUNT(o.order_line_id)")
        with edge_data.shop() as con:
            with pytest.raises(duckdb.ConversionException) as raised:
                con.execute(_shop_plan(q)).fetchall()
        refusal = missing_version(raised.value)
        assert refusal is not None and refusal.policy == "UNSTATED"

    def test_an_instant_is_not_widened_to_an_interval(self) -> None:
        with pytest.raises(SemanticError, match="TO2"):
            MEETS("s.sold_on", "r.sold_on")  # type: ignore[arg-type]

    def test_sum_of_a_non_additive_measure(self) -> None:
        self._rejects(sales().group_by("c.region").agg(v="SUM(s.unit_price)"), "AD3")

    def test_sum_of_a_period_measure_over_time(self) -> None:
        self._rejects(balances().group_by("c.region").agg(v="SUM(b.level)"), "AD2")

    def test_sum_over_a_forbidden_dimension(self) -> None:
        self._rejects(balances().group_by("b.day").agg(v="SUM(b.seats)"), "AD2")

    def test_sum_of_a_dimension_attribute(self) -> None:
        self._rejects(customers().group_by("c.region").agg(v="SUM(c.age)"), "§2.4")

    def test_an_edge_the_model_does_not_declare(self) -> None:
        q = customers().path_join(hop("invented", "sale", "s"))
        self._rejects(q.group_by("c.id").agg(n="COUNT(s.id)"), "§2.1")

    def test_a_drill_across_on_a_dimension_that_is_not_conformed(self) -> None:
        q = sales().path_join(hop("holds", "balance", "b")).drill_across(["s"], ["b"])
        q.group_by("c.region").agg(v="SUM(s.revenue)", w="MAX(b.level)")
        self._rejects(q, "§3.2")


class TestOutsideSupport:
    """The runtime refuses, fails, or has no such construct."""

    # -- refused with a typed error ------------------------------------------

    @pytest.mark.parametrize(
        "ordering",
        [
            BEFORE("s.id", "s.id"),
            MEETS(("s.id", "s.id"), ("s.id", "s.id")),
        ],
        ids=["point", "interval"],
    )
    def test_a_temporal_ordering_is_refused(self, ordering: Any) -> None:
        with pytest.raises(UnsupportedConstruct, match="not lowered"):
            plan(sales().where(ordering))

    def test_band_3_over_a_drill_across_is_refused(self) -> None:
        q = sales().path_join(hop("claimed", "refund", "r")).drill_across(["s"], ["r"])
        q.group_by("c.region").agg(v="SUM(s.revenue)")
        with pytest.raises(UnsupportedConstruct, match="Band 3"):
            plan(q.window(place="RANK() OVER (ORDER BY v)"))

    def test_a_graph_algorithm_is_refused(self) -> None:
        rank = NodeExpr(PAGE_RANK(0.85, 20), "c").to_sql()
        with pytest.raises(UnsupportedConstruct):
            plan(customers().group_by("c.id").agg(v=rank))

    @pytest.mark.parametrize(
        "window", [YTD(), ROLLING("30 days")], ids=["ytd", "rolling"]
    )
    def test_a_time_window_is_refused(self, window: Any) -> None:
        agg = TemporalAgg("SUM", PropRef("b.level"), PropRef("b.day"), window)
        q = balances().group_by("c.region").agg(over="PATHS", v=agg.to_sql())
        with pytest.raises(UnsupportedConstruct, match="not one SQL expression"):
            plan(q)

    # -- planned, then failed by the backend ---------------------------------

    def test_a_comparison_of_two_types_fails_in_the_backend(self) -> None:
        with pytest.raises(duckdb.ConversionException):
            run(customers().where(ScalarPred(PropRef("c.age"), ">", "abc")))

    def test_no_groups_fail_in_the_backend(self) -> None:
        q = sales().group_by("c.id").agg(v="SUM(s.revenue)")
        with pytest.raises(duckdb.InvalidInputException):
            run(q.window(part="NTILE(0) OVER (ORDER BY v)"))

    def test_a_delta_query_renders_only_a_comment(self) -> None:
        sql = DeltaQuery("2024-01-01", "2024-02-01", ADDED_NODES("Sale")).to_sql()
        assert sql.startswith("-- Q_delta") and "\n" not in sql

    def test_a_path_aggregate_renders_no_path(self) -> None:
        link = BridgeHop("s", "via", "p", table="link", on="p.sale_id = s.id")
        agg = dgm.PathAgg("s", link, dgm.ALL(), "SUM", "s.revenue * p.weight")
        assert agg.to_sql() == "SUM(s.revenue * p.weight)"

    # -- no construct ----------------------------------------------------------

    @pytest.mark.parametrize("name", ["LATEST", "EARLIEST", "Monitor", "TemporalJoin"])
    def test_the_construct_does_not_exist(self, name: str) -> None:
        assert not hasattr(dgm, name)

    def test_a_path_predicate_has_no_empty_domain_policy(self) -> None:
        assert "on_empty" not in inspect.signature(PathPred).parameters

    def test_no_component_validates_causal_acyclicity(self) -> None:
        # §2.4 records the outcome as GraphStatistics.causal_acyclic
        sources = Path(sqldim.__file__).parent.rglob("*.py")
        assert not [f for f in sources if "causal_acyclic" in f.read_text("utf-8")]

    def test_a_turn_cannot_end_as_ambiguous_or_underspecified(self) -> None:
        words = ("AMBIG", "UNDERSPEC", "MISSING")
        assert not [o for o in TurnOutcome if any(w in o.value for w in words)]
