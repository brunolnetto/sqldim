"""What a query reads at τ: the version of an Anchor and the edges of every hop
(§2.5, §2.6, D62, #294, #300)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    EVENTUALLY,
    GLOBALLY,
    NOT,
    SHORTEST,
    UNBOUNDED,
    AggRef,
    BridgeHop,
    DGMPlanner,
    DGMQuery,
    PathPred,
    PropRef,
    Quantifier,
    QueryTarget,
    Repeat,
    ScalarPred,
    VerbHop,
    VerbHopInverse,
)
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
from sqldim.core.query.dgm.planner import UnsupportedConstruct

ROWS = """
CREATE TABLE customer (vk INTEGER, id VARCHAR, region VARCHAR,
                       valid_from TIMESTAMP, valid_to TIMESTAMP);
INSERT INTO customer VALUES
    (1, 'C1', 'North', NULL, '2024-03-01'), (2, 'C1', 'South', '2024-03-01', NULL),
    (3, 'C2', 'North', '2024-01-01', NULL), (4, 'C3', 'South', NULL, '2024-04-01');
-- a refund stores the version of the customer it was loaded against
CREATE TABLE refund (id VARCHAR, customer_vk INTEGER, amount DOUBLE, day DATE,
                     valid_from TIMESTAMP, valid_to TIMESTAMP);
INSERT INTO refund VALUES ('R1', 1, 10, '2024-02-01', NULL, NULL),
                          ('R2', 2, 20, '2024-05-01', NULL, NULL),
                          ('R3', 3, 40, '2024-05-02', NULL, NULL);
CREATE TABLE member (customer_id VARCHAR, club VARCHAR,
                     valid_from TIMESTAMP, valid_to TIMESTAMP);
INSERT INTO member VALUES ('C1', 'K1', NULL, '2024-02-01'), ('C1', 'K2', '2024-02-01', NULL);
CREATE TABLE club (id VARCHAR);
INSERT INTO club VALUES ('K1'), ('K2');
-- a post was replaced by the next one, and withdrawn at valid_to
CREATE TABLE post (id VARCHAR, next VARCHAR, topic VARCHAR,
                   valid_from TIMESTAMP, valid_to TIMESTAMP);
INSERT INTO post VALUES ('A', 'B', 'x', NULL, NULL),
                        ('B', 'C', 'y', NULL, '2024-04-01'), ('C', NULL, 'z', NULL, NULL);
"""
KINDS = (Additivity, Conformed, Degenerate, FactlessFact, Grain)
BEFORE, AFTER = "2024-02-15", "2024-06-01"
STRING, REAL, DATE = PropType("String"), PropType("Real"), PropType("Date")
CUSTOMER = NodeTable(
    "customer", ("id",), {"region": "region"}, version_key="vk",
    effective_from="valid_from", effective_to="valid_to",
)  # fmt: skip


POST = NodeTable(
    "post", ("id",), {"topic": "topic"},
    effective_from="valid_from", effective_to="valid_to",
)  # fmt: skip


def model(customer: NodeTable = CUSTOMER) -> DGMModel:
    refund = NodeTable("refund", ("id",), {"amount": "amount", "day": "day"})
    held = RelationTable(
        "member", ("customer_id",), ("club",), Reference.ENTITY_KEY,
        valid_from="valid_from", valid_to="valid_to",
    )  # fmt: skip
    stored = ForeignKey(Holder.TARGET, ("customer_vk",), Reference.VERSION_KEY)
    return DGMModel(
        node_types=(
            NodeType("Customer", NodeKind.DIM, {"region": STRING}, customer),
            NodeType("Refund", NodeKind.FACT, {"amount": REAL, "day": DATE}, refund),
            NodeType("Club", NodeKind.DIM, {}, NodeTable("club", ("id",))),
            NodeType("Post", NodeKind.DIM, {"topic": STRING}, POST),
        ),
        edge_types=(
            EdgeType("Customer", "Refund", "got", EdgeKind.VERB, mapping=stored),
            EdgeType("Customer", "Club", "in", EdgeKind.BRIDGE, mapping=held,
                     many_to_many=True, validity=True),
            EdgeType("Customer", "Customer", "referred", EdgeKind.BRIDGE,
                     mapping=stored),
            EdgeType("Post", "Post", "replaced_by", EdgeKind.BRIDGE, mapping=ForeignKey(
                Holder.SOURCE, ("next",), Reference.ENTITY_KEY)),
        ),
        sigma=(
            Grain("Refund", GrainKind.PERIOD),
            Additivity("Refund", "amount", AdditivityKind.ADDITIVE),
        ),
        sigma_kinds=frozenset(k.__name__ for k in KINDS),
    )  # fmt: skip


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as c:
        c.execute(ROWS)
        yield c


def plan(q: DGMQuery, declared: DGMModel | None) -> str:
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=declared)  # type: ignore[arg-type]
    return planner.plan_query(q).query_text


def got(**hop: Any) -> VerbHop:
    on = hop.pop("on", "r.customer_vk = c.vk")
    return VerbHop("c", "got", "r", table="refund", on=on)


def customers(at: str | None = AFTER) -> DGMQuery:
    q = DGMQuery().anchor("customer", "c").group_by("c.id", "c.region")
    return q if at is None else q.as_of(at)


NOW = [("C1", "South"), ("C2", "North")]


@pytest.mark.parametrize(
    ("at", "rows"),
    [
        (BEFORE, [("C1", "North"), ("C2", "North"), ("C3", "South")]),
        ("2024-03-01", [("C1", "South"), ("C2", "North"), ("C3", "South")]),
        (AFTER, NOW),
        ("2023-01-01", [("C1", "North"), ("C3", "South")]),
    ],
)
def test_one_version_of_each_entity(con: Any, at: str, rows: list) -> None:
    assert sorted(con.execute(plan(customers(at), model())).fetchall()) == rows


def test_a_filter_reads_the_same_version(con: Any) -> None:
    q = customers().where(ScalarPred(PropRef("c.region"), "=", "North"))
    assert con.execute(plan(q, model())).fetchall() == [("C2", "North")]


def test_the_window_is_read_from_the_columns_the_model_names(con: Any) -> None:
    con.execute(
        "CREATE OR REPLACE VIEW client AS SELECT vk, id, region, "
        "valid_from AS since, valid_to AS until FROM customer"
    )
    table = replace(
        CUSTOMER, relation="client", effective_from="since", effective_to="until"
    )
    q = DGMQuery().anchor("client", "c").group_by("c.id", "c.region").as_of(AFTER)
    assert sorted(con.execute(plan(q, model(table))).fetchall()) == NOW


def test_without_an_instant_every_version_is_read(con: Any) -> None:
    assert len(con.execute(plan(customers(None), model())).fetchall()) == 4


def test_without_a_model_the_anchor_is_read_as_it_is() -> None:
    assert "valid_from" not in plan(customers(), None)
    assert "valid_from" not in customers().to_sql()


def test_an_anchor_with_one_row_for_each_entity_is_not_filtered() -> None:
    q = DGMQuery().anchor("club", "k").group_by("k.id").as_of(AFTER)
    assert "WHERE" not in plan(q, model())


def test_an_edge_table_is_read_at_the_instant(con: Any) -> None:
    q = DGMQuery().anchor("member", "m").group_by("m.club").as_of(AFTER)
    assert con.execute(plan(q, model())).fetchall() == [("K2",)]


def test_versions_without_a_window_are_refused() -> None:
    table = replace(CUSTOMER, effective_from=None, effective_to=None)
    with pytest.raises(UnsupportedConstruct, match="no validity window"):
        plan(customers(), model(table))
    assert plan(customers(None), model(table))


# --------------------------------------------------------------------------
# A fact that stores an earlier version
# --------------------------------------------------------------------------


def test_a_fact_of_an_earlier_version_still_belongs_to_the_entity(con: Any) -> None:
    """R1 was loaded against version 1 of C1, and the anchor reads version 2."""
    q = customers().path_join(got()).agg(total="SUM(r.amount)", n="COUNT(r.id)")
    rows = sorted(con.execute(plan(q, model())).fetchall())
    assert rows == [("C1", "South", 30.0, 2), ("C2", "North", 40.0, 1)]


def test_a_joined_row_is_counted_once(con: Any) -> None:
    q = customers().path_join(got()).agg(over="PATHS", n="COUNT(r.id)")
    q.having(ScalarPred(AggRef("n"), ">", 1))
    assert con.execute(plan(q, model())).fetchall() == [("C1", "South", 2)]


@pytest.mark.parametrize(
    ("quantifier", "least", "ids"),
    [
        (Quantifier.EXISTS, 10, ["C1", "C2"]),
        (Quantifier.EXISTS, 40, ["C2"]),
        (Quantifier.FORALL, 20, ["C2"]),  # R1, of the earlier version, is 10
        (Quantifier.FORALL, 10, ["C1", "C2"]),
    ],
)
def test_a_path_predicate_reads_every_fact_of_the_entity(
    con: Any, quantifier: Quantifier, least: int, ids: list[str]
) -> None:
    enough = ScalarPred(PropRef("r.amount"), ">=", least)
    pred = PathPred("c", got(), enough, quantifier=quantifier)

    def answer(p: Any) -> list[str]:
        rows = con.execute(plan(customers().where(p), model())).fetchall()
        return sorted(r[0] for r in rows)

    assert answer(pred) == ids
    assert answer(NOT(pred)) == [i for i in ("C1", "C2") if i not in ids]


def _refused(q: DGMQuery, why: str) -> None:
    with pytest.raises(UnsupportedConstruct, match=why):
        plan(q, model())


def test_forms_that_would_lose_or_repeat_a_fact_are_refused() -> None:
    _refused(customers().path_join(got(), optional=True), "optional path join")
    some = ScalarPred(PropRef("r.amount"), ">", 0)
    shortest = PathPred("c", got(), some, strategy=SHORTEST())
    _refused(customers().where(shortest), "strategy or a temporal mode")
    both = got(on="r.customer_vk = c.vk AND c.region = 'North'")
    _refused(customers().path_join(both), "two versions")


def test_a_repeat_over_the_version_key_is_refused() -> None:
    again = BridgeHop("c", "referred", "x", table="customer", on="x.customer_vk = c.vk")
    repeated = PathPred(
        "c", Repeat(again, 1, UNBOUNDED), ScalarPred(PropRef("x.region"), "=", "South")
    )
    repeated.temporal_mode = EVENTUALLY
    _refused(customers().where(repeated), "a Repeat, a strategy or a temporal mode")


# --------------------------------------------------------------------------
# Every hop at τ (#300)
# --------------------------------------------------------------------------


def joined(**hop: Any) -> BridgeHop:
    on = hop.pop("on", "m.customer_id = c.id")
    return BridgeHop("c", "in", "m", table="member", on=on)


def in_club(club: str, **more: Any) -> PathPred:
    is_club = ScalarPred(PropRef("m.club"), "=", club)
    return PathPred("c", more.pop("path", joined()), is_club, **more)


def ids(con: Any, q: DGMQuery) -> list[str]:
    return sorted({r[0] for r in con.execute(plan(q, model())).fetchall()})


@pytest.mark.parametrize(
    ("at", "club", "found"),
    [
        ("2024-01-15", "K1", ["C1"]),
        ("2024-01-15", "K2", []),
        (AFTER, "K1", []),
        (AFTER, "K2", ["C1"]),
        ("2024-02-01", "K1", []),  # the window is half-open
        ("2024-02-01", "K2", ["C1"]),
    ],
)
def test_a_path_predicate_follows_the_edges_valid_at_the_instant(
    con: Any, at: str, club: str, found: list[str]
) -> None:
    assert ids(con, customers(at).where(in_club(club))) == found


def test_every_path_is_every_path_valid_at_the_instant(con: Any) -> None:
    """C1 left K1, so all of its clubs at τ are K2."""
    every = in_club("K2", quantifier=Quantifier.FORALL)
    assert ids(con, customers().where(every)) == ["C1"]
    assert ids(con, customers("2024-01-15").where(every)) == []


def test_without_an_instant_a_path_follows_every_edge(con: Any) -> None:
    for club in ("K1", "K2"):
        assert ids(con, customers(None).where(in_club(club))) == ["C1"]


def test_an_alternative_in_the_join_does_not_escape_the_window(con: Any) -> None:
    either = joined(on="m.customer_id = c.id OR m.customer_id = c.region")
    assert ids(con, customers().where(in_club("K1", path=either))) == []
    q = customers().path_join(either).group_by("m.club")
    assert [r[2] for r in con.execute(plan(q, model())).fetchall()] == ["K2"]
    rows = con.execute(q.to_sql()).fetchall()  # it filters the join, not the anchor
    assert {r[2] for r in rows} == {"K2"}


def test_a_join_to_a_table_with_no_window_has_no_condition(con: Any) -> None:
    club = BridgeHop("m", "in", "k", table="club", on="k.id = m.club")
    q = DGMQuery().anchor("member", "m").path_join(club).group_by("k.id").as_of(AFTER)
    assert con.execute(plan(q, model())).fetchall() == [("K2",)]
    assert "k.valid_from" not in plan(q, model())


def test_a_second_hop_from_a_version_read_at_the_instant(con: Any) -> None:
    """From a membership to its customer, version 2, and to the refund of version 1."""
    who = BridgeHop("m", "in", "c", table="customer", on="c.id = m.customer_id")
    q = DGMQuery().anchor("member", "m").path_join(who).path_join(got()).as_of(AFTER)
    q.group_by("c.region").agg(total="SUM(r.amount)")
    assert con.execute(plan(q, model())).fetchall() == [("South", 30.0)]


def test_a_stored_version_is_read_as_it_is(con: Any) -> None:
    """§2.5, AS_WAS: no interval lookup, so an earlier version is not lost."""
    whose = VerbHopInverse("r", "got", "c", table="customer", on="c.vk = r.customer_vk")
    q = DGMQuery().anchor("refund", "r").path_join(whose).as_of(AFTER)
    q.group_by("c.region").agg(total="SUM(r.amount)")
    rows = sorted(con.execute(plan(q, model())).fetchall())
    assert rows == [("North", 50.0), ("South", 20.0)]


@pytest.mark.parametrize("mode", [EVENTUALLY, GLOBALLY])
def test_the_stored_version_is_not_a_position_of_the_path(con: Any, mode: Any) -> None:
    enough = ScalarPred(PropRef("r.amount"), ">=", 20)
    pred = PathPred("c", got(), enough, temporal_mode=mode)
    assert ids(con, customers().where(pred)) == ["C1", "C2"]


@pytest.mark.parametrize(("at", "found"), [(BEFORE, ["A", "B"]), (AFTER, [])])
def test_a_repeat_stops_at_what_is_not_valid(con: Any, at: str, found: list) -> None:
    """A reaches C through B, which was withdrawn in April."""
    after = BridgeHop("p", "replaced_by", "n", table="post", on="n.id = p.next")
    is_z = ScalarPred(PropRef("n.topic"), "=", "z")
    pred = PathPred("p", Repeat(after, 1, UNBOUNDED), is_z, temporal_mode=EVENTUALLY)
    q = DGMQuery().anchor("post", "p").where(pred).group_by("p.id").as_of(at)
    assert ids(con, q) == found
