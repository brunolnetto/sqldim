"""``COUNT(x)`` of an alias counts the instances of ``x`` (NodeArg, §4.2, #295)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    BridgeHop,
    DGMPlanner,
    DGMQuery,
    QueryTarget,
    Repeat,
    VerbHop,
    VerbHopInverse,
)
from sqldim.core.query.dgm._entities import count_bound, counted_alias
from sqldim.core.query.dgm.planner import UnsupportedConstruct
from tests.query.test_dgm_plan_validity import MODEL

ROWS = """
CREATE TABLE line (id VARCHAR, client VARCHAR);
INSERT INTO line VALUES ('L1', 'C1'), ('L2', 'C1'), ('L3', 'C2'), ('L4', 'C9');
-- L1 was split into two parcels, and L3 has none
CREATE TABLE parcel (id VARCHAR, line VARCHAR, note VARCHAR);
INSERT INTO parcel VALUES ('P1', 'L1', NULL), ('P2', 'L1', NULL), ('P3', 'L2', 'x');
CREATE TABLE refund (id VARCHAR, client VARCHAR);
INSERT INTO refund VALUES ('R1', 'C2'), ('R2', 'C2');
CREATE TABLE client (vk INTEGER, id VARCHAR, is_current BOOLEAN);
INSERT INTO client VALUES (1, 'C1', TRUE), (2, 'C2', TRUE);
"""
SPLIT = "p.line = l.id"


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as c:
        c.execute(ROWS)
        yield c


def lines(on: str = SPLIT, optional: bool = False) -> DGMQuery:
    hop = VerbHop("l", "sent", "p", table="parcel", on=on)
    return DGMQuery().anchor("line", "l").path_join(hop, optional=optional)


def rows(con: Any, q: DGMQuery) -> list:
    """Both renderings give one answer."""
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB)  # type: ignore[arg-type]
    answers = [
        sorted(con.execute(sql).fetchall())
        for sql in (planner.plan_query(q).query_text, q.to_sql())
    ]
    assert answers[0] == answers[1]
    return answers[0]


@pytest.mark.parametrize(
    ("call", "over", "count"),
    [
        ("COUNT(l)", "ENTITIES", 2),  # L1 and L2 have parcels
        ("COUNT(l)", "PATHS", 3),
        ("count( L )", "ENTITIES", 2),
        ("COUNT(DISTINCT l)", "PATHS", 2),
        ("COUNT(p)", "ENTITIES", 3),
        ("COUNT(l.id)", "ENTITIES", 2),
        ("COUNT(*)", "ENTITIES", 3),
        ("COUNT(p) - COUNT(l)", "ENTITIES", 1),
    ],
)
def test_over_a_fan_out(con: Any, call: str, over: str, count: int) -> None:
    assert rows(con, lines().agg(over=over, n=call)) == [(count,)]


def test_in_each_group(con: Any) -> None:
    q = lines().group_by("l.client").agg(n="COUNT(l)", m="COUNT(p)")
    assert rows(con, q) == [("C1", 2, 3)]


@pytest.mark.parametrize(
    ("over", "call"),
    [("ENTITIES", "COUNT(p)"), ("PATHS", "COUNT(p)"), ("PATHS", "COUNT(DISTINCT p)")],
)
def test_nothing_counts_as_zero(con: Any, over: str, call: str) -> None:
    """An outer join leaves a row of NULLs, which is still a value in DuckDB."""
    q = lines(optional=True).group_by("l.id").agg(over=over, n=call)
    assert rows(con, q) == [("L1", 2), ("L2", 1), ("L3", 0), ("L4", 0)]


def test_the_other_end_of_an_outer_join_is_counted(con: Any) -> None:
    assert rows(con, lines(optional=True).agg(n="COUNT(l)")) == [(4,)]


def test_an_entity_reached_through_its_versions(con: Any) -> None:
    q = DGMQuery().anchor("line", "l")
    q.join_dim("client", "client", "id", mode="AS_IS", node_resolution="LAX")
    assert rows(con, q.agg(n="COUNT(d_client)")) == [(2,)]


def test_in_each_branch_of_a_drill_across(con: Any) -> None:
    q = DGMQuery().anchor("client", "c")
    q.path_join(VerbHop("c", "bought", "l", table="line", on="l.client = c.id"))
    q.path_join(VerbHop("c", "got", "r", table="refund", on="r.client = c.id"))
    q.drill_across(["l"], ["r"]).group_by("c.id")
    assert rows(con, q.agg(n="COUNT(l)", m="COUNT(r)")) == [("C1", 2, 0), ("C2", 1, 2)]


@pytest.mark.parametrize(
    "on", ["p.line = l.id OR p.note = l.id", "p.line >= l.id", "lower(p.line) = l.id"]
)
def test_a_join_that_does_not_tell_what_it_matched(on: str) -> None:
    q = lines(on, optional=True)
    with pytest.raises(UnsupportedConstruct, match="COUNT\\(p.<key>\\)"):
        q.agg(n="COUNT(p)").to_sql()
    assert "p.id" in lines(on, optional=True).agg(n="COUNT(p.id)").to_sql()
    assert "COUNT(DISTINCT p)" in lines(on).agg(n="COUNT(p)").to_sql()


def test_an_optional_repeat_does_not_tell_either() -> None:
    up = BridgeHop("l", "after", "x", table="line", on="x.id = l.client")
    q = DGMQuery().anchor("line", "l").path_join(Repeat(up, 1, 2), optional=True)
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB)  # type: ignore[arg-type]
    with pytest.raises(UnsupportedConstruct, match="bound to nothing"):
        planner.plan_query(q.agg(n="COUNT(x)"))


def test_a_filter_on_the_call_is_refused() -> None:
    with pytest.raises(UnsupportedConstruct, match="FILTER or OVER"):
        lines().agg(n="COUNT(l) FILTER (WHERE p.note = 'x')").to_sql()


def test_only_a_count_reads_an_alias() -> None:
    assert counted_alias("SUM", "l", ["l"]) is None
    assert counted_alias("COUNT", "l.id", ["l"]) is None
    assert count_bound("SUM(l) + COUNT(1)", {"l": None}) == "SUM(l) + COUNT(1)"


def test_a_column_with_no_alias_is_refused_over_a_model() -> None:
    bought = VerbHopInverse(
        "s", "placed", "c", table="customer", on="c.id = s.customer_id"
    )
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=MODEL)  # type: ignore[arg-type]

    def plan(call: str, *hops: Any) -> str:
        q = DGMQuery().anchor("sale", "s")
        for hop in hops:
            q.path_join(hop)
        return planner.plan_query(q.agg(n=call)).query_text

    assert plan("COUNT(s)", bought) and plan("COUNT(order_no)")
    with pytest.raises(UnsupportedConstruct, match="qualify it"):
        plan("COUNT(order_no)", bought)
