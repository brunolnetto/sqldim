"""A bare name in Having, Window and Qualify is an output (§5.1, §5.2.3, #296)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    AND,
    NOT,
    OR,
    AggRef,
    DGMPlanner,
    DGMQuery,
    QueryTarget,
    ScalarPred,
    WinRef,
)
from sqldim.core.query.dgm._outputs import read_outputs
from sqldim.core.query.dgm.planner import InvalidQuery
from tests.query.test_dgm_plan_validity import MODEL

ROWS = """
CREATE TABLE f AS SELECT * FROM (VALUES
    ('a', 1, 5), ('a', 2, 6), ('b', 3, 20), ('c', 4, 6)) t(k, id, revenue);
"""


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as c:
        c.execute(ROWS)
        yield c


def planner(**more: Any) -> DGMPlanner:
    return DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, **more)  # type: ignore[arg-type]


def rows(con: Any, q: DGMQuery) -> list:
    """Both renderings give one answer."""
    answers = [
        sorted(con.execute(sql).fetchall())
        for sql in (planner().plan_query(q).query_text, q.to_sql())
    ]
    assert answers[0] == answers[1]
    return answers[0]


def by_k() -> DGMQuery:
    return DGMQuery().anchor("f", "f").group_by("f.k").agg(revenue="SUM(f.revenue)")


# --------------------------------------------------------------------------
# An output with the name of a column
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("window", "values"),
    [
        ("RANK() OVER (ORDER BY revenue DESC)", [2, 1, 3]),
        ('RANK() OVER (ORDER BY "revenue" DESC)', [2, 1, 3]),
        ("rank() over (order by REVENUE desc)", [2, 1, 3]),
        ("SUM(revenue) OVER (ORDER BY f.k)", [11, 31, 37]),
        ("LAG(revenue, 1) OVER (ORDER BY f.k)", [None, 11, 20]),
        ("revenue / SUM(revenue) OVER ()", [11 / 37, 20 / 37, 6 / 37]),
    ],
)
def test_a_window_reads_the_aggregate(con: Any, window: str, values: list) -> None:
    assert [r[2] for r in rows(con, by_k().window(w=window))] == values


def test_a_window_reads_the_aggregate_and_not_the_key_of_the_same_name(
    con: Any,
) -> None:
    """DuckDB read the key, 6, 20 and 5, and gave no error."""
    q = DGMQuery().anchor("f", "f").group_by("f.revenue").agg(revenue="COUNT(*)")
    ranked = rows(con, q.window(place="RANK() OVER (ORDER BY revenue DESC)"))
    assert ranked == [(5, 1, 2), (6, 2, 1), (20, 1, 2)]


def test_having_reads_the_aggregate_and_not_the_key_of_the_same_name(con: Any) -> None:
    q = DGMQuery().anchor("f", "f").group_by("f.revenue").agg(revenue="COUNT(*)")
    assert rows(con, q.having(ScalarPred(AggRef("revenue"), ">", 1))) == [(6, 2)]


def test_every_part_of_a_condition_is_read(con: Any) -> None:
    def total(op: str, value: int) -> ScalarPred:
        return ScalarPred(AggRef("revenue"), op, value)

    q = by_k().having(OR(NOT(total("<=", 11)), AND(total(">", 5), total("<", 7))))
    assert rows(con, q) == [("b", 20), ("c", 6)]


def test_qualify_reads_the_window_and_not_the_column(con: Any) -> None:
    """Without Agg, each row had its own revenue compared, and gave no error."""
    q = (
        DGMQuery()
        .anchor("f", "f")
        .window(revenue="SUM(f.revenue) OVER (PARTITION BY k)")
    )
    q.qualify(ScalarPred(WinRef("revenue"), "=", 11))
    assert [r[1] for r in rows(con, q)] == [1, 2]


def test_qualify_reads_a_window_over_an_aggregate(con: Any) -> None:
    q = by_k().window(id="ROW_NUMBER() OVER (ORDER BY revenue DESC)")
    assert rows(con, q.qualify(ScalarPred(WinRef("id"), "=", 1))) == [("b", 20, 1)]


# --------------------------------------------------------------------------
# What is a name
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "out"),
    [
        ("n + 1", "SUM(x.v) + 1"),
        ("x.n + n", "x.n + SUM(x.v)"),
        ("'n' || n || 'é' || n", "'n' || SUM(x.v) || 'é' || SUM(x.v)"),
        ("n(2)", "n(2)"),
        ("r * 2", "(a + b) * 2"),
        ("first_value(n) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
         "first_value(SUM(x.v)) OVER "
         "(ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        ("n > (SELECT max(n) FROM t)", "SUM(x.v) > (SELECT max(n) FROM t)"),
        ("n >", "n >"),
        ("other", "other"),
    ],
)  # fmt: skip
def test_only_a_bare_name_is_replaced(sql: str, out: str) -> None:
    outputs = {"n": "SUM(x.v)", "r": "a + b", "ROW": "0", "rows": "0"}
    assert read_outputs(sql, outputs) == out


# --------------------------------------------------------------------------
# An alias that the aggregation consumed
# --------------------------------------------------------------------------


def sales(*keys: str) -> DGMQuery:
    q = DGMQuery().anchor("sale", "s").group_by(*keys)
    return q.agg(total="SUM(s.revenue)")


@pytest.mark.parametrize(
    "window",
    [
        "RANK() OVER (ORDER BY s.revenue)",
        "RANK() OVER (PARTITION BY s.revenue ORDER BY total)",
        "RANK() OVER (ORDER BY abs(s.revenue) DESC)",
        "LAG(s.revenue, 1) OVER (ORDER BY total)",
        "SUM(s.revenue) OVER ()",
        "total / s.revenue",
        "CASE WHEN s.revenue > 1 THEN total END",
    ],
)
def test_a_consumed_alias_is_rejected(window: str) -> None:
    with pytest.raises(InvalidQuery, match="consumed 's'"):
        planner(model=MODEL).plan_query(sales("s.order_no").window(w=window))


@pytest.mark.parametrize(
    "window",
    [
        "RANK() OVER (PARTITION BY s.order_no ORDER BY total)",
        "RANK() OVER (ORDER BY SUM(s.revenue))",
        "RANK() OVER (ORDER BY total + count(s.revenue))",
    ],
)
def test_a_key_and_an_aggregate_are_not_consumed(window: str) -> None:
    assert planner(model=MODEL).plan_query(sales("s.order_no").window(w=window))


def test_an_expression_that_is_a_key_is_not_consumed() -> None:
    q = sales("s.revenue + 1").window(w="RANK() OVER (ORDER BY s.revenue  +  1)")
    assert planner(model=MODEL).plan_query(q)


def test_without_an_aggregation_nothing_is_consumed() -> None:
    q = DGMQuery().anchor("sale", "s").window(w="RANK() OVER (ORDER BY s.revenue)")
    assert planner(model=MODEL).plan_query(q)


# --------------------------------------------------------------------------
# A rank needs an order (#306)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "call",
    [
        "ROW_NUMBER()",
        "rank()",
        "DENSE_RANK()",
        "NTILE(2)",
        "LEAD(revenue, 1)",
        "LAG(revenue)",
        "PERCENT_RANK()",
        "CUME_DIST()",
    ],
)
@pytest.mark.parametrize("over", ["()", "(PARTITION BY f.k)"])
def test_a_rank_without_an_order_is_rejected(call: str, over: str) -> None:
    q = by_k().window(place=f"1 + {call} OVER {over}")
    for render in (q.to_sql, lambda: planner().plan_query(q)):
        with pytest.raises(InvalidQuery, match=r"^§5\.2\.3: place: \w+ needs an ORDER"):
            render()


@pytest.mark.parametrize(
    "window",
    [
        "RANK() OVER (ORDER BY revenue)",
        "SUM(SUM(f.revenue)) OVER ()",
        "COUNT(*) OVER (PARTITION BY f.k)",
    ],
)
def test_an_ordered_rank_and_an_aggregate_are_accepted(con: Any, window: str) -> None:
    assert len(rows(con, by_k().window(w=window))) == 3
