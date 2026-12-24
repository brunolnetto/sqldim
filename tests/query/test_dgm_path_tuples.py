"""A node with no path instance (§5.2.1, D57, ADR 0023)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    UNBOUNDED,
    BridgeHop,
    DGMQuery,
    PropRef,
    Repeat,
    ScalarPred,
)
from sqldim.core.query.dgm.planner._ir_identity import dag_hash
from sqldim.core.query.dgm.runtime import decode_spec, encode_spec
from sqldim.exceptions import SemanticError
from tests.query.test_dgm_plan_validity import SCHEMA, customers, hop, plan

# C1 has two sales, C2 one and C3 none; C2 and C3 were referred by C1
PLACED = hop("placed", "sale", "s")
REFERRER = BridgeHop(
    "c", "referred_by", "r", table="customer", on="r.id = c.referrer_id"
)


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as c:
        c.execute(SCHEMA)
        yield c


def counted(join: Any, end: str, optional: bool) -> DGMQuery:
    q = customers().path_join(join, optional=optional).group_by("c.id")
    return q.agg(n=f"COUNT({end}.id)")


ANSWERS = [
    (counted(PLACED, "s", False), [("C1", 2), ("C2", 1)]),
    (counted(PLACED, "s", True), [("C1", 2), ("C2", 1), ("C3", 0)]),
]


@pytest.mark.parametrize(("q", "rows"), ANSWERS, ids=["dropped", "optional"])
def test_the_planner_to_sql_and_a_stored_spec_agree(con, q, rows) -> None:
    ir = plan(q).ir
    stored = decode_spec(encode_spec(ir)).ir
    assert dag_hash(stored) == dag_hash(ir)
    for sql in (plan(q).query_text, q.to_sql()):
        assert sorted(con.execute(sql).fetchall()) == rows


def test_other_aggregates_of_a_kept_node_are_null(con) -> None:
    q = customers().path_join(PLACED, optional=True).group_by("c.id")
    sql = plan(q.agg(v="SUM(s.revenue)")).query_text
    assert ("C3", None) in con.execute(sql).fetchall()


def test_the_two_forms_are_two_questions() -> None:
    dropped, kept = (dag_hash(plan(q).ir) for q, _ in ANSWERS)
    assert dropped != kept


@pytest.mark.parametrize(
    ("minimum", "optional", "rows"),
    [
        (1, False, [("C2", 1), ("C3", 1)]),
        (1, True, [("C1", 0), ("C2", 1), ("C3", 1)]),
        (0, False, [("C1", 1), ("C2", 2), ("C3", 2)]),  # the node itself
    ],
)
def test_repeat(con, minimum: int, optional: bool, rows) -> None:
    q = counted(Repeat(REFERRER, minimum, UNBOUNDED), "r", optional)
    assert sorted(con.execute(plan(q).query_text).fetchall()) == rows


def test_a_condition_on_an_optional_alias_drops_the_kept_node(con) -> None:
    q = counted(PLACED, "s", True).where(ScalarPred(PropRef("s.revenue"), ">", 0))
    assert sorted(con.execute(plan(q).query_text).fetchall()) == ANSWERS[0][1]


@pytest.mark.parametrize("repeat", [False, True])
def test_a_path_from_an_optional_node_must_be_optional(repeat: bool) -> None:
    onward = BridgeHop("r", "referred_by", "g", table="customer",
                       on="g.id = r.referrer_id")  # fmt: skip
    q = customers().path_join(REFERRER, optional=True)
    with pytest.raises(SemanticError, match="optional=True"):
        q.path_join(Repeat(onward, 1, 2) if repeat else onward)
    q.path_join(Repeat(onward, 1, 2) if repeat else onward, optional=True)
