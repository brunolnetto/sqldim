"""The contract accepts the shop and refuses each invalid change (#203)."""

from __future__ import annotations

import ast
import inspect
from collections.abc import Iterator

import duckdb
import pytest

from tests.dgm_ab import contract, data_page, edge_data, evidence, model
from tests.dgm_ab.capabilities import CAPABILITIES
from tests.dgm_ab.edge_data import EDGE_CASES, INVALID, EdgeCase

COLUMNS = {f"{t}.{c.name}": c for t, columns in model.TABLES.items() for c in columns}
NEEDS = {(c.id, n.slug) for c in CAPABILITIES for n in c.needs}


@pytest.fixture(scope="module")
def shop() -> Iterator[duckdb.DuckDBPyConnection]:
    with edge_data.shop() as con:
        yield con


def test_committed_page_is_current() -> None:
    assert data_page.committed() == data_page.render(), (
        "regenerate: PYTHONPATH=. python -m tests.dgm_ab.data_page --write"
    )


# --------------------------------------------------------------------------
# The declarations
# --------------------------------------------------------------------------


def test_the_declarations_name_real_columns() -> None:
    assert set(contract.NULLS) <= set(COLUMNS)
    timed = {n for n, c in COLUMNS.items() if c.type in ("DATE", "TIMESTAMP")}
    assert set(contract.TIMES) == timed  # every time column says what it measures
    assert set(contract.TIMES.values()) == set(contract.TIME_ROLES)


def test_the_grains_are_the_declared_keys() -> None:
    assert set(contract.GRAINS) == set(model.TABLES)
    for table, key in contract.GRAINS.items():
        roles = {c.name: c.role for c in model.TABLES[table]}
        version = [n for n, r in roles.items() if r == "version key"]
        keys = version or [n for n, r in roles.items() if r.startswith("key")]
        assert set(keys) <= set(key) <= set(roles)
        assert not keys or list(key) == keys


def test_load_time_is_not_a_second_validity() -> None:
    """One column has the load time, on a type without versions."""
    loads = [n for n, role in contract.TIMES.items() if role == contract.LOAD]
    assert loads == ["fact_delivery_event.loaded_at"]
    assert not any(
        n.startswith("fact_delivery_event.") and role == contract.VALID
        for n, role in contract.TIMES.items()
    )


def test_the_contract_does_not_use_the_runtime() -> None:
    for module in (contract, edge_data):
        tree = ast.parse(inspect.getsource(module))
        found = {
            n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)
        } | {
            a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
        }
        assert not any(name.startswith("sqldim") for name in found)


# --------------------------------------------------------------------------
# Valid data
# --------------------------------------------------------------------------


def test_the_shop_satisfies_the_contract(shop: duckdb.DuckDBPyConnection) -> None:
    assert contract.violations(shop) == {}


def test_every_null_that_is_allowed_occurs(shop: duckdb.DuckDBPyConnection) -> None:
    """The data shows each meaning of NULL, next to a value."""
    for name in contract.NULLS:
        table, column = name.split(".")
        found = shop.execute(
            f"SELECT COUNT(*) FILTER ({column} IS NULL), COUNT({column}) FROM {table}"
        ).fetchone()
        assert found is not None and min(found) > 0, name


# --------------------------------------------------------------------------
# Edge cases
# --------------------------------------------------------------------------

EACH = pytest.mark.parametrize("case", EDGE_CASES, ids=lambda c: c.slug)


def test_the_catalogue_is_consistent() -> None:
    assert len({c.slug for c in EDGE_CASES}) == len(EDGE_CASES)
    for case in EDGE_CASES:
        assert case.needs and set(case.needs) <= NEEDS, case.slug
        assert set(case.spec) <= set(evidence.sections()), case.slug


@EACH
def test_the_data_of_an_edge_case_exists(
    shop: duckdb.DuckDBPyConnection, case: EdgeCase
) -> None:
    for item in case.data.split():
        table, _, value = item.partition(":")
        key = contract.GRAINS[table]
        same = " AND ".join(
            f"coalesce(CAST({k} AS VARCHAR), '') IN (?, ? || ' 00:00:00')" for k in key
        )
        parts = [p for v in value.split("/") for p in (v, v)]
        found = shop.execute(f"SELECT COUNT(*) FROM {table} WHERE {same}", parts)
        assert found.fetchone() == (1,), item


@EACH
def test_the_answer_worked_out_by_hand(
    shop: duckdb.DuckDBPyConnection, case: EdgeCase
) -> None:
    got = shop.execute(case.sql).fetchall()
    assert got == list(case.answer)
    kinds = [[type(v) for v in row] for row in got]
    assert kinds == [[type(v) for v in row] for row in case.answer]  # money is exact


@EACH
def test_the_data_tells_the_mistake_apart(
    shop: duckdb.DuckDBPyConnection, case: EdgeCase
) -> None:
    assert shop.execute(case.mistake).fetchall() != list(case.answer)


# --------------------------------------------------------------------------
# Invalid data
# --------------------------------------------------------------------------


@pytest.mark.parametrize("name", INVALID)
def test_an_invalid_change_breaks_exactly_its_rules(name: str) -> None:
    with edge_data.broken(name) as con:
        assert set(contract.violations(con)) == INVALID[name].breaks


def test_every_rule_of_the_shop_can_fail() -> None:
    broken = set().union(*(i.breaks for i in INVALID.values()))
    assert {r.name for r in contract.SHOP} <= broken
    assert {i.need for i in INVALID.values()} - {None} <= NEEDS


def _spoil(rule: str) -> str:
    """A statement that breaks one of the rules derived from the declarations."""
    kind, _, where = rule.partition(":")
    table, _, column = where.partition(".")
    if kind == "unique":
        return f"INSERT INTO {table} SELECT * FROM {table} LIMIT 1"
    value = "NULL"
    if kind == "reference":
        value = {"DATE": "DATE '1900-01-01'", "INTEGER": "-1"}.get(
            COLUMNS[where].type, "'nobody'"
        )
    return f"UPDATE {table} SET {column} = {value}"


@pytest.mark.parametrize("kind", ["not-null", "unique", "reference"])
def test_every_derived_rule_can_fail(kind: str) -> None:
    names = [r.name for r in contract.RULES if r.name.startswith(f"{kind}:")]
    assert names
    rules = {r.name: r.sql for r in contract.RULES}
    with edge_data.shop() as con:
        for name in names:
            con.execute("BEGIN")
            con.execute(_spoil(name))
            assert con.execute(rules[name]).fetchall(), name
            con.execute("ROLLBACK")
        assert contract.violations(con) == {}


def test_invalid_data_does_not_reach_the_valid_shop() -> None:
    with edge_data.shop() as valid:
        for name in INVALID:
            edge_data.broken(name).close()
        assert contract.violations(valid) == {}
        assert contract.violations(edge_data.shop()) == {}
