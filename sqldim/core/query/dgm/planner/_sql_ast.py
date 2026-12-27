"""The syntax tree of a SQL expression, as DuckDB's own parser reads it.

An aggregate, a GroupBy key and a raw predicate of ``DGMQuery`` are SQL text.
A rule that depends on what the text says must not guess it from the text, so
it is parsed by the engine that runs it (``json_serialize_sql``).  Nothing is
bound or executed.  Text that does not parse as exactly one expression raises
:class:`UnsupportedConstruct`.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from functools import lru_cache
from typing import Any

from sqldim.core.query.dgm.planner._ir import UnsupportedConstruct

__all__ = ["Node", "aggregate_functions", "children", "column", "parse", "walk"]

Node = dict[str, Any]

_CLAUSES = ("modifiers", "where_clause", "group_expressions", "having", "qualify")


@lru_cache(maxsize=1)
def _parser() -> Any:
    """An empty in-memory database, kept open: opening one costs far more than
    a parse.  Each parse takes its own cursor, so threads may share it."""
    import duckdb

    return duckdb.connect(config={"threads": 1})


@lru_cache(maxsize=1)
def aggregate_functions() -> frozenset[str]:
    """The names of every aggregate function of the engine."""
    with _parser().cursor() as cur:
        rows = cur.execute(
            "SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
            "WHERE function_type = 'aggregate'"
        ).fetchall()
    return frozenset(name for (name,) in rows)


@lru_cache(maxsize=1024)
def _serialized(sql: str) -> str:
    with _parser().cursor() as cur:
        row = cur.execute(
            "SELECT json_serialize_sql(?::VARCHAR)", [f"SELECT {sql}"]
        ).fetchone()
    assert row is not None
    return row[0]


def parse(sql: str) -> Node:
    """The tree of the one expression *sql*; its output alias is ignored."""
    tree = json.loads(_serialized(sql))
    statements = tree.get("statements") or []
    node = statements[0].get("node", {}) if len(statements) == 1 else {}
    items = node.get("select_list") or []
    if tree.get("error") or len(items) != 1:
        raise UnsupportedConstruct(f"{sql!r} is not one SQL expression")
    if (node.get("from_table") or {}).get("type") != "EMPTY" or any(
        node.get(clause) for clause in _CLAUSES
    ):
        raise UnsupportedConstruct(f"{sql!r} is a query, not an expression")
    return items[0]


def children(node: Node) -> Iterator[Node]:
    """The expressions directly under *node*, whatever field holds them."""
    for value in node.values():
        yield from _expressions(value)


def _expressions(value: Any) -> Iterator[Node]:
    if isinstance(value, dict):
        if "class" in value:
            yield value
        else:  # a wrapper: an argument, an ORDER BY key, a CASE branch
            for v in value.values():
                yield from _expressions(v)
    elif isinstance(value, list):
        for v in value:
            yield from _expressions(v)


def walk(node: Node) -> Iterator[Node]:
    """*node* and every expression below it."""
    yield node
    for c in children(node):
        yield from walk(c)


def column(node: Node) -> tuple[str | None, str] | None:
    """``(alias, column)`` of a column reference, ``None`` for anything else.

    The alias is ``None`` when the name is unqualified.
    """
    if node.get("class") != "COLUMN_REF":
        return None
    *owner, name = node["column_names"]
    return (".".join(owner) or None, name)
