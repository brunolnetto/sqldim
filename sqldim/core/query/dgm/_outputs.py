"""A bare name in Having, Window or Qualify reads an output of the query.

§5.1 and §5.2.3: a name that Agg defines is an ``AggRef`` there, and one that
Window defines is a ``WinRef`` in Qualify.  In SQL the output and the columns of the
sources share one SELECT, where DuckDB prefers the column.  ``RANK() OVER (ORDER BY
revenue)`` then fails when a source has a column ``revenue``, and reads the wrong
values, without an error, when that column is a GroupBy key (#296).

The name is therefore replaced by the expression it stands for, whatever the sources
hold.  Where the names are comes from DuckDB's own parser, so a string, a qualified
name, a function or a keyword is never taken for an output.

A function that ranks its rows, or reads the one before, needs an order (§5.2.3).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any

__all__ = ["read_outputs", "window_band"]

_SELECT = len("SELECT ")  # the parser reads ``SELECT <expression>``

_RANKED = frozenset(
    f"WINDOW_{fn}"
    for fn in (
        *("ROW_NUMBER", "RANK", "RANK_DENSE", "NTILE", "LEAD", "LAG"),
        *("PERCENT_RANK", "CUME_DIST"),
    )
)
"""RankFn of §5.2.3, and the two StatFn whose order is required."""


def _names(node: dict[str, Any]) -> Iterator[tuple[int, str]]:
    """Where *node* reads a bare name; a subquery has names of its own."""
    from sqldim.core.query.dgm.planner._sql_ast import children, column

    if node.get("class") == "SUBQUERY":
        return
    alias, name = column(node) or ("", "")
    if alias is None:
        yield node["query_location"] - _SELECT, name
    for c in children(node):
        yield from _names(c)


def _operand(sql: str) -> str:
    """*sql* as a part of a larger expression."""
    from sqldim.core.query.dgm.planner._sql_ast import parse

    node = parse(sql)
    call = node.get("class") in ("FUNCTION", "WINDOW") and not node.get("is_operator")
    return sql if call else f"({sql})"


def read_outputs(sql: str, outputs: Mapping[str, str]) -> str:
    """*sql* with every bare name of *outputs* replaced by its expression.

    Text that is not one SQL expression is returned as it is: the engine that
    runs it reports it.
    """
    from sqldim.core.query.dgm.planner._ir import UnsupportedConstruct
    from sqldim.core.query.dgm.planner._sql_ast import parse

    named = {n.lower(): e for n, e in outputs.items() if n.lower() in sql.lower()}
    if not named:
        return sql
    try:
        found = sorted(set(_names(parse(sql))), reverse=True)
    except UnsupportedConstruct:
        return sql
    text = sql.encode()  # the parser counts bytes
    for at, name in found:
        if name.lower() not in named:
            continue
        quoted = b'"' + name.replace('"', '""').encode() + b'"'
        size = len(quoted) if text.startswith(quoted, at) else len(name.encode())
        new = _operand(named[name.lower()]).encode()
        text = text[:at] + new + text[at + size :]
    return text.decode()


def _check_order(name: str, sql: str) -> None:
    """Reject the output *name* of Window if it ranks rows without an order.

    Text that is not one SQL expression is left to the engine, as in
    :func:`read_outputs`.
    """
    from sqldim.core.query.dgm.planner._ir import InvalidQuery, UnsupportedConstruct
    from sqldim.core.query.dgm.planner._sql_ast import parse, walk

    try:
        calls = [n for n in walk(parse(sql)) if n.get("type") in _RANKED]
    except UnsupportedConstruct:
        return
    for call in calls:
        if not (call.get("orders") or call.get("arg_orders")):
            fn = str(call["function_name"]).upper()
            raise InvalidQuery(
                "§5.2.3",
                f"{name}: {fn} needs an ORDER BY: nothing says which row comes first",
            )


def window_band(
    aggregates: Mapping[str, str], windows: Mapping[str, str]
) -> tuple[dict[str, str], dict[str, str]]:
    """The expressions of Window over those of Agg, and the names Qualify reads.

    Raises ``InvalidQuery`` for a rank function with no order.
    """
    for name, sql in windows.items():
        _check_order(name, sql)
    read = {name: read_outputs(sql, aggregates) for name, sql in windows.items()}
    return read, {**aggregates, **read}
