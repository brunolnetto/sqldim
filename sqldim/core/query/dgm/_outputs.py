"""A bare name in Having, Window or Qualify reads an output of the query.

§5.1 and §5.2.3: a name that Agg defines is an ``AggRef`` there, and one that
Window defines is a ``WinRef`` in Qualify.  In SQL the output and the columns of the
sources share one SELECT, where DuckDB prefers the column.  ``RANK() OVER (ORDER BY
revenue)`` then fails when a source has a column ``revenue``, and reads the wrong
values, without an error, when that column is a GroupBy key (#296).

The name is therefore replaced by the expression it stands for, whatever the sources
hold.  Where the names are comes from DuckDB's own parser, so a string, a qualified
name, a function or a keyword is never taken for an output.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from sqldim.core.query.dgm.core import DGMQuery

__all__ = ["bands", "read_outputs"]

_SELECT = len("SELECT ")  # the parser reads ``SELECT <expression>``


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


def bands(q: "DGMQuery") -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """The expressions of Agg and of Window, and the names that Qualify reads."""
    from sqldim.core.query.dgm._query_helpers import rendered_aggregates

    aggregates = rendered_aggregates(q)
    windows = {n: read_outputs(e, aggregates) for n, e in q._window_exprs.items()}
    return aggregates, windows, aggregates | windows
