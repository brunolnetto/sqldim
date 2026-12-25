"""What every SQL sink does the same way with the names of columns.

A table and the rows written to it may have their columns in another order, so
rows are inserted by name.  A natural key may be one column or a list of them.
"""

from __future__ import annotations

from collections.abc import Sequence

import duckdb

from sqldim.exceptions import SchemaError


def _columns(con: duckdb.DuckDBPyConnection, relation: str) -> list[str]:
    return [
        str(r[0]) for r in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    ]


def insert_by_name(con: duckdb.DuckDBPyConnection, view: str, target: str) -> None:
    """Append the rows of *view* to *target*, each value in the column of its name.

    A column that *view* lacks takes its default.  One that *target* lacks raises
    :class:`SchemaError` before anything is written.
    """
    have = {c.lower() for c in _columns(con, target)}
    extra = [c for c in _columns(con, view) if c.lower() not in have]
    if extra:
        raise SchemaError(
            f"{target} has no column {extra}: rows are inserted by name, and "
            "every column of the rows written must exist in the target table; "
            "nothing was written"
        )
    con.execute(f"INSERT INTO {target} BY NAME SELECT * FROM {view}")


def key_is_in(nk_col: str | Sequence[str], view: str) -> str:
    """The SQL for "the key of this row is one of *view*", for one or more columns."""
    keys = nk_col if isinstance(nk_col, str) else ", ".join(nk_col)
    return f"({keys}) IN (SELECT {keys} FROM {view})"
