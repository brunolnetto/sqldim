"""What every SQL sink does the same way with the names of columns.

A table and the rows written to it may have their columns in another order, so
rows are inserted by name.  A natural key may be one column or a list of them.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

import duckdb

from sqldim.exceptions import SchemaError


def types_by_name(con: duckdb.DuckDBPyConnection, relation: str) -> dict[str, str]:
    """The type of each column of *relation*, by its name."""
    found = con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    return {str(name): str(kind) for name, kind, *_ in found}


def refuse_extra_columns(
    target: str, brought: Iterable[str], stored: Iterable[str]
) -> None:
    """Raise :class:`SchemaError` if *target* lacks a column of the rows written."""
    have = {c.lower() for c in stored}
    if extra := [c for c in brought if c.lower() not in have]:
        raise SchemaError(
            f"{target} has no column {extra}: rows are inserted by name, and "
            "every column of the rows written must exist in the target table; "
            "nothing was written"
        )


def insert_by_name(con: duckdb.DuckDBPyConnection, view: str, target: str) -> None:
    """Append the rows of *view* to *target*, each value in the column of its name.

    A column that *view* lacks takes its default.  One that *target* lacks raises
    :class:`SchemaError` before anything is written.
    """
    refuse_extra_columns(target, types_by_name(con, view), types_by_name(con, target))
    con.execute(f"INSERT INTO {target} BY NAME SELECT * FROM {view}")


def key_is_in(nk_col: str | Sequence[str], view: str) -> str:
    """The SQL for "the key of this row is one of *view*", for one or more columns."""
    keys = nk_col if isinstance(nk_col, str) else ", ".join(nk_col)
    return f"({keys}) IN (SELECT {keys} FROM {view})"
