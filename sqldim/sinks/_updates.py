"""One row per key: what an update of stored rows needs from its batch.

``update_attributes``, ``rotate_attributes`` and ``update_milestones`` change
the stored rows of a key to the values that a batch gives for it.  A batch with
two answers for one key has no result, and each engine would pick another one,
or store the row twice.
"""

from __future__ import annotations

from collections.abc import Sequence

import duckdb

from sqldim.sinks._errors import SinkUnsupported


def _refuse_conflicts(
    con: duckdb.DuckDBPyConnection, table_name: str, key: str, groups: str
) -> None:
    """Raise if *groups*, the keys with several answers, has any row."""
    clash = con.execute(
        f"SELECT count(*) AS n FROM ({groups}) HAVING count(*) > 0"
    ).fetchall()
    if clash:
        # the keys themselves may be personal data, so they are not shown
        raise SinkUnsupported(
            f"{table_name}: the batch gives {clash[0][0]} value(s) of {key} different "
            "values in several rows. Nothing was written"
        )


def attributes_per_key(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    key: str,
    view: str,
    columns: Sequence[str],
) -> str:
    """*view* with each row once, as a relation in SQL.

    Equal rows count as one.  NULL is a value like any other.  Two different
    rows of one key raise :class:`SinkUnsupported`.
    """
    names = ", ".join([key, *(c for c in columns if c != key)])
    rows = f"(SELECT DISTINCT {names} FROM {view})"
    _refuse_conflicts(
        con,
        table_name,
        key,
        f"SELECT {key} FROM {rows} WHERE {key} IS NOT NULL "
        f"GROUP BY {key} HAVING count(*) > 1",
    )
    return rows


def milestones_per_key(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    key: str,
    view: str,
    columns: Sequence[str],
) -> str:
    """*view* with one row per key, as a relation in SQL.

    A NULL says nothing about a milestone, so the rows of one key are joined:
    one may bring the approval and another the shipping.  Two different values
    for one milestone raise :class:`SinkUnsupported`.
    """
    names = [c for c in columns if c != key]
    several = " OR ".join(f"count(DISTINCT {c}) > 1" for c in names) or "FALSE"
    _refuse_conflicts(
        con,
        table_name,
        key,
        f"SELECT {key} FROM {view} WHERE {key} IS NOT NULL "
        f"GROUP BY {key} HAVING {several}",
    )
    values = ", ".join([key, *(f"any_value({c}) AS {c}" for c in names)])
    return f"(SELECT {values} FROM {view} GROUP BY {key})"
