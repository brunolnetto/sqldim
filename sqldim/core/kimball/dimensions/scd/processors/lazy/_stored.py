"""Compare a batch with the values that a dimension stores.

The types that overwrite a row in place cannot compare with its ``checksum``
column.  That one was computed when the row was inserted, and an update of the
row leaves it as it was.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import duckdb


def column_types(
    con: duckdb.DuckDBPyConnection, relation: str, columns: Sequence[str]
) -> dict[str, str]:
    """The type of each of *columns* in *relation*."""
    described = con.execute(
        f"DESCRIBE SELECT {', '.join(columns)} FROM {relation}"
    ).fetchall()
    return {c: str(d[1]) for c, d in zip(columns, described)}


def checksum_of(columns: Sequence[str], stored: Mapping[str, str]) -> str:
    """The SQL for the checksum of *columns*, as the types *stored* hold them.

    The table may store 5 as 5.00.  Without the cast, each load of the same value
    would look like a change.
    """
    parts = " || '|' || ".join(
        f"coalesce(cast({_as_stored(c, stored)} as varchar), '')" for c in columns
    )
    return f"md5({parts})"


def _as_stored(column: str, stored: Mapping[str, str]) -> str:
    return f"cast({column} as {stored[column]})" if column in stored else column
