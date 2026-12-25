"""One row per key: what a batch must give to change or insert the row of a key.

``update_attributes``, ``rotate_attributes`` and ``update_milestones`` change
the stored rows of a key to the values that a batch gives for it, and the SCD
processors insert one current version of it.  A batch with two answers for one
key has no result: each engine would pick another one, or store the row twice.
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


def column_types(
    con: duckdb.DuckDBPyConnection, relation: str, columns: Sequence[str]
) -> dict[str, str]:
    """The type of each of *columns* in *relation*, without those that have none.

    A column has no type when each of its values is an untyped ``NULL``.
    """
    described = con.execute(
        f"DESCRIBE SELECT {', '.join(columns)} FROM {relation}"
    ).fetchall()
    return {c: str(d[1]) for c, d in zip(columns, described) if d[1] != UNTYPED}


#: How DuckDB names the type of ``SELECT NULL``.
UNTYPED = '"NULL"'


def rotated_columns(
    con: duckdb.DuckDBPyConnection,
    stored: str,
    pairs: Sequence[tuple[str, str]],
    *,
    old: str,
    new: str,
) -> dict[str, str]:
    """The new value of each column of *pairs*, in SQL over a stored and a new row.

    *old* and *new* are the names of the two rows, and *stored* the relation of the
    first one.  A pair rotates only when its own value changed: the other pairs of
    the row keep their previous values.
    """
    types = column_types(con, stored, [c for pair in pairs for c in pair])

    def as_type_of(column: str, value: str) -> str:
        return f"CAST({value} AS {types[column]})" if column in types else value

    columns = {}
    for curr, prev in pairs:
        value = as_type_of(curr, f"{new}.{curr}")
        columns[prev] = (
            f"CASE WHEN {value} IS DISTINCT FROM {old}.{curr} "
            f"THEN {as_type_of(prev, f'{old}.{curr}')} ELSE {old}.{prev} END"
        )
        columns[curr] = value
    return columns


def _known(keys: Sequence[str]) -> str:
    return " AND ".join(f"{k} IS NOT NULL" for k in keys)


def refuse_missing_keys(
    con: duckdb.DuckDBPyConnection, table_name: str, relation: str, keys: Sequence[str]
) -> None:
    """Raise :class:`SinkUnsupported` if a row has NULL in a column of its key.

    Such a row matches no stored one, so each load would insert it again.
    """
    missing = con.execute(
        f"SELECT count(*) AS n FROM {relation} WHERE NOT ({_known(keys)}) "
        "HAVING count(*) > 0"
    ).fetchall()
    if missing:
        raise SinkUnsupported(
            f"{table_name}: {missing[0][0]} row(s) of the batch have no value for "
            f"the key ({', '.join(keys)}). Nothing was written"
        )


def repeats_a_key(
    con: duckdb.DuckDBPyConnection, relation: str, keys: Sequence[str]
) -> bool:
    """Whether two rows of *relation* have the same key.  A NULL is no key."""
    found = con.execute(
        f"SELECT 1 FROM {relation} WHERE {_known(keys)} "
        f"GROUP BY {', '.join(keys)} HAVING count(*) > 1 LIMIT 1"
    ).fetchall()
    return bool(found)


def refuse_repeated_keys(
    con: duckdb.DuckDBPyConnection, table_name: str, relation: str, keys: Sequence[str]
) -> None:
    """Raise :class:`SinkUnsupported` if a key still has several rows."""
    names = ", ".join(keys)
    _refuse_conflicts(
        con,
        table_name,
        names,
        f"SELECT {names} FROM {relation} WHERE {_known(keys)} "
        f"GROUP BY {names} HAVING count(*) > 1",
    )


#: the classes of a row, the one that writes most first
_CLASSES = "['type2_changed', 'reconnect', 'changed', 'type1_only', 'new', 'unchanged']"


def one_row_per_key(
    con: duckdb.DuckDBPyConnection, table_name: str, keys: Sequence[str]
) -> None:
    """Leave one row per key in the local DuckDB table ``classified``.

    Equal rows count as one.  Rows that differ in any column, and rows without a
    key, raise :class:`SinkUnsupported`.  Only the keys are read when none is
    repeated.

    ``_scd_class`` is not compared.  It differs for one row of the batch when the
    *stored* key has two current versions, as older loads could leave it.  The row
    keeps the class that writes most, which closes both of them.
    """
    refuse_missing_keys(con, table_name, "classified", keys)
    if not repeats_a_key(con, "classified", keys):
        return
    con.execute(f"""
        CREATE OR REPLACE TABLE classified AS
        SELECT * REPLACE (
            arg_min(_scd_class, list_position({_CLASSES}, _scd_class)) AS _scd_class
        ) FROM classified GROUP BY ALL
    """)
    refuse_repeated_keys(con, table_name, "classified", keys)


def joined_rows(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    key: str,
    rows: str,
    milestones: Sequence[str],
) -> str:
    """The rows of new keys with one row per key, as a relation in SQL.

    The milestones of one key are joined, as :func:`milestones_per_key` does.
    Every other column must be equal, NULL included.
    """
    described = con.execute(f"DESCRIBE SELECT * FROM {rows}").fetchall()
    columns = [str(d[0]) for d in described]
    steps = {m.lower() for m in milestones}
    several = [
        f"count(DISTINCT {_quoted(c)}) > 1" for c in columns if c.lower() in steps
    ]
    # the key is equal within its group, so it may stay in the row compared
    others = ", ".join(_quoted(c) for c in columns if c.lower() not in steps)
    several.append(f"count(DISTINCT row({others})) > 1")
    _refuse_conflicts(
        con,
        table_name,
        key,
        f"SELECT {key} FROM {rows} WHERE {key} IS NOT NULL "
        f"GROUP BY {key} HAVING {' OR '.join(several)}",
    )
    values = ", ".join(f"any_value({_quoted(c)}) AS {_quoted(c)}" for c in columns)
    return (
        f"(SELECT {values} FROM {rows} AS r WHERE r.{key} IS NOT NULL GROUP BY r.{key} "
        f"UNION ALL SELECT * FROM {rows} AS r WHERE r.{key} IS NULL)"
    )


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'
