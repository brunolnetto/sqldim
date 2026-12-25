"""How IcebergSink changes rows that are already written.

Iceberg files are immutable, so every change is a read-modify-write: the table
is read with PyIceberg, the new rows are computed by DuckDB, and
``Table.overwrite`` commits them.  PyIceberg checks the commit against the
snapshot that was read: when another writer changed the table meanwhile it
raises, and what the other writer committed stays.  The methods are mixed into
:class:`~sqldim.sinks.file.iceberg.IcebergSink`.
"""

from __future__ import annotations

from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import duckdb

from sqldim.exceptions import SchemaError
from sqldim.sinks._errors import SinkUnsupported
from sqldim.sinks._updates import (
    attributes_per_key,
    milestones_per_key,
    rotated_columns,
)

#: The rows of the update that a stored row matches carry this column.
_HIT = "sqldim_hit"


def _require_pyarrow() -> None:
    try:
        import pyarrow  # type: ignore[import-not-found]  # noqa: F401
    except ImportError as exc:
        raise ImportError(
            "IcebergSink requires pyarrow. Install it with: pip install pyarrow"
        ) from exc


@contextmanager
def _registered(con: duckdb.DuckDBPyConnection, rows: Any) -> Generator[str]:
    """An Arrow table readable from *con* under a name of its own."""
    name = f"sqldim_ice_{uuid4().hex}"
    con.register(name, rows)
    try:
        yield name
    finally:
        con.unregister(name)


def _count(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    # fetchall: a result that is not read to its end blocks con.unregister()
    return int(con.execute(sql).fetchall()[0][0])


def shaped(con: duckdb.DuckDBPyConnection, iceberg_table: Any, query: str) -> Any:
    """The rows of *query* with the columns and types of the Iceberg table.

    Columns are matched by name, as ``INSERT INTO … BY NAME`` does: one that
    the table lacks raises :class:`SchemaError`, one that the rows lack is NULL.
    """
    schema = iceberg_table.schema().as_arrow()
    found = [str(r[0]) for r in con.execute(f"DESCRIBE {query}").fetchall()]
    known = {n.lower() for n in schema.names}
    if extra := [c for c in found if c.lower() not in known]:
        raise SchemaError(f"the Iceberg table has no columns {extra}")
    with _registered(con, schema.empty_table()) as empty:
        stage = f"{empty}_stage"
        con.execute(f"CREATE TEMP TABLE {stage} AS SELECT * FROM {empty}")
        try:
            con.execute(f"INSERT INTO {stage} BY NAME {query}")
            rows: Any = con.execute(f"SELECT * FROM {stage}").to_arrow_table()
        finally:
            con.execute(f"DROP TABLE {stage}")
    return rows.cast(schema)


class _IcebergMutateMixin:
    """The four operations that change stored rows."""

    if TYPE_CHECKING:
        _load_table: Any
        _check_table_row_count: Any

    def _change(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        keys: str | Sequence[str],
        incoming: str,
        columns: Callable[[str], dict[str, str]],
        *,
        current_only: bool,
    ) -> int:
        """Rewrite the stored rows ``t`` that match a row ``u`` of *incoming*.

        *columns* takes the relation of the stored rows and gives the new value of
        each changed column, in SQL over ``t`` and ``u``.  Every other row is kept
        as it was.  Returns the rows
        changed; without any, nothing is committed.
        """
        _require_pyarrow()
        iceberg_table = self._load_table(table_name)
        self._check_table_row_count(iceberg_table, table_name)
        keys = [keys] if isinstance(keys, str) else keys
        on = " AND ".join(f"t.{k} = u.{k}" for k in keys)
        on += " AND t.is_current = TRUE" if current_only else ""
        with _registered(con, iceberg_table.scan().to_arrow()) as old:
            joined = (
                f"{old} t LEFT JOIN (SELECT DISTINCT *, TRUE AS {_HIT} "
                f"FROM {incoming}) u ON {on}"
            )
            changed = _count(con, f"SELECT count(*) FROM {joined} WHERE u.{_HIT}")
            if not changed:
                return 0
            exprs = ", ".join(
                f"CASE WHEN u.{_HIT} THEN {new} ELSE t.{c} END AS {c}"
                for c, new in columns(old).items()
            )
            rows = shaped(
                con, iceberg_table, f"SELECT t.* REPLACE ({exprs}) FROM {joined}"
            )
            if len(rows) != _count(con, f"SELECT count(*) FROM {old}"):
                raise SinkUnsupported(
                    f"{table_name}: a stored row matches several rows of the batch. "
                    "Nothing was written"
                )
        iceberg_table.overwrite(rows)
        return changed

    def close_versions(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str | list[str],
        nk_view: str,
        valid_to: str,
    ) -> int:
        """Close the current version of each key in *nk_view*; returns rows closed.

        Supports both single-column and composite natural keys.
        """
        keys = nk_col if isinstance(nk_col, str) else ", ".join(nk_col)
        literal = "'" + str(valid_to).replace("'", "''") + "'"
        return self._change(
            con,
            table_name,
            nk_col,
            f"(SELECT {keys} FROM {nk_view})",
            lambda _: {"is_current": "FALSE", "valid_to": literal},
            current_only=True,
        )

    def update_attributes(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str,
        updates_view: str,
        update_cols: list[str],
    ) -> int:
        """Overwrite *update_cols* on the current rows matched in *updates_view*."""
        return self._change(
            con,
            table_name,
            nk_col,
            attributes_per_key(con, table_name, nk_col, updates_view, update_cols),
            lambda _: {c: f"u.{c}" for c in update_cols},
            current_only=True,
        )

    def rotate_attributes(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str,
        rotations_view: str,
        column_pairs: list[tuple[str, str]],
    ) -> int:
        """Rotate SCD3 current → previous columns on the current rows matched."""
        currents = [curr for curr, _ in column_pairs]
        return self._change(
            con,
            table_name,
            nk_col,
            attributes_per_key(con, table_name, nk_col, rotations_view, currents),
            lambda old: rotated_columns(con, old, column_pairs, old="t", new="u"),
            current_only=True,
        )

    def update_milestones(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        match_col: str,
        updates_view: str,
        milestone_cols: list[str],
    ) -> int:
        """Fill the milestones that are still NULL on the rows matched."""
        return self._change(
            con,
            table_name,
            match_col,
            milestones_per_key(
                con, table_name, match_col, updates_view, milestone_cols
            ),
            lambda _: {c: f"COALESCE(t.{c}, u.{c})" for c in milestone_cols},
            current_only=False,
        )
