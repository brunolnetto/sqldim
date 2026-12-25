"""
sqldim/sinks/parquet.py

Parquet sink — immutable storage on local disk, S3, GCS, or Azure.

Contract (#178)
---------------
* ``write()`` appends: every call adds new files (``COPY … APPEND``) and
  never replaces a file already written.
* The first write creates the table, with the columns and types of its rows.
  The later ones store each value in the column of its name with the type of
  the table, as an ``INSERT`` does: DuckDB reads every file with the types of
  one of them, so files that disagree change values or cannot be read (#288).
* Partition columns are also written into the files
  (``WRITE_PARTITION_COLUMNS``) and read back from them, never from the
  directory names, so ``is_current`` reads back as the BOOLEAN written.
* ``close_versions()``, ``update_attributes()``, ``rotate_attributes()`` and
  ``update_milestones()`` rewrite the whole table inside DuckDB into a
  staging directory, which then replaces the table's directory.  Every row
  is kept, historical versions included, and no file of the old state
  remains.  Replacing a directory needs a local filesystem: on a remote URI
  these operations raise :class:`~sqldim.sinks.SinkUnsupported` before
  anything is written.

Physical Partitioning ADR
--------------------------
``partition_by`` is configurable (default ``["is_current"]``).  Pass
``zorder_by`` columns to enable sort-based Z-ORDER approximation — rows are
sorted by those columns before writing, which co-locates them within Parquet
row groups for predicate-pushdown wins.
"""

import os
import shutil
from pathlib import Path
from uuid import uuid4

import duckdb

from sqldim.exceptions import SchemaError
from sqldim.sinks._errors import SinkUnsupported
from sqldim.sinks._names import key_is_in, refuse_extra_columns, types_by_name
from sqldim.sinks._updates import (
    UNTYPED,
    attributes_per_key,
    milestones_per_key,
    rotated_columns,
)


def _count(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    return (con.execute(sql).fetchone() or (0,))[0]


class ParquetSink:
    """
    Sink backed by Parquet files.

    Compatible with S3/GCS/Azure by passing a URI as base_path:
        ParquetSink("s3://my-bucket/dimensions/")
    (appends only; a rewrite on a remote URI raises ``SinkUnsupported``).

    Parameters
    ----------
    base_path:
        Root directory or URI for Parquet output.
    partition_by:
        Hive partition columns.  Defaults to ``["is_current"]``.  Pass an
        empty list to skip partitioning.
    zorder_by:
        Columns to sort by before writing (Z-ORDER approximation).
        ``None`` (default) skips sorting and preserves current row order.
    target_file_size_mb:
        Soft target file size in MB.  Informational — used by
        :class:`~sqldim.io.Compactor` scheduling; the sink itself does not
        enforce exact file sizes.
    """

    def __init__(
        self,
        base_path: str,
        *,
        partition_by: list[str] | None = None,
        zorder_by: list[str] | None = None,
        target_file_size_mb: int = 256,
    ):
        self._base = base_path.rstrip("/")
        self._partition_by = (
            partition_by if partition_by is not None else ["is_current"]
        )
        self._zorder_by = zorder_by or []
        self._target_file_size_mb = target_file_size_mb

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _partition_clause(self) -> str:
        """The ``PARTITION_BY`` options of a COPY, or an empty string."""
        if not self._partition_by:
            return ""
        cols = ", ".join(self._partition_by)
        return f", PARTITION_BY ({cols}), WRITE_PARTITION_COLUMNS true"

    def _order_clause(self) -> str:
        """Return the ``ORDER BY ...`` clause for Z-ORDER or empty string."""
        if not self._zorder_by:
            return ""
        cols = ", ".join(self._zorder_by)
        return f" ORDER BY {cols}"

    def _table_path(self, table_name: str) -> str:
        """Return the glob pattern that matches all Parquet files for *table_name*."""
        return f"{self._base}/{table_name}/**/*.parquet"

    def _table_out(self, table_name: str) -> str:
        """Return the root output directory for Parquet partitions of *table_name*."""
        return f"{self._base}/{table_name}"

    def _copy(self, con: duckdb.DuckDBPyConnection, select: str, out: str) -> int:
        """Add the rows of *select* to directory *out* as new files; their count."""
        if "://" not in out:
            Path(out).mkdir(parents=True, exist_ok=True)
        if self._partition_by:
            target = f"'{out}' (FORMAT parquet{self._partition_clause()}, APPEND true)"
        else:
            target = f"'{out}/data_{uuid4().hex}.parquet' (FORMAT parquet)"
        return _count(con, f"COPY ({select}) TO {target}")

    def _rewrite(
        self, con: duckdb.DuckDBPyConnection, table_name: str, select: str, op: str
    ) -> None:
        """Replace the table's files by the rows of *select* (which reads them).

        A change of values keeps the number of rows, or it is not made.
        """
        out = self._table_out(table_name)
        if "://" in out:
            raise SinkUnsupported(
                f"ParquetSink.{op} on {out!r}: replacing the table's files needs "
                "a local filesystem; nothing was written"
            )
        tag = uuid4().hex
        stage, old = f"{out}.sqldim-stage-{tag}", f"{out}.sqldim-old-{tag}"
        os.makedirs(stage)
        try:
            copied = self._copy(con, select, stage)
            stored = _count(
                con, f"SELECT count(*) FROM {self.current_state_sql(table_name)}"
            )
            if copied != stored:
                raise SinkUnsupported(
                    f"ParquetSink.{op}: {stored} stored rows would become {copied}; "
                    "nothing was written"
                )
        except BaseException:
            shutil.rmtree(stage, ignore_errors=True)
            raise
        if os.path.exists(out):
            os.replace(out, old)
        os.replace(stage, out)
        shutil.rmtree(old, ignore_errors=True)

    def is_new(self, con: duckdb.DuckDBPyConnection, table_name: str) -> bool:
        """Whether *table_name* has no file yet, so that its first write creates it.

        A rewrite that was interrupted as it replaced the directory left the rows
        next to it.  That is not a new table, and raises :class:`SinkUnsupported`.
        """

        def files(directory: str) -> int:
            return _count(con, f"SELECT count(*) FROM glob('{directory}/**/*.parquet')")

        out = self._table_out(table_name)
        if files(out):
            return False
        if files(f"{out}.sqldim-*"):
            raise SinkUnsupported(
                f"{out!r} has no file, and a rewrite of it was interrupted: rename "
                f"its '.sqldim-old-…' directory back to {table_name!r}"
            )
        return True

    def _stored_types(
        self, con: duckdb.DuckDBPyConnection, table_name: str, brought: dict[str, str]
    ) -> dict[str, str]:
        """The columns of the table and their types: those *brought*, if it is new."""
        if self.is_new(con, table_name):
            return {n: "VARCHAR" if t == UNTYPED else t for n, t in brought.items()}
        stored = types_by_name(con, self.current_state_sql(table_name))
        have = {name.lower() for name in stored}
        if missing := [c for c in self._partition_by if c.lower() not in have]:
            raise SchemaError(
                f"{table_name} has a file without the partition column {missing}. "
                "If it was written before these were stored in the files (#178), "
                "migrate the table once with sqldim.io.migrate_legacy_parquet; "
                "nothing was written"
            )
        refuse_extra_columns(table_name, brought, stored)
        return stored

    def _fitted(
        self, con: duckdb.DuckDBPyConnection, rows: str, table_name: str
    ) -> str:
        """The query for *rows* with the columns and the types of the table.

        A column that *rows* lack is NULL, and one that the table lacks raises
        :class:`~sqldim.exceptions.SchemaError`.
        """
        brought = types_by_name(con, rows)
        types = {name.lower(): kind for name, kind in brought.items()}
        columns = []
        for name, kind in self._stored_types(con, table_name, brought).items():
            have = types.get(name.lower())
            value = "NULL" if have is None else f'"{name}"'
            if kind not in (UNTYPED, have):
                value = f"CAST({value} AS {kind})"
            columns.append(f'{value} AS "{name}"')
        return f"SELECT {', '.join(columns)} FROM {rows}{self._order_clause()}"

    # ── SinkAdapter core ──────────────────────────────────────────────────

    def current_state_sql(self, table_name: str) -> str:
        """Return a DuckDB FROM-source expression for the current Parquet table.

        Every column, partition columns included, is read from the files with
        the type written; directory names are not read
        (``hive_partitioning=false``).
        """
        return (
            f"read_parquet('{self._table_path(table_name)}', hive_partitioning=false)"
        )

    def write(
        self,
        con: duckdb.DuckDBPyConnection,
        view_name: str,
        table_name: str,
        batch_size: int = 100_000,
    ) -> int:
        """Append the rows of *view_name* as new Parquet files; returns their count."""
        self._copy(
            con, self._fitted(con, view_name, table_name), self._table_out(table_name)
        )
        return _count(con, f"SELECT count(*) FROM {view_name}")

    def write_named(
        self,
        con: duckdb.DuckDBPyConnection,
        view_name: str,
        table_name: str,
        columns: list[str],
        batch_size: int = 100_000,
    ) -> int:
        """Append only the listed *columns* of *view_name*."""
        rows = f"(SELECT {', '.join(columns)} FROM {view_name})"
        self._copy(
            con, self._fitted(con, rows, table_name), self._table_out(table_name)
        )
        return _count(con, f"SELECT count(*) FROM {view_name}")

    def close_versions(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str | list[str],
        nk_view: str,
        valid_to: str,
    ) -> int:
        """Close the current version of each key in *nk_view*; returns rows closed.

        Every other row — historical versions and other keys — is kept as
        it was.  The table is rewritten inside DuckDB, never in Python.
        Supports both single-column and composite natural keys.
        """
        if not _count(con, f"SELECT count(*) FROM {nk_view}"):
            return 0  # the table may have no file yet
        src = self.current_state_sql(table_name)
        match = f"({key_is_in(nk_col, nk_view)} AND is_current = TRUE)"
        closed = _count(con, f"SELECT count(*) FROM {src} WHERE {match}")
        if not closed:
            return 0
        self._rewrite(
            con,
            table_name,
            f"SELECT * REPLACE ("
            f"CASE WHEN {match} THEN FALSE ELSE is_current END AS is_current, "
            f"CASE WHEN {match} THEN '{valid_to}' ELSE valid_to END AS valid_to"
            f") FROM {src}",
            "close_versions",
        )
        return closed

    # ── SinkAdapter extended ───────────────────────────────────────

    def update_attributes(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str,
        updates_view: str,
        update_cols: list[str],
    ) -> int:
        """Overwrite *update_cols* on the current rows matched in *updates_view*.

        A new value of NULL is stored too.  The table is rewritten in one COPY.
        """
        rows = attributes_per_key(con, table_name, nk_col, updates_view, update_cols)
        if not (updated := _count(con, f"SELECT count(*) FROM {rows}")):
            return 0  # the table may have no file yet
        exprs = ", ".join(
            f"CASE WHEN u.{nk_col} IS NOT NULL THEN u.{c} ELSE t.{c} END AS {c}"
            for c in update_cols
        )
        self._rewrite(
            con,
            table_name,
            f"SELECT t.* REPLACE ({exprs}) "
            f"FROM {self.current_state_sql(table_name)} t "
            f"LEFT JOIN {rows} u "
            f"ON t.{nk_col} = u.{nk_col} AND t.is_current = TRUE",
            "update_attributes",
        )
        return updated

    def rotate_attributes(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        nk_col: str,
        rotations_view: str,
        column_pairs: list[tuple[str, str]],
    ) -> int:
        """Rotate current → previous columns on the current rows matched."""
        rows = attributes_per_key(
            con, table_name, nk_col, rotations_view, [c for c, _ in column_pairs]
        )
        if not (rotated := _count(con, f"SELECT count(*) FROM {rows}")):
            return 0  # the table may have no file yet
        columns = rotated_columns(
            con, self.current_state_sql(table_name), column_pairs, old="t", new="u"
        )
        exprs = ", ".join(
            f"CASE WHEN u.{nk_col} IS NOT NULL THEN {value} ELSE t.{c} END AS {c}"
            for c, value in columns.items()
        )
        self._rewrite(
            con,
            table_name,
            f"SELECT t.* REPLACE ({exprs}) "
            f"FROM {self.current_state_sql(table_name)} t "
            f"LEFT JOIN {rows} u "
            f"ON t.{nk_col} = u.{nk_col} AND t.is_current = TRUE",
            "rotate_attributes",
        )
        return rotated

    def update_milestones(
        self,
        con: duckdb.DuckDBPyConnection,
        table_name: str,
        match_col: str,
        updates_view: str,
        milestone_cols: list[str],
    ) -> int:
        """Fill the milestones that are still NULL on the rows matched."""
        rows = milestones_per_key(
            con, table_name, match_col, updates_view, milestone_cols
        )
        exprs = ", ".join(f"COALESCE(t.{c}, u.{c}) AS {c}" for c in milestone_cols)
        self._rewrite(
            con,
            table_name,
            f"SELECT t.* REPLACE ({exprs}) "
            f"FROM {self.current_state_sql(table_name)} t "
            f"LEFT JOIN {rows} u ON t.{match_col} = u.{match_col}",
            "update_milestones",
        )
        return _count(con, f"SELECT count(*) FROM {rows}")
