"""
sqldim/sinks/iceberg.py

Apache Iceberg sink for sqldim via PyIceberg + DuckDB.

Requires
--------
* ``pyiceberg >= 0.5.0``  (``pip install "pyiceberg[hive,s3]"`` for cloud)
* ``pyarrow``
* DuckDB's built-in Iceberg extension (loaded automatically on ``__enter__``)

Usage
-----
::

    from sqldim.sinks import IcebergSink

    catalog_cfg = {
        "uri": "thrift://hive-metastore:9083",
        "s3.endpoint": "http://minio:9000",
        "s3.access-key-id": "...",
        "s3.secret-access-key": "...",
    }

    with IcebergSink(
        catalog_name="hive",
        namespace="warehouse",
        catalog_config=catalog_cfg,
    ) as sink:
        proc = LazySCDProcessor("id", ["name", "email"], sink, con=sink.connection)
        proc.process(source, "dim_customer")

Local / REST catalog example::

    with IcebergSink(
        catalog_name="rest",
        namespace="default",
        catalog_config={"uri": "http://localhost:8181"},
    ) as sink:
        ...
"""

from __future__ import annotations

from typing import Any

import duckdb

from sqldim.sinks._connection import OwnsConnection, make_connection
from sqldim.sinks.file._iceberg_mutate import (
    _IcebergMutateMixin,
    _require_pyarrow,
    shaped,
)


class IcebergSink(OwnsConnection, _IcebergMutateMixin):
    """
    SinkAdapter implementation for Apache Iceberg tables.

    Reads use DuckDB's native ``iceberg_scan()`` extension; writes use
    PyIceberg's ``Table.append()`` and ``Table.overwrite()`` so the Iceberg catalog
    and commit chain are kept consistent.

    Parameters
    ----------
    catalog_name   : PyIceberg catalog name (matches catalog config key
                     in ``~/.pyiceberg.yaml`` or supplied via
                     *catalog_config*).
    namespace      : Iceberg namespace (database) that holds the tables.
    catalog_config : Optional dict of catalog properties forwarded to
                     ``pyiceberg.catalog.load_catalog()``.  Takes
                     precedence over the YAML config file.
    table_location_base : Read ``<base>/<table>`` instead of the metadata file
                     that the catalog points to.  DuckDB accepts a directory
                     only when it holds a ``version-hint.text``, which a REST
                     catalog does not write.  Leave *None* otherwise.
    """

    def __init__(
        self,
        catalog_name: str,
        namespace: str,
        catalog_config: dict | None = None,
        table_location_base: str | None = None,
        max_python_rows: int = 500_000,
    ) -> None:
        self._catalog_name = catalog_name
        self._namespace = namespace
        self._catalog_config = catalog_config or {}
        self._location_base = table_location_base
        self._catalog: Any = None
        self._con: Any = None
        self._max_python_rows = max_python_rows

    # ── Internal helpers ──────────────────────────────────────────────────

    def _check_table_row_count(self, iceberg_table, table_name: str) -> int:
        """Raise MemoryError if the table exceeds ``_max_python_rows``.

        Mutation methods that load the full table via ``scan().to_arrow()``
        call this first to prevent OOM.
        """
        row_count = iceberg_table.scan().count()
        if row_count > self._max_python_rows:
            raise MemoryError(
                f"IcebergSink: table '{table_name}' has {row_count:,} rows which "
                f"exceeds the safe Python-materialisation limit of "
                f"{self._max_python_rows:,}. "
                f"Use IcebergSink(max_python_rows=N) to raise the limit or "
                f"migrate to a DuckDB-native write path."
            )
        return row_count

    def _load_table(self, table_name: str) -> Any:
        return self._catalog.load_table(f"{self._namespace}.{table_name}")

    def _table_location(self, table_name: str) -> str:
        """What ``iceberg_scan`` reads: the metadata file the catalog points to.

        The directory of a table is not enough: only the catalog knows which of
        its metadata files is committed, and DuckDB refuses to guess.
        """
        if self._location_base:
            return f"{self._location_base.rstrip('/')}/{table_name}"
        return self._load_table(table_name).metadata_location

    def _load_catalog(self):
        """Lazy-import and initialise the PyIceberg catalog."""
        try:
            from pyiceberg.catalog import load_catalog  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "IcebergSink requires pyiceberg. "
                'Install it with: pip install "pyiceberg[hive,s3]"'
            ) from exc
        return load_catalog(self._catalog_name, **self._catalog_config)

    # ── SinkAdapter core ──────────────────────────────────────────────────

    def current_state_sql(self, table_name: str) -> str:
        """Read the table via DuckDB's iceberg_scan(), as it is committed now.

        The text names one snapshot: ask again after a write.
        """
        location = self._table_location(table_name).replace("'", "''")
        return f"SELECT * FROM iceberg_scan('{location}')"

    def write(
        self,
        con: duckdb.DuckDBPyConnection,
        view_name: str,
        table_name: str,
        batch_size: int = 100_000,
    ) -> int:
        """Append the rows of *view_name*, matched to the table's columns by name.

        The table must exist in the catalog.  A column it lacks raises
        ``SchemaError`` and nothing is written.
        """
        _require_pyarrow()
        iceberg_table = self._load_table(table_name)
        rows = shaped(con, iceberg_table, f"SELECT * FROM {view_name}")
        iceberg_table.append(rows)
        return len(rows)

    # ── Context manager ───────────────────────────────────────────────────

    def __enter__(self) -> "IcebergSink":
        """Initialise the PyIceberg catalog and a DuckDB connection."""
        self._catalog = self._load_catalog()
        self._con = make_connection()
        try:
            self._con.execute("LOAD iceberg")
        except Exception:
            self._con.execute("INSTALL iceberg; LOAD iceberg")
        return self

    def __exit__(self, *_) -> None:
        """Close the DuckDB connection and release the catalog reference."""
        if self._con:
            self._con.close()
            self._con = None
        self._catalog = None
