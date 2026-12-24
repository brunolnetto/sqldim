"""An Iceberg REST catalog for the sink cases and the tests of ``IcebergSink`` (#265).

``SQLDIM_ICEBERG_URI`` names the catalog.  Its warehouse has to be a directory
that both the catalog and this process can write, under the same path: the
catalog writes the table metadata and ``pyiceberg`` the data files.  CI starts
``apache/iceberg-rest-fixture`` that way; ``docs/reference/dgm-backend-matrix.md``
gives the command.  Without the variable the cases are skipped locally and are an
error under CI.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

import duckdb

from sqldim.sinks import IcebergSink


#: The name the catalog is attached under.
ALIAS = "sqldim_ice"
MERGE_ON_READ = (
    "WITH ('write.update.mode' = 'merge-on-read', "
    "'write.delete.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read')"
)


def uri() -> str | None:
    return os.environ.get("SQLDIM_ICEBERG_URI") or None


def unavailable() -> str | None:
    if uri() is None:
        return "no Iceberg REST catalog: SQLDIM_ICEBERG_URI is not set"
    return None


@contextmanager
def sink() -> Iterator[IcebergSink]:
    """An open sink on a fresh namespace, which is dropped with its tables."""
    namespace = f"conf_{uuid4().hex[:16]}"
    with IcebergSink("rest", namespace, {"type": "rest", "uri": uri()}) as opened:
        catalog = opened._catalog
        catalog.create_namespace(namespace)
        try:
            yield opened
        finally:
            for table in catalog.list_tables(namespace):
                catalog.drop_table(table)
            catalog.drop_namespace(namespace)


def create_table(opened: IcebergSink, name: str, ddl: str) -> None:
    """An empty table with the columns of a DuckDB ``CREATE TABLE``."""
    con = opened.connection
    con.execute(f"CREATE TEMP TABLE shape_{name} ({ddl})")
    empty = con.execute(f"SELECT * FROM shape_{name}").to_arrow_table()
    opened._catalog.create_table(f"{opened._namespace}.{name}", schema=empty.schema)


@contextmanager
def schema(con: duckdb.DuckDBPyConnection) -> Iterator[str]:
    """``<catalog>.<schema>`` for a fresh schema, on a connection that has the
    catalog attached; it is dropped with its tables."""
    name = f"{ALIAS}.conf_{uuid4().hex[:16]}"
    con.execute(f"CREATE SCHEMA {name}")
    try:
        yield name
    finally:
        tables = con.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_catalog || '.' || table_schema = ?",
            [name],
        ).fetchall()
        for (table,) in tables:
            con.execute(f"DROP TABLE {name}.{table}")
        con.execute(f"DROP SCHEMA {name}")
