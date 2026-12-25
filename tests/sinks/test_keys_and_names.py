"""Every sink closes only the keys it is given, and stores values by name (#288).

A key may be one column, or a list of them as the type 2 processors give it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any

import duckdb
import pytest

from sqldim.core.kimball.dimensions.scd.processors import (
    LazySCDMetadataProcessor,
    LazySCDProcessor,
)
from sqldim.exceptions import SchemaError
from sqldim.sinks import DuckDBSink, MotherDuckSink, ParquetSink, PostgreSQLSink
from tests.conformance.runners import postgres

COLUMNS = (
    "k VARCHAR, line VARCHAR, city VARCHAR, name VARCHAR, valid_from VARCHAR, "
    "valid_to VARCHAR, is_current BOOLEAN, checksum VARCHAR"
)
Opened = tuple[Any, duckdb.DuckDBPyConnection]


@contextmanager
def _duckdb(path: Path) -> Iterator[Opened]:
    with DuckDBSink(str(path / "s.duckdb")) as sink:
        table = f"{sink._alias}.{sink._schema}.dim"
        sink.connection.execute(f"CREATE TABLE {table} ({COLUMNS})")
        yield sink, sink.connection


@contextmanager
def _motherduck(path: Path) -> Iterator[Opened]:
    with MotherDuckSink(str(path / "md.duckdb")) as sink:
        table = f"{sink._alias}.{sink._schema}.dim"
        sink.connection.execute(f"CREATE TABLE {table} ({COLUMNS})")
        yield sink, sink.connection


@contextmanager
def _postgresql(path: Path) -> Iterator[Opened]:
    if reason := postgres.unavailable():
        pytest.skip(reason)
    dsn, schema = postgres.dsn(), postgres.new_schema()
    assert dsn is not None
    with PostgreSQLSink(dsn, schema=schema) as sink:
        con = sink.connection
        con.execute(f"CREATE SCHEMA sqldim_pg.{schema}")
        try:
            con.execute(f"CREATE TABLE sqldim_pg.{schema}.dim ({COLUMNS})")
            yield sink, con
        finally:
            postgres.drop_schema(con, "sqldim_pg", schema)


@contextmanager
def _parquet(path: Path, columns: str = COLUMNS) -> Iterator[Opened]:
    sink, con = ParquetSink(str(path / "lake")), duckdb.connect()
    con.execute(f"CREATE TABLE seed ({columns})")  # a table exists once it has a file
    con.execute("INSERT INTO seed (k, is_current) VALUES ('seed', TRUE)")
    sink.write(con, "seed", "dim")
    yield sink, con
    con.close()


SINKS: dict[str, Callable[[Path], AbstractContextManager[Opened]]] = {
    "duckdb": _duckdb,
    "motherduck": _motherduck,
    "postgresql": _postgresql,
    "parquet": _parquet,
}


@pytest.fixture(params=SINKS)
def opened(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Opened]:
    with SINKS[request.param](tmp_path) as (sink, con):
        con.execute("SET threads = 1")  # the tables have a few rows
        yield sink, con


def batch(con: duckdb.DuckDBPyConnection, *rows: tuple[str, str, str, str]) -> str:
    """The columns are not in the order of the table."""
    con.execute(
        "CREATE OR REPLACE TEMP TABLE batch "
        "(k VARCHAR, line VARCHAR, name VARCHAR, city VARCHAR)"
    )
    con.executemany("INSERT INTO batch VALUES (?, ?, ?, ?)", rows)
    return "batch"


def stored(sink: Any, con: Any, what: str, where: str = "is_current") -> list[Any]:
    source = sink.current_state_sql("dim")
    source = f"({source})" if source.upper().startswith("SELECT") else source
    return con.execute(
        f"SELECT {what} FROM {source} WHERE {where} AND k <> 'seed' ORDER BY ALL"
    ).fetchall()


@pytest.mark.parametrize("key", ["k", ["k"], ["k", "line"]], ids=str)
def test_a_load_closes_only_the_keys_that_changed(opened: Opened, key: Any) -> None:
    sink, con = opened
    keys = [key] if isinstance(key, str) else key
    processor = LazySCDProcessor(key, ["name", "city"], sink, con=con)
    ann, bob = ("a", "1", "Ann", "Rome"), ("b", "1", "Bob", "Rome")
    other = [("a", "2", "Ann", "Rome")] if len(keys) == 2 else []
    processor.process(batch(con, ann, bob, *other), "dim")

    done = processor.process(batch(con, ("a", "1", "Ann", "Oslo")), "dim")

    assert (done.inserted, done.versioned, done.unchanged) == (0, 1, 0)
    # each value is in the column of its name
    assert stored(sink, con, "k, line, name, city") == sorted(
        [("a", "1", "Ann", "Oslo"), bob, *other]
    )
    assert stored(sink, con, "k, line, city", "NOT is_current") == [("a", "1", "Rome")]


def test_the_sink_reports_the_keys_it_closed(opened: Opened) -> None:
    sink, con = opened
    rows = [("a", "1", "Ann", "Rome"), ("b", "1", "Bob", "Rome")]
    LazySCDProcessor("k", ["name"], sink, con=con).process(batch(con, *rows), "dim")
    con.execute("CREATE TEMP TABLE gone AS SELECT 'a' AS k")
    assert sink.close_versions(con, "dim", ["k"], "gone", "2024-01-01") == 1
    assert stored(sink, con, "k") == [("b",)]


@pytest.mark.parametrize("name", ["duckdb", "motherduck", "postgresql"])
def test_a_column_that_the_table_lacks_writes_nothing(
    name: str, tmp_path: Path
) -> None:
    with SINKS[name](tmp_path) as (sink, con):
        con.execute("CREATE TEMP TABLE rows AS SELECT 'a' AS k, 1 AS colour")
        with pytest.raises(SchemaError, match=r"no column \['colour'\].*by name"):
            sink.write(con, "rows", "dim")
        assert stored(sink, con, "k", "TRUE") == []


def test_the_metadata_processor_closes_only_its_keys_on_parquet(tmp_path: Path) -> None:
    columns = (
        "k VARCHAR, valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, "
        "metadata VARCHAR, metadata_diff VARCHAR, row_hash VARCHAR"
    )
    with _parquet(tmp_path, columns) as (sink, con):
        processor = LazySCDMetadataProcessor("k", ["name"], sink, con=con)
        rows = [("a", "1", "Ann", "Rome"), ("b", "1", "Bob", "Rome")]
        processor.process(batch(con, *rows), "dim")
        processor.process(batch(con, ("a", "1", "Eve", "Rome")), "dim")
        # by name: the files may disagree on the type of metadata_diff (#288, G)
        found = con.execute(
            f"SELECT k, metadata->>'name' FROM read_parquet('{tmp_path}/lake/dim/**/*.parquet', "
            "union_by_name = true, hive_partitioning = false) "
            "WHERE is_current AND k <> 'seed' ORDER BY k"
        ).fetchall()
        assert found == [("a", "Eve"), ("b", "Bob")]
