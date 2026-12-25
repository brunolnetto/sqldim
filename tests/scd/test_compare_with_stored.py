"""Types 1, 3 and 6 compare a batch with the values stored now.

They overwrite the row in place, so its ``checksum`` column stays the one of the
values that were inserted first.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from sqldim.core.kimball.dimensions.scd.processors.lazy.type1._lazy_type1 import (
    LazyType1Processor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type3._lazy_type3 import (
    LazyType3Processor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type6._lazy_type6 import (
    LazyType6Processor,
)
from sqldim.sinks import DuckDBSink, ParquetSink

SCD = "valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, checksum VARCHAR"


class Dimension:
    """One key and one tracked column, in a dimension with a previous value."""

    def __init__(self, sink: Any, con: Any, kind: str, city: str = "VARCHAR") -> None:
        self.sink, self.con, self.city = sink, con, city
        old = "" if kind == "type1" else f"old {city}, "
        columns = f"id VARCHAR, city {city}, {old}{SCD}"
        self.shown = "city" if kind == "type1" else "city, old"
        if isinstance(sink, DuckDBSink):
            con.execute(f"CREATE TABLE {sink._alias}.{sink._schema}.dim ({columns})")
        else:  # a Parquet table exists once it has a file
            con.execute(f"CREATE TABLE seed ({columns})")
            con.execute("INSERT INTO seed (id, is_current) VALUES ('seed', TRUE)")
            sink.write(con, "seed", "dim")
        self.processor: Any = (
            LazyType1Processor("id", ["city"], sink, con=con)
            if kind == "type1"
            else LazyType3Processor("id", [("city", "old")], sink, con=con)
        )

    def batch(self, city: Any, name: str = "batch", cast: str | None = None) -> str:
        self.con.execute(
            f"CREATE OR REPLACE TABLE {name} (id VARCHAR, city {cast or self.city})"
        )
        self.con.execute(f"INSERT INTO {name} VALUES ('a', ?)", [city])
        return name

    def load(self, city: Any, cast: str | None = None) -> tuple[int, int]:
        """The rows changed and the rows left as they were."""
        done = self.processor.process(self.batch(city, cast=cast), "dim")
        return done.versioned, done.unchanged

    def stored(self) -> tuple[Any, ...]:
        state = self.sink.current_state_sql("dim")
        state = f"({state})" if state.upper().startswith("SELECT") else state
        rows = self.con.execute(f"SELECT {self.shown} FROM {state} WHERE id = 'a'")
        (row,) = rows.fetchall()
        return row


@pytest.fixture(params=["duckdb", "parquet"])
def opened(request: pytest.FixtureRequest, tmp_path: Any) -> Iterator[tuple[Any, Any]]:
    if request.param == "parquet":
        yield ParquetSink(str(tmp_path / "lake")), duckdb.connect()
    else:
        with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
            yield sink, sink.connection


def test_type_1_follows_the_value_back_and_to_null(opened: Any) -> None:
    dim = Dimension(*opened, "type1")
    dim.load("Rome")
    for city, counts in (
        ("Oslo", (1, 0)),
        ("Oslo", (0, 1)),
        ("Rome", (1, 0)),
        (None, (1, 0)),
        (None, (0, 1)),
    ):
        assert dim.load(city) == counts
        assert dim.stored() == (city,)


def test_type_3_keeps_the_previous_value_when_nothing_changed(opened: Any) -> None:
    dim = Dimension(*opened, "type3")
    dim.load("Rome")
    for city, counts, stored in (
        ("Oslo", (1, 0), ("Oslo", "Rome")),
        ("Oslo", (0, 1), ("Oslo", "Rome")),
        ("Rome", (1, 0), ("Rome", "Oslo")),
        ("Rome", (0, 1), ("Rome", "Oslo")),
    ):
        assert dim.load(city) == counts
        assert dim.stored() == stored


@pytest.mark.parametrize("kind", ["type1", "type3"])
def test_the_batch_is_compared_in_the_stored_type(tmp_path: Any, kind: str) -> None:
    """5 is stored as 5.00, which is no change.  Parquet files declare no table type."""
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        dim = Dimension(sink, sink.connection, kind, city="DECIMAL(10, 2)")
        dim.load(5, cast="INTEGER")
        assert dim.load(5, cast="INTEGER") == (0, 1)
        assert dim.load("5.0", cast="VARCHAR") == (0, 1)
        assert dim.load(6, cast="INTEGER") == (1, 0)
        assert dim.load(6, cast="INTEGER") == (0, 1)


class Micro:
    def __init__(self, *tables: str) -> None:
        self.tables = tables

    def stream(self, _con: Any, _size: int) -> Iterator[str]:
        yield from (f"SELECT * FROM {t}" for t in self.tables)

    def checkpoint(self) -> None:
        return None

    def commit(self, _offset: Any) -> None:
        return None


@pytest.mark.parametrize("kind", ["type1", "type3"])
def test_a_stream_follows_the_value_back(opened: Any, kind: str) -> None:
    dim = Dimension(*opened, kind)
    dim.load("Rome")
    dim.load("Oslo")
    batches = [dim.batch(c, f"m{i}") for i, c in enumerate(("Rome", "Rome", "Oslo"))]
    done = dim.processor.process_stream(Micro(*batches), "dim")
    assert (done.versioned, done.unchanged, done.batches_failed) == (2, 1, 0)
    assert dim.stored() == (("Oslo",) if kind == "type1" else ("Oslo", "Rome"))


def test_type_3_rotates_only_the_pair_that_changed(tmp_path: Any) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con, dim = sink.connection, f"{sink._alias}.{sink._schema}.dim"
        con.execute(
            f"CREATE TABLE {dim} (id VARCHAR, city VARCHAR, area VARCHAR, "
            f"old_city VARCHAR, old_area VARCHAR, {SCD})"
        )
        pairs = [("city", "old_city"), ("area", "old_area")]
        processor = LazyType3Processor("id", pairs, sink)
        for city, area, old_city, old_area in (
            ("Rome", "A1", None, None),
            ("Rome", "A2", None, "A1"),
            ("Oslo", "A2", "Rome", "A1"),
        ):
            con.execute(
                "CREATE OR REPLACE TABLE batch AS "
                f"SELECT 'a' AS id, '{city}' AS city, '{area}' AS area"
            )
            processor.process("batch", "dim")
            found = con.execute(f"SELECT city, area, old_city, old_area FROM {dim}")
            assert found.fetchall() == [(city, area, old_city, old_area)]


@pytest.mark.parametrize("previous", ["INTEGER", "VARCHAR"])
def test_type_3_rotates_numbers_in_parquet(tmp_path: Any, previous: str) -> None:
    """Older loads left a previous value of type text in some files.

    DuckDB takes the types of the first file, and the names of the files are random.
    """
    for n in range(8):
        sink, con = ParquetSink(str(tmp_path / str(n))), duckdb.connect()
        con.execute(
            f"CREATE TABLE seed AS SELECT 'a' AS id, 5 AS qty, NULL::{previous} AS old, "
            "NULL::VARCHAR AS valid_from, NULL::VARCHAR AS valid_to, "
            "TRUE AS is_current, 'x' AS checksum"
        )
        sink.write(con, "seed", "dim")
        processor = LazyType3Processor("id", [("qty", "old")], sink, con=con)
        for rows in ("('a', 5), ('b', 1)", "('a', 6), ('b', 1)"):
            con.execute(
                f"CREATE OR REPLACE TABLE batch AS FROM (VALUES {rows}) v(id, qty)"
            )
            processor.process("batch", "dim")
        state = sink.current_state_sql("dim")
        found = con.execute(f"SELECT id, qty, old::INTEGER FROM {state} ORDER BY id")
        assert found.fetchall() == [("a", 6, 5), ("b", 1, None)]


@pytest.mark.parametrize("stream", [False, True])
def test_type_6_makes_no_version_for_an_equal_load(tmp_path: Any, stream: bool) -> None:
    """An integer in a column of decimals, in both kinds of columns."""
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con, dim = sink.connection, f"{sink._alias}.{sink._schema}.dim"
        con.execute(
            f"CREATE TABLE {dim} (id VARCHAR, tax DECIMAL(10, 2), "
            f"price DECIMAL(10, 2), {SCD})"
        )
        processor = LazyType6Processor("id", ["tax"], ["price"], sink)
        counts = []
        for tax, price in ((1, 5), (1, 5), (2, 5), (2, 6), (2, 6)):
            con.execute(
                f"CREATE OR REPLACE TABLE batch AS SELECT 'a' AS id, {tax} AS tax, "
                f"{price} AS price"
            )
            done: Any = (
                processor.process_stream(Micro("batch"), "dim")
                if stream
                else processor.process("batch", "dim")
            )
            counts.append((done.inserted, done.versioned, done.unchanged))
        versions = con.execute(f"SELECT tax, price FROM {dim} ORDER BY price")
        assert versions.fetchall() == [(2, 5), (2, 6)]
    assert counts == [(1, 0, 0), (0, 0, 1), (0, 1, 0), (0, 1, 0), (0, 0, 1)]
