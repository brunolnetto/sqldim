"""``update_milestones``: one rule for every sink (#268).

A milestone that is NULL is filled; one that is set is kept, whatever arrives.
The storage of each sink is opened by the harnesses of the conformance suite.
MotherDuck has no harness: its statements run on a local DuckDB file, which is
evidence for the SQL and not for the MotherDuck service.
"""

from __future__ import annotations

import inspect
import os
import tempfile
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any

import pytest

from sqldim.core.kimball.dimensions.scd.processors.lazy.type2._lazy_type2 import (
    LazySCDProcessor,
)
from sqldim.core.loaders.fact.accumulating import LazyAccumulatingLoader
from sqldim.sinks import (
    DeltaLakeSink,
    DuckDBSink,
    IcebergSink,
    MotherDuckSink,
    ParquetSink,
    PostgreSQLSink,
    SinkUnsupported,
)
from sqldim.sinks.base import SinkAdapter
from tests.conformance.runners import iceberg, postgres, sinks

COLS = ("id", "ts", "valid_to", "is_current")  # ParquetSink partitions by the last
MILESTONES = ["ts", "valid_to"]
T1, T2 = datetime(2024, 1, 1, 8), datetime(2025, 5, 5, 9)
D1, D2 = date(2024, 1, 2), date(2025, 5, 6)

STORED = [("both", T1, D1), ("none", None, None), ("one", T1, None), ("rest", T1, None)]
INCOMING = [("both", T2, D2), ("none", T2, None), ("one", T2, D2)]
EXPECTED = [("both", T1, D1), ("none", T2, None), ("one", T1, D2), ("rest", T1, None)]


@contextmanager
def _motherduck(columns: Sequence[str]) -> Iterator[sinks.Opened]:
    with tempfile.TemporaryDirectory() as d, MotherDuckSink(db=f"{d}/md.db") as sink:
        con = sink.connection
        con.execute(
            f"CREATE TABLE {sink._alias}.{sink._schema}.dim ({sinks._ddl(columns)})"
        )
        yield sink, con, "dim"


HARNESSES: dict[str, tuple[sinks.Harness, Callable[[], str | None]]] = {
    "duckdb": (sinks._duckdb, lambda: None),
    "parquet": (sinks._parquet, lambda: None),
    "motherduck": (_motherduck, lambda: None),
    "postgresql": (sinks._postgresql, postgres.unavailable),
    "iceberg": (sinks._iceberg, iceberg.unavailable),
}


def _load(con: Any, name: str, rows: Sequence[tuple[Any, ...]]) -> None:
    sinks._source(con, name, COLS, [dict(zip(COLS, (*r, True))) for r in rows])


@pytest.fixture(params=HARNESSES)
def opened(request: pytest.FixtureRequest) -> Iterator[sinks.Opened]:
    harness, unavailable = HARNESSES[request.param]
    reason = unavailable()
    if reason and os.environ.get("CI") == "true":
        raise RuntimeError(reason)
    if reason:
        pytest.skip(reason)
    with harness(COLS) as (sink, con, table):
        _load(con, "stored", STORED)
        sink.write(con, "memory.main.stored", table)
        yield sink, con, table


def _rows(opened: sinks.Opened) -> list[tuple[Any, ...]]:
    sink, con, table = opened
    return sinks._read(sink, con, table, COLS[:3])


def test_a_set_milestone_is_kept_and_a_null_one_is_filled(
    opened: sinks.Opened,
) -> None:
    sink, con, table = opened
    _load(con, "incoming", INCOMING)
    updates = "memory.main.incoming"
    assert sink.update_milestones(con, table, "id", updates, MILESTONES) == 3
    assert _rows(opened) == EXPECTED
    # the same batch again changes nothing
    sink.update_milestones(con, table, "id", updates, MILESTONES)
    assert _rows(opened) == EXPECTED


def test_the_lazy_loader_follows_the_same_rule(opened: sinks.Opened) -> None:
    """As ``AccumulatingLoader`` does, which writes through a session."""
    sink, con, table = opened
    _load(con, "arrived", [*INCOMING, ("new", T2, None)])
    loader = LazyAccumulatingLoader(table, "id", MILESTONES, sink, con=con)
    assert loader.process("memory.main.arrived") == {"inserted": 1, "updated": 3}
    assert _rows(opened) == [*EXPECTED[:1], ("new", T2, None), *EXPECTED[1:]]


def test_every_sink_takes_the_arguments_of_the_contract() -> None:
    """The loaders pass them by position; ``PostgreSQLSink.write`` lacked one."""
    contract = {
        name: list(inspect.signature(method).parameters)
        for name, method in vars(SinkAdapter).items()
        if inspect.isfunction(method) and not name.startswith("_")
    }
    assert {"write", "close_versions", "update_milestones"} <= set(contract)
    for kind in (DuckDBSink, PostgreSQLSink, MotherDuckSink, ParquetSink, DeltaLakeSink, IcebergSink):  # fmt: skip
        for name, expected in contract.items():
            method = getattr(kind, name, None)
            if method is None:  # some sinks have no write_named
                assert name == "write_named", (kind, name)
                continue
            found = list(inspect.signature(method).parameters)
            assert found[: len(expected)] == expected, (kind, name)


def test_the_scd2_processor_writes_to_postgresql() -> None:
    if reason := postgres.unavailable():
        if os.environ.get("CI") == "true":
            raise RuntimeError(reason)
        pytest.skip(reason)
    with sinks._postgresql(COLS) as (sink, con, _table):
        con.execute(
            f"CREATE TABLE {sink._alias}.{sink._schema}.people (id VARCHAR, "
            "name VARCHAR, valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, "
            "checksum VARCHAR)"
        )
        processor = LazySCDProcessor("id", ["name"], sink, con=con)
        for name in ("Ann", "Anna"):
            con.execute(
                f"CREATE OR REPLACE TABLE source AS SELECT 'a' AS id, '{name}' AS name"
            )
            processor.process("source", "people")
        found = sinks._read(sink, con, "people", ("name", "is_current"))
    assert found == [("Ann", False), ("Anna", True)]


def test_delta_refuses() -> None:
    with sinks._delta(COLS) as (sink, con, table), pytest.raises(SinkUnsupported):
        sink.update_milestones(con, table, "id", "incoming", MILESTONES)
