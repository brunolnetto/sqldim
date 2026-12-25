"""A key that a batch brings twice, in the operations that change rows (#271).

Equal rows count as one.  Different values for one key are refused, in every
sink, before anything is written.  The storage is the one of
``test_milestones.py``.
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from datetime import date
from typing import Any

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
from sqldim.core.loaders.fact.accumulating import LazyAccumulatingLoader
from sqldim.sinks import DuckDBSink, ParquetSink, SinkUnsupported
from tests.conformance.runners import sinks
from tests.sinks.test_milestones import HARNESSES

COLS = ("id", "name", "qty", "price", "valid_from", "valid_to", "is_current")
D1, D2 = date(2024, 1, 1), date(2025, 2, 2)
STORED = [
    ("a", "Ann", 1, 0.5, None, None, True),
    ("b", "Bob", 2, 0.5, D1, None, True),
]


@pytest.fixture(params=HARNESSES)
def opened(request: pytest.FixtureRequest) -> Iterator[sinks.Opened]:
    harness, unavailable = HARNESSES[request.param]
    reason = unavailable()
    if reason and os.environ.get("CI") == "true":
        raise RuntimeError(reason)
    if reason:
        pytest.skip(reason)
    with harness(COLS) as (sink, con, table):
        _load(con, "stored", COLS, STORED)
        sink.write(con, "memory.main.stored", table)
        yield sink, con, table


def _load(con: Any, name: str, cols: Sequence[str], rows: Sequence[Any]) -> None:
    sinks._source(con, name, cols, [dict(zip(cols, r)) for r in rows])


def _rows(opened: sinks.Opened) -> list[Any]:
    return sinks._read(*opened, COLS)


#: operation, columns of the batch, last argument
UPDATE = ("update_attributes", ("id", "name"), ["name"])
ROTATE = ("rotate_attributes", ("id", "qty"), [("qty", "price")])
FILL = ("update_milestones", ("id", "valid_from"), ["valid_from"])


def test_equal_rows_count_as_one(opened: sinks.Opened) -> None:
    sink, con, table = opened
    for (operation, cols, last), value in ((UPDATE, "New"), (ROTATE, 9), (FILL, D2)):
        batch = [("a", value), ("a", value), (None, value)]
        _load(con, f"equal_{operation}", cols, batch)
        call = getattr(sink, operation)
        call(con, table, "id", f"memory.main.equal_{operation}", last)
    assert _rows(opened) == [("a", "New", 9, 1.0, D2, None, True), STORED[1]]


def test_different_values_for_one_key_are_refused(opened: sinks.Opened) -> None:
    sink, con, table = opened
    for (operation, cols, last), values in (
        (UPDATE, ("X", "Y")),
        (ROTATE, (8, 9)),
        (FILL, (D1, D2)),
        (UPDATE, ("X", None)),
    ):
        name = f"clash_{operation}_{values[1] is None}"
        _load(con, name, cols, [("a", v) for v in values])
        with pytest.raises(SinkUnsupported, match=r"1 value\(s\) of id .* several"):
            getattr(sink, operation)(con, table, "id", f"memory.main.{name}", last)
    assert _rows(opened) == STORED


def test_the_milestones_of_one_key_may_come_in_several_rows(
    opened: sinks.Opened,
) -> None:
    sink, con, table = opened
    cols = ("id", "valid_from", "valid_to")
    _load(con, "steps", cols, [("a", D1, None), ("a", None, D2), ("a", D1, None)])
    milestones = ["valid_from", "valid_to"]
    sink.update_milestones(con, table, "id", "memory.main.steps", milestones)
    assert _rows(opened) == [("a", "Ann", 1, 0.5, D1, D2, True), STORED[1]]


def test_parquet_never_rewrites_to_another_number_of_rows(tmp_path: Any) -> None:
    """Two keys that differ as text and are one number for the stored column."""
    with sinks._parquet(COLS) as (sink, con, table):
        assert isinstance(sink, ParquetSink)
        _load(con, "stored", COLS, STORED)
        sink.write(con, "memory.main.stored", table)
        con.execute(
            "CREATE TABLE text_keys AS SELECT '1' AS qty, 'X' AS name "
            "UNION ALL SELECT '01', 'Y'"
        )
        with pytest.raises(SinkUnsupported, match="2 stored rows would become 3"):
            sink.update_attributes(con, table, "qty", "text_keys", ["name"])
        assert _rows((sink, con, table)) == STORED


# ---------------------------------------------------------------------------
# The processors: a refused batch leaves nothing behind, new keys included
# ---------------------------------------------------------------------------

SCD = "valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, checksum VARCHAR"
PROCESSORS = {
    "type1": lambda s, c: LazyType1Processor("id", ["name"], s, con=c),
    "type3": lambda s, c: LazyType3Processor("id", [("name", "old")], s, con=c),
    "type6": lambda s, c: LazyType6Processor("id", ["name"], ["city"], s, con=c),
}


@pytest.mark.parametrize("kind", PROCESSORS)
def test_a_refused_batch_writes_nothing(kind: str, tmp_path: Any) -> None:
    extra = {"type1": "", "type3": "old VARCHAR,", "type6": "city VARCHAR,"}[kind]
    city = ", 'Rome' AS city" if kind == "type6" else ""
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con = sink.connection
        dim = f"{sink._alias}.{sink._schema}.dim"
        con.execute(f"CREATE TABLE {dim} (id VARCHAR, name VARCHAR, {extra} {SCD})")
        processor = PROCESSORS[kind](sink, con)
        con.execute(f"CREATE TABLE first AS SELECT 'a' AS id, 'Ann' AS name{city}")
        processor.process("first", "dim")
        before = con.execute(f"FROM {dim}").fetchall()
        assert len(before) == 1
        con.execute(
            f"CREATE TABLE clash AS SELECT id, name{city} FROM "
            "(VALUES ('a', 'X'), ('a', 'Y'), ('new', 'N')) v(id, name)"
        )
        with pytest.raises(SinkUnsupported):
            processor.process("clash", "dim")
        assert con.execute(f"FROM {dim}").fetchall() == before


def test_a_refused_batch_of_milestones_writes_nothing(tmp_path: Any) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con = sink.connection
        fact = f"{sink._alias}.{sink._schema}.orders"
        con.execute(f"CREATE TABLE {fact} (id VARCHAR, paid DATE)")
        con.execute(f"INSERT INTO {fact} VALUES ('a', NULL)")
        con.execute(
            "CREATE TABLE clash AS FROM (VALUES ('a', DATE '2024-01-01'), "
            "('a', DATE '2025-01-01'), ('new', NULL)) v(id, paid)"
        )
        loader = LazyAccumulatingLoader("orders", "id", ["paid"], sink, con=con)
        with pytest.raises(SinkUnsupported):
            loader.process("clash")
        assert con.execute(f"FROM {fact}").fetchall() == [("a", None)]
