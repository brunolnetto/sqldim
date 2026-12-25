"""A natural key that a batch brings twice, in the processors that insert (#273).

Equal rows count as one, and rows that differ refuse the whole batch.  Either
way a key never has two current versions.  The rule for the operations of the
sinks is tested in ``tests/sinks/test_repeated_keys.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from datetime import date
from typing import Any

import pytest

from sqldim.core.kimball.dimensions.scd.processors import LazySCDMetadataProcessor
from sqldim.core.kimball.dimensions.scd.processors.lazy.type1._lazy_type1 import (
    LazyType1Processor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type2._lazy_type2 import (
    LazySCDProcessor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type3._lazy_type3 import (
    LazyType3Processor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type4_5._lazy_type4_5 import (
    LazyType4Processor,
    LazyType5Processor,
)
from sqldim.core.kimball.dimensions.scd.processors.lazy.type6._lazy_type6 import (
    LazyType6Processor,
)
from sqldim.core.loaders.fact.accumulating import LazyAccumulatingLoader
from sqldim.sinks import DuckDBSink, SinkUnsupported

SCD = "valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, checksum VARCHAR"
BASE = f"id VARCHAR, name VARCHAR, city VARCHAR, {SCD}"
META = (
    "id VARCHAR, valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, "
    "metadata VARCHAR, metadata_diff VARCHAR, row_hash VARCHAR"
)
PROFILE = dict(
    natural_key="id",
    base_columns=["name"],
    mini_dim_columns=["city"],
    base_dim_table="dim",
    mini_dim_table="mini",
    mini_dim_fk_col="profile_sk",
)
Kind = tuple[str, Callable[[Any], Callable[[str], Any]]]


def _on_dim(processor: Any) -> Callable[[str], Any]:
    return lambda source: processor.process(source, "dim")


#: the columns of the dimension, and the processor as a function of a source
KINDS: dict[str, Kind] = {
    "type1": (BASE, lambda s: _on_dim(LazyType1Processor("id", ["name", "city"], s))),
    "type2": (BASE, lambda s: _on_dim(LazySCDProcessor("id", ["name", "city"], s))),
    "type2-metadata": (
        META,
        lambda s: _on_dim(LazySCDMetadataProcessor("id", ["name", "city"], s)),
    ),
    "type3": (
        f"id VARCHAR, name VARCHAR, city VARCHAR, old VARCHAR, {SCD}",
        lambda s: _on_dim(LazyType3Processor("id", [("city", "old")], s)),
    ),
    "type4": (
        f"id VARCHAR, name VARCHAR, profile_sk BIGINT, {SCD}",
        lambda s: LazyType4Processor(**PROFILE, sink=s).process,
    ),
    "type5": (
        f"id VARCHAR, name VARCHAR, profile_sk BIGINT, {SCD}, current_sk BIGINT",
        lambda s: (
            LazyType5Processor(
                **PROFILE, sink=s, current_profile_fk_col="current_sk"
            ).process
        ),
    ),
    "type6": (BASE, lambda s: _on_dim(LazyType6Processor("id", ["name"], ["city"], s))),
}

ANN = ("a", "Ann", "Rome")
MOVED = ("a", "Ann", "Oslo")
NEW = ("n", "Nia", "Bern")


class Dimension:
    def __init__(self, sink: Any, kind: str) -> None:
        self.kind = kind
        columns, make = KINDS[kind]
        self.con, self.schema = sink.connection, f"{sink._alias}.{sink._schema}"
        self.con.execute(f"CREATE TABLE {self.schema}.dim ({columns})")
        self.con.execute(f"CREATE TABLE {self.schema}.mini (id BIGINT, city VARCHAR)")
        self.process = make(sink)

    def load(self, *rows: Sequence[Any]) -> None:
        self.con.execute(
            "CREATE OR REPLACE TABLE batch (id VARCHAR, name VARCHAR, city VARCHAR)"
        )
        self.con.executemany("INSERT INTO batch VALUES (?, ?, ?)", rows)
        self.process("batch")

    def stored(self) -> list[Any]:
        dim = self.con.execute(f"FROM {self.schema}.dim ORDER BY ALL").fetchall()
        mini = self.con.execute(f"FROM {self.schema}.mini ORDER BY ALL").fetchall()
        return [dim, mini]

    def current(self) -> dict[str, int]:
        return dict(
            self.con.execute(
                f"SELECT id, count(*) FROM {self.schema}.dim WHERE is_current GROUP BY id"
            ).fetchall()
        )


@pytest.fixture(params=KINDS)
def dim(request: pytest.FixtureRequest, tmp_path: Any) -> Iterator[Dimension]:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        d = Dimension(sink, request.param)
        d.load(ANN)
        yield d


def test_equal_rows_are_one_version(dim: Dimension) -> None:
    dim.load(NEW, NEW, MOVED, MOVED)
    assert dim.current() == {"a": 1, "n": 1}


@pytest.mark.parametrize(
    "rows",
    [
        (NEW, ("n", "Nia", "Oslo")),
        (MOVED, ("a", "Ann", "Bern")),
        (ANN, MOVED),  # one of the two says that nothing changed
        (MOVED, ("a", "Ann", None)),
    ],
    ids=["new", "changed", "changed-and-not", "null"],
)
def test_rows_that_differ_refuse_the_batch(dim: Dimension, rows: Any) -> None:
    before = dim.stored()
    with pytest.raises(SinkUnsupported, match=r"1 value\(s\) of id .* several"):
        dim.load(*rows, ("other", "Oto", "Lima"))
    assert dim.stored() == before
    dim.load(MOVED)  # the next batch is not disturbed by the refused one
    assert dim.current() == {"a": 1}


@pytest.mark.parametrize("stored", [(ANN, ANN), (ANN, MOVED)], ids=["old", "one-old"])
def test_a_key_stored_twice_is_not_blamed_on_the_batch(
    dim: Dimension, stored: Any
) -> None:
    """Older loads could leave two current versions.  A new version closes both."""
    table = f"{dim.schema}.dim"
    copies = []
    for n, row in enumerate(stored):
        dim.con.execute(f"DELETE FROM {table}")
        dim.load(row)
        dim.con.execute(f"CREATE TABLE copy{n} AS FROM {table}")
        copies.append(f"FROM copy{n}")
    dim.con.execute(f"DELETE FROM {table}")
    dim.con.execute(f"INSERT INTO {table} {' UNION ALL '.join(copies)}")
    dim.load(MOVED)
    # types 1 and 3 close no version, so they cannot repair the key
    assert dim.current() == {"a": 2 if dim.kind in ("type1", "type3") else 1}


def test_a_composite_key_repeats_only_as_a_whole(tmp_path: Any) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con = sink.connection
        con.execute(f"CREATE TABLE {sink._alias}.{sink._schema}.dim ({BASE})")
        processor = LazySCDProcessor(["id", "name"], ["city"], sink)
        con.execute(
            "CREATE TABLE b1 AS FROM (VALUES ('a', 'x', 'Rome'), ('a', 'y', 'Rome'), "
            "('a', 'x', 'Rome')) v(id, name, city)"
        )
        assert processor.process("b1", "dim").inserted == 2
        con.execute("CREATE TABLE b2 AS FROM b1 UNION ALL SELECT 'a', 'y', 'Oslo'")
        with pytest.raises(SinkUnsupported, match="of id, name"):
            processor.process("b2", "dim")


class Micro:
    """A stream of one micro-batch per table."""

    def __init__(self, *tables: str) -> None:
        self.tables = tables

    def stream(self, _con: Any, _size: int) -> Iterator[str]:
        yield from (f"SELECT * FROM {t}" for t in self.tables)

    def checkpoint(self) -> None:
        return None

    def commit(self, _offset: Any) -> None:
        return None


@pytest.mark.parametrize("latest", [None, "city"])
def test_a_stream_counts_the_refused_batch_as_failed(
    tmp_path: Any, latest: str | None
) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        con = sink.connection
        dim = f"{sink._alias}.{sink._schema}.dim"
        con.execute(f"CREATE TABLE {dim} ({BASE})")
        con.execute(
            "CREATE TABLE m1 AS FROM (VALUES ('a', 'x', 'Oslo'), ('a', 'x', 'Rome')) "
            "v(id, name, city)"
        )
        con.execute("CREATE TABLE m2 AS SELECT 'b' AS id, 'y' AS name, 'Bern' AS city")
        processor = LazySCDProcessor("id", ["name", "city"], sink)
        done = processor.process_stream(Micro("m1", "m2"), "dim", deduplicate_by=latest)
        found = con.execute(f"SELECT id, city FROM {dim} ORDER BY id").fetchall()
    if latest is None:
        assert (done.batches_failed, done.batches_processed) == (1, 1)
        assert found == [("b", "Bern")]
    else:
        assert (done.batches_failed, done.batches_processed) == (0, 2)
        assert found == [("a", "Rome"), ("b", "Bern")]


# ---------------------------------------------------------------------------
# LazyAccumulatingLoader
# ---------------------------------------------------------------------------

D1, D2 = date(2024, 1, 1), date(2024, 1, 5)
ORDER = "(id VARCHAR, paid DATE, total INTEGER, sent DATE)"


def _orders(sink: Any, rows: Sequence[Any]) -> list[Any]:
    con, fact = sink.connection, f"{sink._alias}.{sink._schema}.orders"
    con.execute(f"CREATE TABLE IF NOT EXISTS {fact} {ORDER}")
    con.execute(f"CREATE OR REPLACE TABLE events {ORDER}")
    con.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", rows)
    loader = LazyAccumulatingLoader("orders", "id", ["paid", "sent"], sink)
    try:
        loader.process("events")
    finally:
        found = con.execute(f"FROM {fact} ORDER BY ALL").fetchall()
        assert len({r[0] for r in found}) == len(found)
    return found


def test_the_rows_of_a_new_order_are_joined(tmp_path: Any) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        rows = [("o1", D1, 7, None), ("o1", None, 7, D2), ("o2", None, 3, None)]
        assert _orders(sink, rows) == [("o1", D1, 7, D2), ("o2", None, 3, None)]


@pytest.mark.parametrize(
    "row", [("n", D2, 7, None), ("n", None, 8, None), ("n", None, None, D2)]
)
def test_a_new_order_with_two_answers_is_refused(tmp_path: Any, row: Any) -> None:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        first = _orders(sink, [("o1", None, 7, None)])
        with pytest.raises(SinkUnsupported, match="several"):
            _orders(sink, [("n", D1, 7, None), row, ("o1", D1, 7, None)])
        fact = f"{sink._alias}.{sink._schema}.orders"
        assert sink.connection.execute(f"FROM {fact}").fetchall() == first
