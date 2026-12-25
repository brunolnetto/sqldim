"""Random sequences of SCD loads give what a plain Python model says (#288).

``_model.py`` states the rules and ``_loads.py`` makes the sequences.  A failure
prints the smallest part of the sequence that still fails, and its seed.  Run
more sequences with ``SCD_SEQUENCES=500``.

The random sequences leave out what is known to differ.  Each of those cases has
a strict ``xfail`` below, with its smallest example: when the code changes, the
test fails, and the case must return to the sequences.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Iterator, Sequence
from datetime import timedelta
from random import Random
from typing import Any

import duckdb
import narwhals as nw
import pandas as pd
import polars as pl
import pytest
from sqlmodel import select

from sqldim import DimensionModel, Field, SCD2Mixin, SCD3Mixin
from sqldim.core.kimball.dimensions.scd.handler import SCDHandler
from sqldim.core.kimball.dimensions.scd.processors.lazy.type2 import _lazy_type2
from sqldim.core.kimball.dimensions.scd.processors.lazy.type6 import _lazy_type6
from sqldim.core.kimball.dimensions.scd.processors.scd_engine import (
    NarwhalsSCDProcessor,
)
from sqldim.sinks import DuckDBSink, MotherDuckSink, ParquetSink, SinkUnsupported
from tests.scd import _loads
from tests.scd._loads import (
    COLUMNS,
    HANDLED,
    KINDS,
    MINI,
    NUMBERS,
    Handled,
    InMemory,
    Loads,
    Step,
    Stored,
    difference,
    random_loads,
    show,
    smallest,
)

SEQUENCES = int(os.environ.get("SCD_SEQUENCES", "12"))
Fresh = Callable[[str, str], Any]


@pytest.fixture(autouse=True)
def _quiet() -> Iterator[None]:
    """A refused batch of a stream is logged as an error, and here it is expected."""
    logging.disable(logging.ERROR)
    yield
    logging.disable(logging.NOTSET)


@pytest.fixture
def duck() -> Iterator[Fresh]:
    with DuckDBSink(":memory:") as sink:
        sink.connection.execute("SET threads = 1")  # the tables have a few rows
        yield lambda kind, number: Stored(sink, sink.connection, kind, number)


@pytest.fixture
def parquet(tmp_path: Any) -> Iterator[Fresh]:
    con, made = duckdb.connect(), iter(range(10**9))
    con.execute("SET threads = 1")
    yield lambda kind, number: Stored(
        ParquetSink(str(tmp_path / str(next(made)))), con, kind, number
    )
    con.close()


@pytest.fixture
def motherduck(tmp_path: Any) -> Iterator[Fresh]:
    """A local file stands in for the service: the SQL is the same."""
    with MotherDuckSink(str(tmp_path / "md.duckdb")) as sink:
        sink.connection.execute("SET threads = 1")
        yield lambda kind, number: Stored(sink, sink.connection, kind, number)


def calls_of(kind: str) -> list[str]:
    if kind in MINI:
        return ["process"]  # types 4 and 5 have no process_stream()
    if kind == "metadata":
        return ["process", "stream"]  # its process_stream() has no deduplicate_by
    return ["process", "stream", "latest"]


def without_known(kind: str, loads: Loads) -> Loads:
    """*loads* without what is known to differ in the SQL processors."""
    if kind != "metadata":
        return loads
    kept = [Step(s.call, tuple(b for b in s.batches if b)) for s in loads]
    return tuple(s for s in kept if s.batches)


def check(fresh: Callable[[str], Any], kind: str, seed: int, number: str, loads: Loads) -> None:  # fmt: skip
    if difference(fresh(number), loads, kind) is None:
        return

    def fails(part: Loads) -> bool:
        if without_known(kind, part) != part:
            return False  # what is known would hide the new difference
        return difference(fresh(number), part, kind) is not None

    loads = smallest(loads, fails)
    why = difference(fresh(number), loads, kind)
    pytest.fail(f"{kind}, seed {seed}, n is {number}\n{show(loads)}\n{why}")


def sequences(kind: str) -> Iterator[tuple[int, str, Loads]]:
    for seed in range(SEQUENCES):
        rng = Random(seed)
        number = rng.choice(list(NUMBERS))
        loads = random_loads(rng, number, calls_of(kind))
        yield seed, number, without_known(kind, loads)


@pytest.mark.parametrize("kind", KINDS)
def test_duckdb_stores_what_the_model_says(duck: Fresh, kind: str) -> None:
    for seed, number, loads in sequences(kind):
        check(lambda n: duck(kind, n), kind, seed, number, loads)


@pytest.mark.parametrize("kind", ["type1", "type2", "type3", "type6"])
def test_parquet_stores_what_the_model_says(parquet: Fresh, kind: str) -> None:
    """``ParquetSink`` has no ``upsert``, so it takes no mini-dimension."""
    for seed, number, loads in sequences(kind):
        check(lambda n: parquet(kind, n), kind, seed, number, loads)


@pytest.mark.parametrize("kind", [k for k in KINDS if k != "metadata"])
def test_motherduck_stores_what_the_model_says(motherduck: Fresh, kind: str) -> None:
    """``MotherDuckSink`` has no ``write_named``, which the metadata variant needs."""
    for seed, number, loads in sequences(kind):
        check(lambda n: motherduck(kind, n), kind, seed, number, loads)


@pytest.mark.parametrize("kind", HANDLED)
def test_the_handler_stores_what_the_model_says(kind: str) -> None:
    """Every row has its own key, as the handler asks, and one ``seq`` (see below)."""

    def known(step: Step) -> Step:
        rows = {r[0]: r for r in step.batches[0]}.values()
        return Step(step.call, (tuple((*r[:4], 0) for r in rows if r[0] is not None),))

    for seed in range(SEQUENCES * 2):
        loads = random_loads(Random(seed), "whole", ["process"])
        loads = tuple(known(step) for step in loads)
        check(lambda _: Handled(kind), kind, seed, "whole", loads)


def test_the_in_memory_engine_stores_what_the_model_says() -> None:
    for seed in range(SEQUENCES * 2):
        loads = random_loads(Random(seed), "whole", ["process"])
        check(lambda _: InMemory(), "type2", seed, "whole", loads)


# ---------------------------------------------------------------------------
# The comparison finds the defects that were corrected
# ---------------------------------------------------------------------------


def _finds(fresh: Fresh, kind: str) -> bool:
    return any(
        difference(fresh(kind, number), loads, kind)
        for seed in range(60)
        for number in [Random(seed).choice(list(NUMBERS))]
        for loads in [random_loads(Random(seed), number, calls_of(kind))]
    )


def test_it_finds_a_hidden_change(duck: Fresh, monkeypatch: Any) -> None:
    """#279: the checksum alone is equal for NULL and for an empty text."""
    monkeypatch.setattr(_lazy_type2, "shape_of", lambda columns: "''")
    assert _finds(duck, "type2")


def test_it_finds_a_repeated_key(duck: Fresh, monkeypatch: Any) -> None:
    """#273: a key that a batch brings twice gets two current versions."""
    monkeypatch.setattr(_lazy_type6, "one_row_per_key", lambda *a: None)
    assert _finds(duck, "type6")


def test_it_finds_a_version_of_an_equal_load(duck: Fresh, monkeypatch: Any) -> None:
    """#277: the batch must be compared in the types of the table."""
    real = _lazy_type6.fingerprint_of
    monkeypatch.setattr(_lazy_type6, "fingerprint_of", lambda c, stored: real(c, {}))
    assert _finds(duck, "type6")


Rows = Sequence[tuple[Any, ...]]


def loads_of(*batches: Rows, call: str = "process") -> Loads:
    return tuple(Step(call, (tuple(rows),)) for rows in batches)


# ---------------------------------------------------------------------------
# What #288 corrected, each with its smallest example
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_a_row_without_a_key_refuses_the_batch(duck: Fresh, kind: str) -> None:
    good, bad = ("a", "x", "y", 1, 0), (None, "x", "y", 1, 0)
    dim = duck(kind, "whole")
    for call in calls_of(kind)[:2]:  # process, and stream where it exists
        assert dim.run(loads_of([good, bad], call=call)[0]) == ((0, 0, 0), 1)
    assert dim.versions() == {}
    if kind in MINI:
        at = f"{dim.sink._alias}.{dim.sink._schema}.mini"
        assert dim.con.execute(f"SELECT count(*) FROM {at}").fetchone() == (0,)
    assert dim.run(loads_of([good])[0]) == ((1, 0, 0), 0)


def test_type_3_recovers_a_lost_change_without_the_checksum() -> None:
    """A lost change left the old value under the checksum of the new one."""
    dim = Handled("type3")
    old, new = (loads_of([("a", text, "y", 1, 0)])[0] for text in "xz")
    dim.run(old)
    (row,) = dim.session.exec(select(dim.model)).all()
    row.checksum = dim.handler.compute_checksum(dict(zip(COLUMNS, new.batches[0][0])))
    dim.session.commit()
    assert dim.run(new)[0] == (0, 0, 1)  # the checksum says that nothing changed
    row.checksum = None
    dim.session.commit()
    assert dim.run(new)[0] == (0, 1, 0)
    assert (row.a, row.old_a) == ("z", "x")
    dim.close()


@pytest.mark.parametrize("kind", HANDLED)
@pytest.mark.parametrize(
    ("before", "after"),
    [(("x|y", "z"), ("x", "y|z")), ((None, "z"), ("None", "z"))],
    ids=["bar", "null"],
)
def test_the_handler_sees_the_change(kind: str, before: Any, after: Any) -> None:
    """Its checksum has the ambiguities that #279 solved in the SQL processors."""
    loads = loads_of([("a", *before, 1, 0)], [("a", *after, 1, 0)])
    assert not difference(Handled(kind), loads, kind)


class _Documented(DimensionModel, SCD2Mixin, table=True):
    """The previous column is the one that is marked."""

    __tablename__ = "scd_loads_documented"
    __natural_key__ = ["id"]
    __scd_type__ = 3
    sk: int | None = Field(default=None, primary_key=True)
    id: str
    a: str | None = None
    b: str | None = None
    n: int | None = None
    seq: int | None = None
    old_a: str | None = Field(default=None, scd=3, previous_column="a")
    old_b: str | None = None
    old_n: int | None = None


class _Named(DimensionModel, SCD2Mixin, SCD3Mixin, table=True):
    """No column is marked: ``prev_x`` holds the previous value of ``x``."""

    __tablename__ = "scd_loads_named"
    __natural_key__ = ["id"]
    __scd_type__ = 3
    sk: int | None = Field(default=None, primary_key=True)
    id: str
    city: str
    prev_city: str | None = None


class _Both(DimensionModel, SCD2Mixin, table=True):
    """The previous column is marked, and the source may bring both."""

    __tablename__ = "scd_loads_both"
    __natural_key__ = ["id"]
    __scd_type__ = 3
    sk: int | None = Field(default=None, primary_key=True)
    id: str
    city: str
    prev_city: str | None = Field(default=None, scd=3, previous_column="city")


def test_type_3_with_the_previous_column_marked(monkeypatch: Any) -> None:
    monkeypatch.setitem(_loads.HANDLED, "type3", _Documented)
    loads = loads_of([("a", "x", "y", 1, 0)], [("a", "z", "y", 1, 0)])
    assert not difference(Handled("type3"), loads, "type3")


@pytest.mark.parametrize("tracked", [["city"], ["id", "city", "prev_city"]], ids=len)
@pytest.mark.parametrize("extra", [{}, {"prev_city": None}], ids=["", "both"])
@pytest.mark.parametrize("model", [_Named, _Both])
def test_type_3_rotates_however_the_pair_is_declared(
    monkeypatch: Any, model: Any, extra: Any, tracked: Any
) -> None:
    """``DimensionalLoader`` tracks every column, the previous one too."""
    monkeypatch.setitem(_loads.HANDLED, "type3", model)
    dim = Handled("type3")
    handler = SCDHandler(model, dim.session, tracked)
    for city in ("Rome", "Oslo", "Bern"):
        asyncio.run(handler.process([{"id": "a", "city": city, **extra}]))
    (row,) = dim.session.exec(select(model)).all()
    assert (row.city, row.prev_city) == ("Bern", "Oslo")
    dim.close()


Texts = tuple[Any, Any]


def _frame(frames: Any, *rows: Any) -> Any:
    columns = {c: [r[i] for r in rows] for i, c in enumerate(("id", "a", "b"))}
    return frames.DataFrame({**columns, "is_current": [True] * len(rows)})


def _engine(frames: Any, stored: Texts, *batch: Texts, key: Any = "a") -> Any:
    """Load the rows *batch* of one key over the version *stored*."""
    current = _frame(frames, ("a", *stored), ("z", "", ""))
    incoming = _frame(frames, *((key, *texts) for texts in batch), ("y", "", ""))
    return NarwhalsSCDProcessor(["id"], ["a", "b"]).process(
        nw.from_native(incoming), nw.from_native(current)
    )


@pytest.mark.parametrize("frames", [pl, pd], ids=["polars", "pandas"])
class TestInMemoryEngine:
    @pytest.mark.parametrize(
        ("before", "after"),
        [(("x|y", "z"), ("x", "y|z")), ((None, "z"), ("", "z"))],
        ids=["bar", "null"],
    )
    def test_it_sees_the_change(self, frames: Any, before: Any, after: Any) -> None:
        assert _engine(frames, before, after).versioned == 1
        assert _engine(frames, before, before).versioned == 0

    def test_equal_rows_make_one_version(self, frames: Any) -> None:
        done = _engine(frames, ("x", "y"), ("z", "y"), ("z", "y"))
        assert (done.inserted, done.versioned, len(done.to_insert)) == (1, 1, 2)

    def test_rows_that_differ_are_refused(self, frames: Any) -> None:
        with pytest.raises(SinkUnsupported, match="different values in several rows"):
            _engine(frames, ("x", "y"), ("z", "y"), ("w", "y"))

    def test_a_row_without_a_key_is_refused(self, frames: Any) -> None:
        with pytest.raises(SinkUnsupported, match="1 row.*no value for the key"):
            _engine(frames, ("x", "y"), ("z", "y"), key=None)


# ---------------------------------------------------------------------------
# Known differences, each with its smallest example
# ---------------------------------------------------------------------------

known = pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="#288: waits for a decision"
)


@known
def test_parquet_reads_what_the_metadata_processor_wrote(parquet: Fresh) -> None:
    """The first version stores ``metadata_diff`` without a type.

    DuckDB takes the types of the first file that it finds, and the names of the
    files are random, so about one table in three cannot be read again.
    """
    loads = loads_of(*([("a", text, "y", 1, 0)] for text in "xyz"))
    for _ in range(24):
        assert not difference(parquet("metadata", "whole"), loads, "metadata")


@known
@pytest.mark.parametrize("call", ["process", "stream"])
def test_metadata_takes_an_empty_batch(duck: Fresh, call: str) -> None:
    """``process()`` raises ``TypeError``; a stream counts the batch as failed."""
    assert not difference(
        duck("metadata", "whole"), loads_of((), call=call), "metadata"
    )


@known
def test_the_handler_keeps_the_columns_it_does_not_track() -> None:
    """Type 1 writes the whole record, but only if a tracked column changed."""
    loads = loads_of([("a", "x", "y", 1, 0)], [("a", "z", "y", 1, 1)])
    assert not difference(Handled("type1"), loads, "type1")


@known
@pytest.mark.parametrize("kind", ["type2", "type6"])
def test_the_handler_leaves_no_gap_between_versions(kind: str) -> None:
    """The next version starts some microseconds after the end of the last."""
    loads = loads_of([("a", "x", "y", 1, 0)], [("a", "x", "z", 1, 0)])
    assert not difference(Handled(kind, gap=timedelta(0)), loads, kind)


@known
def test_type_3_stores_a_tracked_column_that_has_no_previous_one() -> None:
    """The change is lost, and the load says that it was made."""
    dim = Handled("type3")
    handler = SCDHandler(dim.model, dim.session, ["a", "seq"])
    for seq in (1, 2):
        done = asyncio.run(handler.process([{"id": "a", "a": "x", "seq": seq}]))
    assert done.versioned == 1
    (row,) = dim.session.exec(select(dim.model)).all()
    dim.close()
    assert row.seq == 2
