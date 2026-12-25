"""Random sequences of SCD loads give what a plain Python model says (#288).

``_model.py`` states the rules and ``_loads.py`` makes the sequences.  A failure
prints the smallest part of the sequence that still fails, and its seed.  Run
more sequences with ``SCD_SEQUENCES=500``.

The random sequences leave out what is known to differ.  Each of those cases has
a strict ``xfail`` below, with its smallest example: when the code changes, the
test fails, and the case must return to the sequences.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterator, Sequence
from datetime import timedelta
from random import Random
from typing import Any

import duckdb
import narwhals as nw
import polars as pl
import pytest

from sqldim import DimensionModel, Field, SCD2Mixin
from sqldim.core.kimball.dimensions.scd.processors.lazy.type2 import _lazy_type2
from sqldim.core.kimball.dimensions.scd.processors.lazy.type6 import _lazy_type6
from sqldim.core.kimball.dimensions.scd.processors.scd_engine import (
    LazySCDProcessor,
    NarwhalsSCDProcessor,
)
from sqldim.sinks import DuckDBSink, MotherDuckSink, ParquetSink, PostgreSQLSink
from tests.conformance.runners import postgres
from tests.scd import _loads
from tests.scd._loads import (
    HANDLED,
    KINDS,
    MINI,
    NUMBERS,
    PERIOD,
    Handled,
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


def of_one_key(loads: Loads) -> Loads:
    keys = [row[0] for step in loads for batch in step.batches for row in batch]
    parts = [
        Step(s.call, tuple(b for b in batches if b))
        for s in loads
        for batches in [[tuple(r for r in b if r[0] == keys[0]) for b in s.batches]]
    ]
    return tuple(s for s in parts if s.batches)


@pytest.mark.parametrize("kind", ["type1", "type2", "type3", "type6"])
def test_parquet_stores_what_the_model_says(parquet: Fresh, kind: str) -> None:
    """``ParquetSink`` has no ``upsert``, so it takes no mini-dimension."""
    for seed, number, loads in sequences(kind):
        if kind == "type2":
            loads = of_one_key(loads)
        check(lambda n: parquet(kind, n), kind, seed, number, loads)


HIDDEN = {"|": "p", "x|": "xp", "|x": "px", "None": "none"}


@pytest.mark.parametrize("kind", HANDLED)
def test_the_handler_stores_what_the_model_says(kind: str) -> None:
    """Without repeated keys, which the handler does not take, and what is known."""

    def known(step: Step) -> Step:
        rows = {r[0]: r for r in step.batches[0]}.values()
        kept = tuple(
            (key, HIDDEN.get(a, a), HIDDEN.get(b, b), n, 0) for key, a, b, n, _ in rows
        )
        return Step(step.call, (kept,))

    for seed in range(SEQUENCES * 2):
        loads = random_loads(Random(seed), "whole", ["process"])
        loads = tuple(known(step) for step in loads)
        check(lambda _: Handled(kind), kind, seed, "whole", loads)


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


# ---------------------------------------------------------------------------
# Known differences, each with its smallest example
# ---------------------------------------------------------------------------

known = pytest.mark.xfail(
    strict=True, raises=AssertionError, reason="#288: waits for a decision"
)
Rows = Sequence[tuple[Any, ...]]


def loads_of(*batches: Rows, call: str = "process") -> Loads:
    return tuple(Step(call, (tuple(rows),)) for rows in batches)


@known
@pytest.mark.parametrize(
    ("where", "kind"),
    [("parquet", "type2"), ("parquet", "metadata"), ("motherduck", "type2")],
)
def test_a_load_closes_only_the_keys_that_changed(
    request: pytest.FixtureRequest, where: str, kind: str
) -> None:
    """Every key loses its current version when one of them changes."""
    fresh = request.getfixturevalue(where)
    a, b = ("a", "x", "y", 1, 0), ("b", "x", "y", 1, 0)
    loads = loads_of([a, b], [("a", "z", "y", 1, 0)])
    assert not difference(fresh(kind, "whole"), loads, kind)


@known
def test_parquet_reads_what_the_metadata_processor_wrote(parquet: Fresh) -> None:
    """The first version stores ``metadata_diff`` without a type.

    DuckDB takes the types of the first file that it finds, and the names of the
    files are random, so about one table in three cannot be read again.
    """
    loads = loads_of(*([("a", text, "y", 1, 0)] for text in "xyz"))
    for _ in range(24):
        assert not difference(parquet("metadata", "whole"), loads, "metadata")


def _in_another_order(sink: Any, table: str) -> list[Any]:
    """One row, loaded into a table that has its columns in another order."""
    con = sink.connection
    con.execute(f"CREATE TABLE {table} (id VARCHAR, b VARCHAR, a VARCHAR, {PERIOD}, checksum VARCHAR)")  # fmt: skip
    con.execute("CREATE TEMP TABLE one AS SELECT 'k' AS id, 'x' AS a, 'y' AS b")
    LazySCDProcessor("id", ["a", "b"], sink, con=con).process("one", "dim")
    return con.execute(f"SELECT id, a, b FROM {table}").fetchall()


def test_duckdb_matches_the_columns_by_name() -> None:
    with DuckDBSink(":memory:") as sink:
        table = f"{sink._alias}.{sink._schema}.dim"
        assert _in_another_order(sink, table) == [("k", "x", "y")]


@known
def test_motherduck_matches_the_columns_by_name(tmp_path: Any) -> None:
    """The values are stored by position, in the wrong columns."""
    with MotherDuckSink(str(tmp_path / "md.duckdb")) as sink:
        table = f"{sink._alias}.{sink._schema}.dim"
        assert _in_another_order(sink, table) == [("k", "x", "y")]


@known
@pytest.mark.skipif(bool(postgres.unavailable()), reason="needs PostgreSQL")
def test_postgresql_matches_the_columns_by_name() -> None:
    """The values are stored by position, in the wrong columns."""
    dsn, schema = postgres.dsn(), postgres.new_schema()
    assert dsn is not None
    with PostgreSQLSink(dsn, schema=schema) as sink:
        con = sink.connection
        con.execute(f"CREATE SCHEMA sqldim_pg.{schema}")
        try:
            table = f"sqldim_pg.{schema}.dim"
            assert _in_another_order(sink, table) == [("k", "x", "y")]
        finally:
            postgres.drop_schema(con, "sqldim_pg", schema)


@known
@pytest.mark.parametrize("call", ["process", "stream"])
def test_metadata_takes_an_empty_batch(duck: Fresh, call: str) -> None:
    """``process()`` raises ``TypeError``; a stream counts the batch as failed."""
    assert not difference(
        duck("metadata", "whole"), loads_of((), call=call), "metadata"
    )


@known
@pytest.mark.parametrize("kind", [k for k in KINDS if k != "metadata"])
def test_a_row_without_a_key_is_not_new_at_each_load(duck: Fresh, kind: str) -> None:
    row = (None, "x", "y", 1, 0)
    dim = duck(kind, "whole")
    dim.run(loads_of([row])[0])
    assert dim.run(loads_of([row])[0])[0][0] == 0


@known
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


class _Documented(DimensionModel, SCD2Mixin, table=True):
    """The pair as ``docs/reference/dimensions.md`` declares it."""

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


@known
def test_type_3_declared_as_documented_stores_the_change(monkeypatch: Any) -> None:
    """The change is lost, and the load says that it was made."""
    monkeypatch.setitem(_loads.HANDLED, "type3", _Documented)
    loads = loads_of([("a", "x", "y", 1, 0)], [("a", "z", "y", 1, 0)])
    assert not difference(Handled("type3"), loads, "type3")


def _engine(stored: tuple[Any, Any], *batch: tuple[Any, Any]) -> Any:
    text = {"a": pl.Utf8, "b": pl.Utf8}
    current = pl.DataFrame(
        {"id": ["a"], "a": [stored[0]], "b": [stored[1]], "is_current": [True]},
        schema_overrides=text,
    )
    rows = {
        "id": ["a"] * len(batch),
        "a": [a for a, _ in batch],
        "b": [b for _, b in batch],
    }
    incoming = pl.DataFrame(rows, schema_overrides=text)
    return NarwhalsSCDProcessor(["id"], ["a", "b"]).process(
        nw.from_native(incoming), nw.from_native(current)
    )


@known
@pytest.mark.parametrize(
    ("before", "after"),
    [(("x|y", "z"), ("x", "y|z")), ((None, "z"), ("", "z"))],
    ids=["bar", "null"],
)
def test_the_in_memory_engine_sees_the_change(before: Any, after: Any) -> None:
    assert _engine(before, after).versioned == 1


@known
def test_the_in_memory_engine_makes_one_current_version() -> None:
    """Two rows of one key, equal or not, are two versions to insert."""
    assert len(_engine(("x", "y"), ("z", "y"), ("z", "y")).to_insert) == 1
