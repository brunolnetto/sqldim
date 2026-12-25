"""Random sequences of SCD loads, and the dimensions that receive them (#288)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import count
from random import Random
from typing import Any

import duckdb
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine, select

from sqldim import DimensionModel, Field, SCD2Mixin
from sqldim.core.kimball.dimensions.scd.handler import SCDHandler
from sqldim.core.kimball.dimensions.scd.processors import (
    LazySCDMetadataProcessor,
    LazySCDProcessor,
    LazyType1Processor,
    LazyType3Processor,
    LazyType4Processor,
    LazyType5Processor,
    LazyType6Processor,
)
from sqldim.sinks import ParquetSink, SinkUnsupported
from tests.scd._model import Counts, Model, Refused, Row, latest

TEXTS = [None, "", " ", "x", "X", "x|", "|x", "|", "None", "NULL", "0", "é", "it's"]
KEYS = ["a", "A", "a ", "a|", "1", "01", ""]
DAYS = [date(2024, 1, 1), date(2024, 2, 29), date(1969, 12, 31)]
NUMBERS = {
    # the type of the table, the type of the batch, the values
    "whole": ("BIGINT", "BIGINT", [None, 0, 1, -1, 10, 2**40]),
    "decimal": ("DECIMAL(12,2)", "INTEGER", [None, 0, 1, 10, 100]),
    "real": ("DOUBLE", "DOUBLE", [None, 0.0, 0.1, 1.0, 1e20]),
    "day": ("DATE", "DATE", [None, *DAYS]),
    "flag": ("BOOLEAN", "BOOLEAN", [None, True, False]),
}
COLUMNS = ("id", "a", "b", "n", "seq")


@dataclass(frozen=True)
class Step:
    """One call: ``process`` (one batch), ``stream`` or ``latest`` (several).

    ``latest`` is a stream with ``deduplicate_by="seq"``.
    """

    call: str
    batches: tuple[tuple[tuple[Any, ...], ...], ...]


Loads = tuple[Step, ...]


def random_loads(rng: Random, number: str, calls: Sequence[str]) -> Loads:
    values, seq = NUMBERS[number][2], count()
    keys = rng.sample(KEYS, 3)
    texts = rng.sample(TEXTS, 4)

    def row() -> tuple[Any, ...]:
        n = rng.choice(values)
        return (rng.choice(keys), rng.choice(texts), rng.choice(texts), n, next(seq))

    def batch(call: str) -> tuple[tuple[Any, ...], ...]:
        rows = [row() for _ in range(rng.randrange(4))]
        if call != "latest" and rng.random() < 0.9:
            rows = list({r[0]: r for r in rows}.values())  # most batches are valid
            if rows and rng.random() < 0.3:
                rows.append(rng.choice(rows))
        return tuple(rows)

    steps = []
    for _ in range(rng.randrange(2, 6)):
        call = rng.choice(calls)
        many = 1 if call == "process" else rng.randrange(1, 4)
        steps.append(Step(call, tuple(batch(call) for _ in range(many))))
    return tuple(steps)


def smaller(loads: Loads) -> Iterator[Loads]:
    """*loads* without one call, one batch or one row."""
    for i, step in enumerate(loads):
        yield loads[:i] + loads[i + 1 :]
        for j, batch in enumerate(step.batches):
            rest = step.batches[:j], step.batches[j + 1 :]
            if rest != ((), ()):
                yield (*loads[:i], Step(step.call, rest[0] + rest[1]), *loads[i + 1 :])
            for k in range(len(batch)):
                cut = (*rest[0], batch[:k] + batch[k + 1 :], *rest[1])
                yield (*loads[:i], Step(step.call, cut), *loads[i + 1 :])


def smallest(loads: Loads, fails: Callable[[Loads], Any]) -> Loads:
    """A part of *loads* that still fails and of which no smaller part does."""
    while cut := next((s for s in smaller(loads) if fails(s)), None):
        loads = cut
    return loads


# ---------------------------------------------------------------------------
# The dimensions
# ---------------------------------------------------------------------------

PERIOD = "valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN"
PROFILE: dict[str, Any] = dict(
    natural_key="id",
    base_columns=["a"],
    mini_dim_columns=["b", "n"],
    base_dim_table="dim",
    mini_dim_table="mini",
    mini_dim_fk_col="sk",
)
VALUES = "a VARCHAR, b VARCHAR, n {n}, seq BIGINT"
KINDS: dict[str, tuple[str, str, Callable[..., Any]]] = {
    # the columns besides the key, those that are read, the processor
    "type1": (
        f"{VALUES}, {{period}}, checksum VARCHAR",
        "id, a, b, n, seq",
        lambda s, con: LazyType1Processor("id", ["a", "b", "n"], s, con=con),
    ),
    "type2": (
        f"{VALUES}, {{period}}, checksum VARCHAR",
        "id, a, b, n, seq",
        lambda s, con: LazySCDProcessor("id", ["a", "b", "n"], s, con=con),
    ),
    "metadata": (
        "{period}, metadata VARCHAR, metadata_diff VARCHAR, row_hash VARCHAR",
        "id, metadata, metadata_diff",
        lambda s, con: LazySCDMetadataProcessor("id", ["a", "b", "n"], s, con=con),
    ),
    "type3": (
        f"{VALUES}, old_a VARCHAR, old_b VARCHAR, old_n {{n}}, {{period}}, checksum VARCHAR",
        "id, a, b, n, seq, old_a, old_b, old_n",
        lambda s, con: LazyType3Processor(
            "id", [(c, f"old_{c}") for c in "abn"], s, con=con
        ),
    ),
    "type4": (
        "a VARCHAR, seq BIGINT, sk BIGINT, {period}, checksum VARCHAR",
        "id, a, m.b, m.n, seq",
        lambda s, con: LazyType4Processor(**PROFILE, sink=s, con=con),
    ),
    "type5": (
        "a VARCHAR, seq BIGINT, sk BIGINT, {period}, checksum VARCHAR, now_sk BIGINT",
        "id, a, m.b, m.n, seq, w.b, w.n",
        lambda s, con: LazyType5Processor(
            **PROFILE, sink=s, con=con, current_profile_fk_col="now_sk"
        ),
    ),
    "type6": (
        f"{VALUES}, {{period}}, checksum VARCHAR",
        "id, a, b, n, seq",
        lambda s, con: LazyType6Processor("id", ["a"], ["b", "n"], s, con=con),
    ),
}
MINI = {"type4", "type5"}


class _Batches:
    """A finite stream of the tables ``batch0``, ``batch1``, …"""

    def __init__(self, tables: Sequence[str]) -> None:
        self.tables = tables

    def stream(self, con: Any, batch_size: int = 0) -> Iterator[str]:
        for table in self.tables:
            yield f"SELECT * FROM {table}"

    def commit(self, offset: Any) -> None: ...

    def checkpoint(self) -> int:
        return 0


def _json(value: Any) -> Any:
    return value.isoformat() if isinstance(value, date) else value


class Stored:
    """A new, empty dimension of one kind behind *sink*."""

    def __init__(self, sink: Any, con: duckdb.DuckDBPyConnection, kind: str, number: str) -> None:  # fmt: skip
        self.sink, self.con, self.kind, self.number = sink, con, kind, number
        columns, self.shown, make = KINDS[kind]
        table, self.batch_type, _ = NUMBERS[number]
        columns = f"id VARCHAR, {columns.format(n=table, period=PERIOD)}"
        if not isinstance(sink, ParquetSink):
            at = f"{sink._alias}.{sink._schema}"
            con.execute(f"CREATE OR REPLACE TABLE {at}.dim ({columns})")
            con.execute(
                f"CREATE OR REPLACE TABLE {at}.mini (id BIGINT, b VARCHAR, n {table})"
            )
        else:  # a Parquet table exists once it has a file
            con.execute(f"CREATE OR REPLACE TABLE seed ({columns})")
            con.execute("INSERT INTO seed (id, is_current) VALUES ('seed', TRUE)")
            sink.write(con, "seed", "dim")
        self.processor = make(sink, con)

    def close(self) -> None:
        """The connection belongs to the test."""

    def _put(self, name: str, rows: Sequence[tuple[Any, ...]]) -> None:
        self.con.execute(
            f"CREATE OR REPLACE TABLE {name} "
            f"(id VARCHAR, a VARCHAR, b VARCHAR, n {self.batch_type}, seq BIGINT)"
        )
        if rows:
            self.con.executemany(f"INSERT INTO {name} VALUES (?, ?, ?, ?, ?)", rows)

    def run(self, step: Step) -> tuple[Counts, int]:
        """The counts of the call and how many of its batches were refused."""
        names = [f"batch{i}" for i in range(len(step.batches))]
        for name, rows in zip(names, step.batches):
            self._put(name, rows)
        if step.call == "process":
            try:
                done = self._process(names[0])
            except SinkUnsupported:
                return (0, 0, 0), 1
            return done, 0
        by = {"deduplicate_by": "seq"} if step.call == "latest" else {}
        done = self.processor.process_stream(_Batches(names), "dim", **by)
        counts = done.inserted, done.versioned, done.unchanged
        return counts, done.batches_failed

    def _process(self, name: str) -> Counts:
        if self.kind in MINI:
            done = self.processor.process(name)
            return done["inserted"], done["versioned"], done["unchanged"]
        done = self.processor.process(name, "dim")
        return done.inserted, done.versioned, done.unchanged

    def versions(self) -> dict[Any, list[Row]]:
        """The stored versions of each key.  Fails if their periods have a gap."""
        source = self.sink.current_state_sql("dim")
        source = f"({source})" if source.upper().startswith("SELECT") else source
        joins = ""
        if self.kind in MINI:
            mini = f"{self.sink._alias}.{self.sink._schema}.mini"
            joins = f"LEFT JOIN {mini} m ON d.sk = m.id"
            if self.kind == "type5":
                joins += f" LEFT JOIN {mini} w ON d.now_sk = w.id"
        shown = ", ".join(c if "." in c else f"d.{c}" for c in self.shown.split(", "))
        rows = self.con.execute(
            f"SELECT d.valid_from::TIMESTAMPTZ, d.valid_to::TIMESTAMPTZ, d.is_current, "
            f"{shown} FROM {source} d {joins} WHERE d.id IS DISTINCT FROM 'seed' "
            "ORDER BY 1"
        ).fetchall()
        return by_key(rows, self._row)

    def _row(self, values: Sequence[Any]) -> Row:
        if self.kind == "metadata":
            key, bag, was = values
            return {"id": key, **json.loads(bag), "was": was and json.loads(was)}
        row = dict(zip(COLUMNS, values))
        if self.kind == "type3":
            row.update(zip(("old_a", "old_b", "old_n"), values[5:]))
        if self.kind == "type5":
            row["now"] = tuple(values[5:])
        return row


def by_key(
    rows: Sequence[Sequence[Any]],
    read: Callable[[Sequence[Any]], Row],
    gap: timedelta = timedelta(0),
) -> dict[Any, list[Row]]:
    """*rows* are (start, end, current, values…), in the order of their start.

    A version must start when the one before it ends, or at most *gap* later.
    """
    out: dict[Any, list[Row]] = {}
    ends: dict[Any, datetime | None] = {}
    for start, end, current, *values in rows:
        row = read(values)
        key = row["id"]
        before = ends.get(key)
        assert key not in out or (before and before <= start <= before + gap), (
            f"key {key!r}: a version ends at {before} and the next starts at {start}"
        )
        assert current == (end is None), f"key {key!r}: current={current}, end={end}"
        ends[key] = end
        out.setdefault(key, []).append(row)
    for key, end in ends.items():
        assert end is None, f"key {key!r} has no current version"
    return out


# ---------------------------------------------------------------------------
# The row-by-row handler
# ---------------------------------------------------------------------------


class _Row(SQLModel):
    sk: int | None = Field(default=None, primary_key=True)
    id: str
    a: str | None = None
    b: str | None = None
    n: int | None = None
    seq: int | None = None


class _Type1(_Row, DimensionModel, SCD2Mixin, table=True):
    __tablename__ = "scd_loads_1"
    __natural_key__ = ["id"]
    __scd_type__ = 1


class _Type2(_Row, DimensionModel, SCD2Mixin, table=True):
    __tablename__ = "scd_loads_2"
    __natural_key__ = ["id"]
    __scd_type__ = 2


class _Type3(_Row, DimensionModel, SCD2Mixin, table=True):
    __tablename__ = "scd_loads_3"
    __natural_key__ = ["id"]
    __scd_type__ = 3
    a: str | None = Field(default=None, scd=3, previous_column="old_a")
    b: str | None = Field(default=None, scd=3, previous_column="old_b")
    n: int | None = Field(default=None, scd=3, previous_column="old_n")
    old_a: str | None = None
    old_b: str | None = None
    old_n: int | None = None


class _Type6(_Row, DimensionModel, SCD2Mixin, table=True):
    __tablename__ = "scd_loads_6"
    __natural_key__ = ["id"]
    __scd_type__ = 6
    a: str | None = Field(default=None, scd=1)
    b: str | None = Field(default=None, scd=2)
    n: int | None = Field(default=None, scd=2)


HANDLED: dict[str, Any] = {
    "type1": _Type1,
    "type2": _Type2,
    "type3": _Type3,
    "type6": _Type6,
}


class Handled:
    """A new, empty dimension that ``SCDHandler`` loads in SQLite."""

    def __init__(self, kind: str, gap: timedelta = timedelta(seconds=30)) -> None:
        self.model, self.gap = HANDLED[kind], gap
        self.columns = [*COLUMNS]
        if kind == "type3":
            self.columns += ["old_a", "old_b", "old_n"]
        engine = create_engine("sqlite://", poolclass=StaticPool)
        SQLModel.metadata.create_all(engine, tables=[self.model.__table__])
        self.session = Session(engine)
        self.handler = SCDHandler(self.model, self.session, ["a", "b", "n"])

    def close(self) -> None:
        self.session.close()
        self.session.get_bind().dispose()  # type: ignore[union-attr]

    def run(self, step: Step) -> tuple[Counts, int]:
        records = [dict(zip(COLUMNS, row)) for row in step.batches[0]]
        done = asyncio.run(self.handler.process(records))
        return (done.inserted, done.versioned, done.unchanged), 0

    def versions(self) -> dict[Any, list[Row]]:
        self.session.expire_all()
        stored = self.session.exec(select(self.model).order_by(self.model.sk)).all()
        rows = [
            (v.valid_from, v.valid_to, v.is_current)
            + tuple(getattr(v, c) for c in self.columns)
            for v in stored
        ]
        return by_key(rows, lambda values: dict(zip(self.columns, values)), self.gap)


# ---------------------------------------------------------------------------
# The comparison
# ---------------------------------------------------------------------------


def expected(model: Model, step: Step) -> tuple[Counts, int]:
    total, refused = [0, 0, 0], 0
    for batch in step.batches:
        rows = [dict(zip(COLUMNS, r)) for r in batch]
        try:
            counts = model.load(latest(rows) if step.call == "latest" else rows)
        except Refused:
            refused += 1
            continue
        total = [x + y for x, y in zip(total, counts)]
    return (total[0], total[1], total[2]), refused


def _as_json(versions: dict[Any, list[Row]]) -> dict[Any, list[Row]]:
    def convert(row: Any) -> Any:
        return row and {c: convert(v) if c == "was" else _json(v) for c, v in row.items()}  # fmt: skip

    return {k: [convert(v) for v in vs] for k, vs in versions.items()}


def difference(stored: Any, loads: Loads, kind: str) -> str | None:
    """The first call after which *stored* is not what the model says."""
    try:
        return _difference(stored, loads, kind)
    finally:
        stored.close()


def _difference(stored: Any, loads: Loads, kind: str) -> str | None:
    model = Model(kind)
    for i, step in enumerate(loads):
        want = expected(model, step)
        try:
            got = stored.run(step)
            have = stored.versions()
        except Exception as exc:  # any error is a difference
            return f"call {i}: {type(exc).__name__}: {str(exc)[:300]}"
        should = _as_json(model.versions) if kind == "metadata" else model.versions
        if have != should:
            keys = [k for k in {*have, *should} if have.get(k) != should.get(k)]
            return "\n".join(
                [f"call {i}: the dimension differs"]
                + [f"  {k!r}: is {have.get(k)}\n  should be {should.get(k)}" for k in keys]
            )  # fmt: skip
        if got != want:
            return f"call {i}: (inserted, changed, unchanged), refused is {got}, should be {want}"
    return None


def show(loads: Loads) -> str:
    return "\n".join(f"  {s.call}: " + " / ".join(map(str, s.batches)) for s in loads)
