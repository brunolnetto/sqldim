"""Changes that the ``checksum`` column alone cannot see.

It is equal for NULL and for ``''``, and for ``x|y, z`` and ``x, y|z``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from itertools import product
from typing import Any

import duckdb
import pytest

from sqldim.core.kimball.dimensions.scd.processors import LazySCDMetadataProcessor
from sqldim.core.kimball.dimensions.scd.processors.lazy._stored import (
    fingerprint_of,
    row_checksum,
    shape_of,
)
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
from sqldim.sinks import DuckDBSink

TEXTS = [None, "", "x", "|", "x|", "|x", "||", "NULL", "0", ",", "1:x", "1:x,0:"]


@pytest.mark.parametrize(
    "compared",
    [
        f"{row_checksum(['a', 'b'])} || {shape_of(['a', 'b'])}",
        fingerprint_of(["a", "b"], {}),
    ],
    ids=["checksum-and-shape", "fingerprint"],
)
def test_two_rows_compare_equal_only_if_their_values_are(compared: str) -> None:
    con = duckdb.connect()
    con.execute("CREATE TABLE t (a VARCHAR, b VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?, ?)", list(product(TEXTS, TEXTS)))
    counts = con.execute(f"SELECT count(*), count(DISTINCT {compared}) FROM t")
    assert counts.fetchall() == [(len(TEXTS) ** 2, len(TEXTS) ** 2)]


SCD = "valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, checksum VARCHAR"
META = (
    "id VARCHAR, valid_from VARCHAR, valid_to VARCHAR, is_current BOOLEAN, "
    "metadata VARCHAR, metadata_diff VARCHAR, row_hash VARCHAR"
)
PAIRS = [("a", "old_a"), ("b", "old_b")]
MINI = dict(
    natural_key="id",
    base_columns=["a", "b"],
    mini_dim_columns=["age", "band"],
    base_dim_table="dim",
    mini_dim_table="mini",
    mini_dim_fk_col="sk",
)

#: the columns of the dimension besides the key, and the processor of a sink
KINDS: dict[str, tuple[str, Callable[[Any], Any]]] = {
    "type1": (
        "a VARCHAR, b VARCHAR",
        lambda s: LazyType1Processor("id", ["a", "b"], s),
    ),
    "type2": ("a VARCHAR, b VARCHAR", lambda s: LazySCDProcessor("id", ["a", "b"], s)),
    "type2-metadata": ("", lambda s: LazySCDMetadataProcessor("id", ["a", "b"], s)),
    "type3": (
        "a VARCHAR, b VARCHAR, old_a VARCHAR, old_b VARCHAR",
        lambda s: LazyType3Processor("id", PAIRS, s),
    ),
    "type4": (
        "a VARCHAR, b VARCHAR, sk BIGINT",
        lambda s: LazyType4Processor(**MINI, sink=s),
    ),
    "type5": (
        "a VARCHAR, b VARCHAR, sk BIGINT, now_sk BIGINT",
        lambda s: LazyType5Processor(**MINI, sink=s, current_profile_fk_col="now_sk"),
    ),
    "type6": (
        "a VARCHAR, b VARCHAR, c VARCHAR",
        lambda s: LazyType6Processor("id", ["c"], ["a", "b"], s),
    ),
}


class Dimension:
    def __init__(self, sink: Any, kind: str) -> None:
        columns, make = KINDS[kind]
        self.kind, self.con = kind, sink.connection
        self.schema = f"{sink._alias}.{sink._schema}"
        columns = f"id VARCHAR, {columns}, {SCD}" if columns else META
        self.con.execute(f"CREATE TABLE {self.schema}.dim ({columns})")
        self.con.execute(
            f"CREATE TABLE {self.schema}.mini (id BIGINT, age VARCHAR, band VARCHAR)"
        )
        self.processor = make(sink)

    def load(self, *rows: Sequence[Any]) -> tuple[int, int, int]:
        """The keys inserted, changed and left alone.  A row is id, a, b, age, band."""
        self.con.execute(
            "CREATE OR REPLACE TABLE batch "
            "(id VARCHAR, a VARCHAR, b VARCHAR, age VARCHAR, band VARCHAR)"
        )
        self.con.executemany("INSERT INTO batch VALUES (?, ?, ?, ?, ?)", rows)
        if self.kind in ("type4", "type5"):
            done = self.processor.process("batch")
            return done["inserted"], done["versioned"], done["unchanged"]
        columns = "id, a, b, 'c' AS c" if self.kind == "type6" else "id, a, b"
        self.con.execute(f"CREATE OR REPLACE VIEW part AS SELECT {columns} FROM batch")
        done = self.processor.process("part", "dim")
        return done.inserted, done.versioned, done.unchanged

    def current(self, columns: str) -> list[Any]:
        return self.con.execute(
            f"SELECT {columns} FROM {self.schema}.dim WHERE is_current ORDER BY id"
        ).fetchall()


@pytest.fixture
def new_dimension(tmp_path: Any) -> Iterator[Callable[[str], Dimension]]:
    with DuckDBSink(str(tmp_path / "s.duckdb")) as sink:
        yield lambda kind: Dimension(sink, kind)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    ("first", "then"),
    [((None, "x"), ("", "x")), (("", "x"), (None, "x")), (("x|y", "z"), ("x", "y|z"))],
    ids=["null-to-empty", "empty-to-null", "separator"],
)
def test_the_change_is_stored(
    new_dimension: Any, kind: str, first: Any, then: Any
) -> None:
    dim = new_dimension(kind)
    assert dim.load(("k", *first, "30", "high")) == (1, 0, 0)
    assert dim.load(("k", *first, "30", "high")) == (0, 0, 1)
    assert dim.load(("k", *then, "30", "high")) == (0, 1, 0)
    assert dim.load(("k", *then, "30", "high")) == (0, 0, 1)
    if kind != "type2-metadata":
        assert dim.current("a, b") == [then]


@pytest.mark.parametrize("kind", [k for k in KINDS if k != "type2-metadata"])
def test_the_checksum_column_keeps_its_formula(new_dimension: Any, kind: str) -> None:
    """Stored tables hold it, and contracts compute it again."""
    dim = new_dimension(kind)
    dim.load(("k", None, "x", "30", "high"))
    text = {"type6": "c||x", "type4": "|x|1", "type5": "|x|1"}.get(kind, "|x")
    expected = dim.con.execute("SELECT md5(?)", [text]).fetchall()
    assert dim.current("checksum") == expected


@pytest.mark.parametrize("kind", ["type2", "type4"])
def test_a_value_that_the_database_wrote_otherwise_is_no_change(
    new_dimension: Any, kind: str
) -> None:
    """PostgreSQL gives a ``jsonb`` back with its keys in another order."""
    dim = new_dimension(kind)
    row = ("k", '{"bb": 1,  "a": 2}', None, "30", "high")
    dim.load(row)
    dim.con.execute(f"""UPDATE {dim.schema}.dim SET a = '{{"a": 2, "bb": 1}}'""")
    assert dim.load(row) == (0, 0, 1)


# ---------------------------------------------------------------------------
# A NULL in the mini-dimension of types 4 and 5
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["type4", "type5"])
def test_a_profile_with_a_null_is_a_profile(new_dimension: Any, kind: str) -> None:
    dim = new_dimension(kind)
    rows = [
        ("a", "Ann", "x", "30", "high"),
        ("e", "Eva", "x", "", "high"),
        ("n", "Nia", "x", None, "high"),
        ("o", "Oto", "x", None, None),
    ]
    assert dim.load(*rows) == (4, 0, 0)
    assert dim.load(*rows) == (0, 0, 4)
    mini = f"{dim.schema}.mini"
    found = dim.con.execute(
        f"SELECT d.id, m.age, m.band FROM {dim.schema}.dim d JOIN {mini} m "
        "ON m.id = d.sk ORDER BY 1"
    )
    assert found.fetchall() == [(r[0], *r[3:]) for r in rows]
    assert dim.con.execute(f"SELECT count(*) FROM {mini}").fetchall() == [(4,)]


@pytest.mark.parametrize("kind", ["type4", "type5"])
def test_a_profile_stored_twice_has_one_id(new_dimension: Any, kind: str) -> None:
    """Older loads added a profile with a NULL again each time."""
    dim = new_dimension(kind)
    dim.con.execute(
        f"INSERT INTO {dim.schema}.mini VALUES (3, NULL, 'high'), (4, NULL, 'high')"
    )
    row = ("n", "Nia", "x", None, "high")
    assert dim.load(row) == (1, 0, 0)
    assert dim.current("sk") == [(3,)]
    assert dim.load(row) == (0, 0, 1)
