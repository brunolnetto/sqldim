"""Every file of a Parquet table has the columns and the types of the table (#288).

DuckDB reads the files with the types of one of them.  The names of the files are
random, so files that disagree gave 2 for 1.5 in some tables and not in others.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest

from sqldim.core.kimball.dimensions.scd.processors import (
    LazySCDMetadataProcessor,
    LazyType3Processor,
)
from sqldim.exceptions import SchemaError
from sqldim.io import Compactor, ParquetLayoutError
from sqldim.sinks import ParquetSink, SinkUnsupported


class Lake:
    def __init__(self, path: Path) -> None:
        self.root, self.con = path / "lake", duckdb.connect()
        self.con.execute("SET threads = 1")
        self.sink = ParquetSink(str(self.root))

    def write(self, select: str, table: str = "t") -> int:
        self.con.execute(f"CREATE OR REPLACE VIEW rows AS {select}")
        return self.sink.write(self.con, "rows", table)

    def copy(self, select: str, name: str) -> None:
        """A file that the sink did not write."""
        out = self.root / "t" / name
        out.parent.mkdir(parents=True, exist_ok=True)
        self.con.execute(f"COPY ({select}) TO '{out}' (FORMAT parquet)")

    def rows(self, columns: str = "*", table: str = "t") -> list[Any]:
        source = self.sink.current_state_sql(table)
        return self.con.execute(f"SELECT {columns} FROM {source} ORDER BY 1").fetchall()

    def types(self, table: str = "t") -> dict[str, str]:
        source = self.sink.current_state_sql(table)
        found = self.con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
        return {name: kind for name, kind, *_ in found}

    def files(self) -> list[Path]:
        return sorted(self.root.rglob("*.parquet"))


@pytest.fixture
def lake(tmp_path: Path) -> Iterator[Lake]:
    lake = Lake(tmp_path)
    yield lake
    lake.con.close()


def test_a_value_is_stored_with_the_type_of_the_table(lake: Lake) -> None:
    """As ``INSERT`` does, and the same whatever the names of the files are."""
    lake.con.execute("CREATE TABLE plain (k INTEGER, n BIGINT, is_current BOOLEAN)")
    for i in range(12):
        lake.write("SELECT 1 AS k, 5::BIGINT AS n, TRUE AS is_current", f"t{i}")
        lake.write("SELECT 2 AS k, 1.5::DOUBLE AS n, TRUE AS is_current", f"t{i}")
        lake.con.execute("DELETE FROM plain")
        lake.con.execute("INSERT INTO plain SELECT * FROM rows")
        (inserted,) = lake.con.execute("SELECT n FROM plain").fetchall()
        assert lake.rows("k, n", f"t{i}") == [(1, 5), (2, *inserted)]
        assert lake.types(f"t{i}")["n"] == "BIGINT"


def test_a_column_is_found_by_its_name(lake: Lake) -> None:
    lake.write("SELECT 1 AS k, 'a' AS X, 'b' AS y, TRUE AS is_current")
    lake.write("SELECT TRUE AS is_current, 'd' AS Y, 'c' AS x, 2 AS k")
    lake.write("SELECT 3 AS k, 'e' AS x, TRUE AS is_current")
    assert lake.rows("k, x, y") == [(1, "a", "b"), (2, "c", "d"), (3, "e", None)]
    assert list(lake.types()) == ["k", "X", "y", "is_current"]


def test_a_column_that_the_table_lacks_is_refused(lake: Lake) -> None:
    lake.write("SELECT 1 AS k, TRUE AS is_current")
    before = lake.files()
    with pytest.raises(SchemaError, match=r"no column \['colour'\].*by name"):
        lake.write("SELECT 2 AS k, 'red' AS colour, TRUE AS is_current")
    assert lake.files() == before


def test_a_value_that_does_not_fit_writes_nothing(lake: Lake) -> None:
    lake.write("SELECT 1 AS k, 5 AS n, TRUE AS is_current")
    before = lake.files()
    bad = "CASE WHEN i = 299999 THEN 'x' ELSE '7' END AS n, i % 2 = 0 AS is_current"
    with pytest.raises(duckdb.ConversionException):
        lake.write(f"SELECT i::INTEGER AS k, {bad} FROM range(300000) t(i)")
    assert lake.files() == before


def test_a_column_of_nothing_but_null_has_a_type(lake: Lake) -> None:
    lake.write("SELECT 1 AS k, NULL AS phone, TRUE AS is_current")
    lake.write("SELECT 2 AS k, '555' AS phone, TRUE AS is_current")
    assert lake.types()["phone"] == "VARCHAR"
    assert lake.rows("k, phone") == [(1, None), (2, "555")]


def test_nothing_changes_in_a_table_without_files(lake: Lake) -> None:
    lake.con.execute("CREATE TABLE none (k INTEGER, a INTEGER)")
    assert lake.sink.close_versions(lake.con, "t", "k", "none", "2026-01-01") == 0
    assert lake.sink.update_attributes(lake.con, "t", "k", "none", ["a"]) == 0
    assert lake.sink.rotate_attributes(lake.con, "t", "k", "none", [("a", "b")]) == 0
    assert lake.sink.is_new(lake.con, "t")


def test_an_interrupted_rewrite_is_not_a_new_table(lake: Lake) -> None:
    lake.write("SELECT 1 AS k, TRUE AS is_current")
    (lake.root / "t").rename(lake.root / "t.sqldim-old-0123")
    with pytest.raises(SinkUnsupported, match="was interrupted.*sqldim-old"):
        lake.write("SELECT 1 AS k, TRUE AS is_current")
    (lake.root / "t.sqldim-old-0123").rename(lake.root / "t")
    assert lake.rows("k") == [(1,)]


def test_the_first_load_gives_every_column_its_type(lake: Lake) -> None:
    lake.con.execute("CREATE TABLE src AS SELECT 'a' AS k, 5::BIGINT AS n")
    LazyType3Processor("k", [("n", "old_n")], lake.sink, con=lake.con).process(
        "src", "three"
    )
    types = lake.types("three")
    assert (types["n"], types["old_n"], types["valid_to"]) == (
        "BIGINT",
        "BIGINT",
        "VARCHAR",
    )
    LazySCDMetadataProcessor("k", ["n"], lake.sink, con=lake.con).process("src", "bag")
    types = lake.types("bag")
    assert (types["metadata"], types["metadata_diff"]) == ("JSON", "JSON")
    assert types["valid_from"] == types["valid_to"] == "TIMESTAMP WITH TIME ZONE"


def test_compaction_repairs_a_table_whose_files_disagree(lake: Lake) -> None:
    """As the metadata processor wrote them before #288."""
    lake.copy("SELECT 1 AS k, NULL AS diff, 1 AS n", "a.parquet")
    lake.copy(
        "SELECT 2 AS k, '{\"x\": 1}'::JSON AS diff, 1.5::DOUBLE AS n", "b.parquet"
    )
    with pytest.raises(duckdb.Error):
        lake.rows()
    assert Compactor.compact(lake.con, str(lake.root / "t")) == 2
    assert lake.rows() == [(1, None, 1.0), (2, '{"x": 1}', 1.5)]


def test_compaction_refuses_a_value_that_only_a_directory_holds(lake: Lake) -> None:
    """Without ``partition_by`` too: the column would be NULL in the new files."""
    lake.copy("SELECT 1 AS k", "is_current=true/a.parquet")
    lake.copy("SELECT 2 AS k, TRUE AS is_current", "is_current=true/b.parquet")
    with pytest.raises(ParquetLayoutError, match="migrate_legacy_parquet"):
        Compactor.compact(lake.con, str(lake.root / "t"))
