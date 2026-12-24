"""IcebergSink against a real REST catalog and real files (#265).

The catalog is the one of ``tests/conformance/runners/iceberg.py``: the module is
skipped locally without ``SQLDIM_ICEBERG_URI`` and is an error under ``CI=true``.
Rows are read back through ``current_state_sql()`` on another DuckDB connection,
so a test sees what was committed.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import date, datetime
from typing import Any

import duckdb
import pytest

from sqldim.core.kimball.dimensions.scd.processors.lazy.type2._lazy_type2 import (
    LazySCDProcessor,
)
from sqldim.exceptions import SchemaError
from sqldim.sinks import IcebergSink, SinkUnsupported
from tests.conformance.runners import iceberg

if missing := iceberg.unavailable():
    if os.environ.get("CI") == "true":
        raise RuntimeError(missing)
    pytest.skip(missing, allow_module_level=True)

COLUMNS = (
    "id VARCHAR, region VARCHAR, rating INTEGER, prev_rating INTEGER, "
    "is_current BOOLEAN, valid_from DATE, valid_to DATE, shipped_at TIMESTAMP"
)
D0, D1, END = date(2023, 1, 1), date(2023, 6, 1), date(2024, 12, 31)
SHIPPED = datetime(2024, 2, 2, 10)


@pytest.fixture()
def sink() -> Iterator[IcebergSink]:
    """Table ``dim``: ``a`` with one version, ``b`` with a closed one and two regions."""
    with iceberg.sink() as opened:
        iceberg.create_table(opened, "dim", COLUMNS)
        opened.connection.execute(f"CREATE TABLE seed ({COLUMNS})")
        opened.connection.executemany(
            "INSERT INTO seed VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ["a", "N", 1, None, True, D0, None, None],
                ["b", "N", 2, None, False, D0, D1, None],
                ["b", "N", 3, 2, True, D1, None, SHIPPED],
                ["b", "S", 4, None, True, D1, None, None],
            ],
        )
        assert opened.write(opened.connection, "seed", "dim") == 4
        yield opened


def rows(sink: IcebergSink, cols: str) -> list[tuple]:
    con = duckdb.connect()
    try:
        con.execute("LOAD iceberg")
        sql = f"SELECT {cols} FROM ({sink.current_state_sql('dim')}) ORDER BY ALL"
        return con.execute(sql).fetchall()
    finally:
        con.close()


def snapshots(sink: IcebergSink) -> int:
    return len(sink._load_table("dim").snapshots())


def test_rows_are_read_back_as_they_were_written(sink: IcebergSink) -> None:
    assert rows(sink, "id, region, rating, is_current, valid_to, shipped_at") == [
        ("a", "N", 1, True, None, None),
        ("b", "N", 2, False, D1, None),
        ("b", "N", 3, True, None, SHIPPED),
        ("b", "S", 4, True, None, None),
    ]


def test_columns_are_matched_by_name_and_take_the_tables_types(sink: Any) -> None:
    sink.connection.execute(
        "CREATE VIEW more AS SELECT NULL AS valid_to, '2024-01-01' AS valid_from, "
        "5::BIGINT AS rating, 'c' AS id"
    )
    assert sink.write(sink.connection, "more", "dim") == 1
    assert rows(sink, "id, rating, valid_from, valid_to, is_current")[-1] == (
        "c", 5, date(2024, 1, 1), None, None,
    )  # fmt: skip


def test_an_unknown_column_is_refused(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW extra AS SELECT 'c' AS id, 1 AS surplus")
    with pytest.raises(SchemaError, match="surplus"):
        sink.write(sink.connection, "extra", "dim")
    assert snapshots(sink) == 1


def test_closing_touches_only_the_current_versions(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW nk AS SELECT 'b' AS id UNION ALL SELECT 'b'")
    assert sink.close_versions(sink.connection, "dim", "id", "nk", "2024-12-31") == 2
    assert rows(sink, "id, region, rating, is_current, valid_to") == [
        ("a", "N", 1, True, None),
        ("b", "N", 2, False, D1),
        ("b", "N", 3, False, END),
        ("b", "S", 4, False, END),
    ]


def test_a_composite_key(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW nk AS SELECT 'b' AS id, 'S' AS region")
    keys = ["id", "region"]
    assert sink.close_versions(sink.connection, "dim", keys, "nk", "2024-12-31") == 1
    closed = [r for r in rows(sink, "id, region, valid_to") if r[2] == END]
    assert closed == [("b", "S", END)]


def test_a_key_that_matches_nothing_commits_nothing(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW nk AS SELECT 'z' AS id")
    assert sink.close_versions(sink.connection, "dim", "id", "nk", "2024-12-31") == 0
    assert snapshots(sink) == 1


def test_an_update_leaves_the_history_alone(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW upd AS SELECT 'b' AS id, 9 AS rating")
    assert sink.update_attributes(sink.connection, "dim", "id", "upd", ["rating"]) == 2
    assert [r[0] for r in rows(sink, "rating")] == [1, 2, 9, 9]
    assert rows(sink, "id, rating, is_current")[1] == ("b", 2, False)


def test_a_rotation_leaves_the_history_alone(sink: Any) -> None:
    sink.connection.execute("CREATE VIEW rot AS SELECT 'b' AS id, 9 AS rating")
    pairs = [("rating", "prev_rating")]
    assert sink.rotate_attributes(sink.connection, "dim", "id", "rot", pairs) == 2
    assert rows(sink, "id, rating, prev_rating, is_current") == [
        ("a", 1, None, True),
        ("b", 2, None, False),
        ("b", 9, 3, True),
        ("b", 9, 4, True),
    ]


def test_a_milestone_that_is_set_is_kept(sink: Any) -> None:
    sink.connection.execute(
        "CREATE VIEW ms AS SELECT 4 AS rating, TIMESTAMP '2025-01-01' AS shipped_at "
        "UNION ALL SELECT 3, TIMESTAMP '2025-01-01' UNION ALL SELECT 1, NULL"
    )
    cols = ["shipped_at"]
    assert sink.update_milestones(sink.connection, "dim", "rating", "ms", cols) == 3
    assert rows(sink, "rating, shipped_at") == [
        (1, None),
        (2, None),
        (3, SHIPPED),
        (4, datetime(2025, 1, 1)),
    ]


def test_two_values_for_one_key_are_refused(sink: Any) -> None:
    sink.connection.execute(
        "CREATE VIEW upd AS SELECT 'a' AS id, 8 AS rating UNION ALL SELECT 'a', 9"
    )
    with pytest.raises(SinkUnsupported, match="several"):
        sink.update_attributes(sink.connection, "dim", "id", "upd", ["rating"])
    assert snapshots(sink) == 1


def test_a_concurrent_commit_is_not_lost(sink: Any) -> None:
    """The table changes between the read and the commit: the change fails."""
    from pyiceberg.exceptions import CommitFailedException, ValidationException

    stale = sink._load_table("dim")
    sink.connection.execute("CREATE VIEW nk AS SELECT 'a' AS id")
    sink.write(sink.connection, "(SELECT 'late' AS id)", "dim")
    sink._load_table = lambda _name: stale
    # refused at the commit, or when PyIceberg retries it on the new snapshot
    with pytest.raises((CommitFailedException, ValidationException)):
        sink.close_versions(sink.connection, "dim", "id", "nk", "2024-12-31")
    del sink._load_table
    assert ("late",) in rows(sink, "id")
    assert ("a", True) in rows(sink, "id, is_current")


def test_the_scd2_processor_versions_a_changed_row() -> None:
    with iceberg.sink() as sink:
        con = sink.connection
        ddl = (
            "id INTEGER, name VARCHAR, valid_from VARCHAR, valid_to VARCHAR, "
            "is_current BOOLEAN, checksum VARCHAR"
        )
        iceberg.create_table(sink, "dim", ddl)
        proc = LazySCDProcessor("id", ["name"], sink, con=con)
        for batch in ("(1, 'Ann'), (2, 'Bob')", "(1, 'Ann'), (2, 'Rob'), (3, 'Cy')"):
            con.execute(f"CREATE OR REPLACE TABLE src(id, name) AS VALUES {batch}")
            proc.process("src", "dim")
        assert rows(sink, "id, name, valid_to IS NULL, is_current") == [
            (1, "Ann", True, True),
            (2, "Bob", False, False),
            (2, "Rob", True, True),
            (3, "Cy", True, True),
        ]
