"""MERGE: a window's rows replaced through ``ArtifactRuntime`` (§2.4, §6.2 Rule 10).

``write_mode = REFRESH`` from Stale is planned as a MERGE and executed by the
runtime, never by a ``SinkAdapter``.  The case's rows are put in real storage,
the plan is executed, and the sink relation is read back:

* ``artifact-duckdb`` — the sink relation is in the DuckDB store that holds the
  artifact and its transitions, and everything is one transaction;
* ``artifact-postgresql`` — the sink relation is in a fresh schema of the server
  of :mod:`tests.conformance.runners.postgres`, written by
  ``PostgreSQLWriteIdSink``;
* ``artifact-iceberg`` — the sink relation is a merge-on-read table in a fresh
  namespace of the REST catalog of :mod:`tests.conformance.runners.iceberg`,
  written by ``IcebergWriteIdSink``.

The result is the state the run ends in and the rows that are then stored.  No
other sink has a ``WriteIdSink``, so the runtime raises ``UnsupportedOperation``
for it (D46) and there is no backend here for one.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import duckdb

from sqldim.core.query.dgm.annotations import WriteModeKind
from sqldim.core.query.dgm.planner import SinkTarget
from sqldim.core.query.dgm.runtime import (
    MaterialisationFailed,
    WriteIdSink,
    WriteOperation,
)
from sqldim.sinks.file.iceberg_write_id import IcebergWriteIdSink
from sqldim.sinks.sql.postgresql import PostgreSQLWriteIdSink
from tests.conformance.cases import Case
from tests.conformance.cases.export import TYPES
from tests.conformance.oracle.export import rows_of
from tests.conformance.runners import Backend, iceberg, postgres
from tests.conformance.runners.duckdb_sql import insert_rows

ALIAS = "sqldim_pg_wid"
#: (the sink relation as DuckDB names it and as the plan names it, how the table
#: is created, the registered write-id sinks)
Opened = tuple[str, str, str, dict[SinkTarget, WriteIdSink]]
Harness = Callable[[duckdb.DuckDBPyConnection], AbstractContextManager[Opened]]


@contextmanager
def _duckdb(_con: duckdb.DuckDBPyConnection) -> Iterator[Opened]:
    yield "daily", "daily", "", {}


@contextmanager
def _postgresql(con: duckdb.DuckDBPyConnection) -> Iterator[Opened]:
    dsn, schema = postgres.dsn(), postgres.new_schema()
    assert dsn is not None
    sink = PostgreSQLWriteIdSink(dsn, schema=schema, alias=ALIAS)
    sink.attach(con)
    con.execute(f"CREATE SCHEMA {ALIAS}.{schema}")
    try:
        sink.create_commit_log(con)
        yield f"{ALIAS}.{schema}.daily", "daily", "", {SinkTarget.POSTGRESQL: sink}
    finally:
        postgres.drop_schema(con, ALIAS, schema)


@contextmanager
def _iceberg(con: duckdb.DuckDBPyConnection) -> Iterator[Opened]:
    uri = iceberg.uri()
    assert uri is not None
    sink = IcebergWriteIdSink(uri, alias=iceberg.ALIAS)
    sink.attach(con)
    with iceberg.schema(con) as schema:
        relation = f"{schema}.daily"
        yield relation, relation, iceberg.MERGE_ON_READ, {SinkTarget.ICEBERG: sink}


def _table(
    con: duckdb.DuckDBPyConnection,
    name: str,
    cols: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    options: str = "",
) -> None:
    columns = ", ".join(f"{c} {TYPES[c]}" for c in cols)
    con.execute(f"CREATE TABLE {name} ({columns}) {options}")
    insert_rows(con, name, [[r[c] for c in cols] for r in rows])


def _merge(target: SinkTarget, harness: Harness) -> Callable[[Case], Any]:
    def run(case: Case) -> Any:
        # the artifact store of the runtime's own tests; imported here because
        # that module is a test module
        from tests.query import test_dgm_runtime_artifact as store

        i, cols = case.input, case.input["columns"]
        assert (i["start"], i["end"]) == (store.W0, store.W1)
        con = duckdb.connect()
        try:
            for statement in store.STORE_SQL:
                con.execute(statement)
            store.seed_complete_then_stale(con)
            con.execute("DROP TABLE events; DROP TABLE daily")
            with harness(con) as (relation, planned, options, sinks):
                _table(con, "events", cols, i["window_rows"])
                _table(con, relation, cols, i["before"], options)
                rt = store.runtime(con, mode=WriteModeKind.REFRESH, sinks=sinks)
                write = store.write(WriteOperation.MERGE, target, relation=planned)
                try:
                    end = rt.execute(store.plan_for(rt, w=write)).state
                except MaterialisationFailed as exc:
                    end = exc.state
                rows = con.execute(f"SELECT {', '.join(cols)} FROM {relation}")
                stored = [dict(zip(cols, r)) for r in rows.fetchall()]
                return end.value, rows_of(stored, cols)
        finally:
            con.close()

    return run


def _backend(
    target: SinkTarget,
    harness: Harness,
    requires: Callable[[], str | None] | None = None,
) -> Backend:
    return Backend(
        f"artifact-{target.value.lower()}",
        f"ArtifactRuntime executing a MERGE WritePlan into {target.value}: "
        "written and read back on real storage",
        frozenset({"sink_merge"}),
        _merge(target, harness),
        requires=requires,
    )


DUCKDB = _backend(SinkTarget.DUCKDB, _duckdb)
POSTGRESQL = _backend(SinkTarget.POSTGRESQL, _postgresql, postgres.unavailable)
ICEBERG = _backend(SinkTarget.ICEBERG, _iceberg, iceberg.unavailable)
