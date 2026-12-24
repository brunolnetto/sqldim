"""IcebergWriteIdSink: PipelineArtifact materialisation into Iceberg (D46; #265).

The artifact store is DuckDB; the sink relation is a table of a real REST catalog
(:mod:`tests.conformance.runners.iceberg`), created by DuckDB on the attached
catalog.  The tests mirror ``test_postgresql_write_id_sink.py`` and add what is
particular to Iceberg: the merge-on-read precondition of §6.2, and two writers of
one ``write_id``, which no primary key keeps apart.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm.annotations import PipelineArtifact, WriteModeKind
from sqldim.core.query.dgm.planner import SinkTarget
from sqldim.core.query.dgm.planner._rule10 import ArtifactTarget, plan_rule_10
from sqldim.core.query.dgm.runtime import (
    ArtifactState,
    MaterialisationFailed,
    SinkWrite,
    TransitionNotRecorded,
    UnsupportedArtifactPlan,
    UnsupportedOperation,
    WriteOperation,
)
from sqldim.sinks._write_id import (
    SinkNotAttached,
    WriteAlreadyCommitted,
    WriteIdSinkError,
)
from sqldim.sinks.file.iceberg_write_id import IcebergWriteIdSink, NotMergeOnRead
from tests.conformance.runners import iceberg
from tests.query.test_dgm_runtime_artifact import (
    KEY,
    STORE_SQL,
    W0,
    W1,
    Clock,
    assert_pa_holds,
    counts,
    model,
    plan_for,
    query,
    runtime,
    seed_complete_then_stale,
    state,
    write,
)

REASON = iceberg.unavailable()
if REASON and os.environ.get("CI") == "true":
    raise RuntimeError(REASON)
needs_catalog = pytest.mark.skipif(REASON is not None, reason=str(REASON))

ICE = SinkTarget.ICEBERG
MERGE, APPEND = WriteOperation.MERGE, WriteOperation.APPEND
OLD = [(9, 1), (8, 8)]  # id 9 lies in the window, id 8 at its end


@pytest.fixture()
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    c = duckdb.connect()
    for statement in STORE_SQL:
        c.execute(statement)
    yield c
    c.close()


def new_sink(kind: type[IcebergWriteIdSink] = IcebergWriteIdSink) -> Any:
    return kind(iceberg.uri() or "http://localhost:1", alias=iceberg.ALIAS)


class Table:
    """The Iceberg table ``daily`` of a fresh schema, seen from outside."""

    def __init__(self, con: Any, observer: Any, schema: str) -> None:
        self.con, self.observer = con, observer
        self.relation = f"{schema}.daily"

    def create(self, options: str = iceberg.MERGE_ON_READ) -> None:
        self.con.execute(
            f"CREATE TABLE {self.relation} (id INTEGER, ts TIMESTAMP, amount INTEGER) "
            f"{options}"
        )

    def seed(self) -> None:
        self.con.execute(
            f"INSERT INTO {self.relation} VALUES (9, '2024-01-01 07:00', 1), "
            "(8, '2024-01-02 00:00', 8)"
        )

    def _read(self, sql: str) -> list[Any]:
        """Through another database instance: what the catalog holds."""
        return self.observer.execute(sql).fetchall()

    def rows(self) -> list[Any]:
        return self._read(f"SELECT id, amount FROM {self.relation} ORDER BY id DESC")

    def records(self) -> dict[str, str]:
        return dict(
            self._read(
                f"SELECT key, value FROM iceberg_table_properties({self.relation}) "
                "WHERE key LIKE 'sqldim.%'"
            )
        )


@pytest.fixture()
def table(con: Any) -> Iterator[Table]:
    new_sink().attach(con)
    observer = duckdb.connect()
    new_sink().attach(observer)
    with iceberg.schema(con) as schema:
        t = Table(con, observer, schema)
        t.create()
        yield t
    observer.close()


class LostAck(IcebergWriteIdSink):
    """Commits, then loses the acknowledgement."""

    def write(self, con: Any, request: SinkWrite) -> int:
        super().write(con, request)
        raise TimeoutError("ack lost after commit")


class Before:
    """A connection that calls *hook* once, before a statement like *prefix*."""

    def __init__(self, con: Any, prefix: str, hook: Callable[[], Any]) -> None:
        self._con, self._prefix, self._hook = con, prefix, hook
        self.fired = False

    def execute(self, sql: str, *args: Any) -> Any:
        if sql.startswith(self._prefix) and not self.fired:
            self.fired = True
            self._hook()
        return self._con.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


def killed() -> None:
    raise KeyboardInterrupt("process killed mid-transaction")


class CrashMidWrite(IcebergWriteIdSink):
    def write(self, con: Any, request: SinkWrite) -> int:
        return super().write(Before(con, "CALL set_iceberg", killed), request)


def later() -> Clock:
    c = Clock()
    c.calls = 10
    return c


def ice_plan(rt: Any, table: Table, op: WriteOperation = APPEND) -> Any:
    return plan_for(rt, w=write(op, sink=ICE, relation=table.relation))


def request(relation: str, op: WriteOperation = APPEND, wid: str = "w1") -> SinkWrite:
    column = "ts" if op is MERGE else None
    return SinkWrite(relation, op, column, W0, W1, query().query_text, wid)


def refresh(con: Any, sink: Any) -> Any:
    return runtime(con, mode=WriteModeKind.REFRESH, sinks={ICE: sink})


@needs_catalog
class TestMaterialisation:
    def test_an_append_records_the_write_id(self, con: Any, table: Table) -> None:
        sink = new_sink()
        rt = runtime(con, sinks={ICE: sink})
        p = ice_plan(rt, table)
        out = rt.execute(p)
        assert out.state is ArtifactState.COMPLETE and out.rows_written == 2
        assert len(table.rows()) == 2
        assert table.records() == {f"sqldim.write_id.{p.write_id}": "2"}
        assert sink.committed(table.relation, p.write_id)
        assert not sink.committed(table.relation, "another")
        assert counts(con) == (0, 1, 2)  # the DuckDB 'daily' is untouched
        assert_pa_holds(con)

    def test_a_merge_replaces_the_window(self, con: Any, table: Table) -> None:
        seed_complete_then_stale(con)
        table.seed()
        rt = refresh(con, new_sink())
        assert rt.execute(ice_plan(rt, table, MERGE)).rows_written == 2
        ids = [i for i, _ in table.rows()]
        assert len(ids) == 3 and 8 in ids and 9 not in ids
        assert_pa_holds(con, model(WriteModeKind.REFRESH))

    def test_a_failed_merge_keeps_the_old_rows(self, con: Any, table: Table) -> None:
        """The insert fails after the delete ran in the same transaction."""
        seed_complete_then_stale(con)
        table.seed()
        con.execute("INSERT INTO events VALUES (3, '2024-01-01 10:00', 1e12)")
        rt = refresh(con, new_sink())
        with pytest.raises(MaterialisationFailed, match="out of range") as info:
            rt.execute(ice_plan(rt, table, MERGE))
        assert info.value.state is ArtifactState.STALE
        assert table.rows() == OLD and table.records() == {}
        assert_pa_holds(con, model(WriteModeKind.REFRESH))

    def test_a_crash_mid_transaction_commits_nothing(
        self, con: Any, table: Table
    ) -> None:
        rt = runtime(con, sinks={ICE: new_sink(CrashMidWrite)})
        p = ice_plan(rt, table)
        with pytest.raises(KeyboardInterrupt):
            rt.execute(p)
        assert state(con) == "In-flight" and table.rows() == []
        with pytest.raises(MaterialisationFailed):
            runtime(con, sinks={ICE: new_sink()}, clock=later()).recover(p)
        assert state(con) == "Failed" and table.records() == {}
        assert_pa_holds(con)


@needs_catalog
class TestRecovery:
    def test_a_lost_ack_after_the_commit_is_success(
        self, con: Any, table: Table
    ) -> None:
        rt = runtime(con, sinks={ICE: new_sink(LostAck)})
        p = ice_plan(rt, table)
        out = rt.execute(p)
        assert out.recovered and out.state is ArtifactState.COMPLETE
        assert rt.execute(p).replayed and len(table.rows()) == 2
        assert_pa_holds(con)

    @pytest.mark.parametrize("how", ["recover", "execute"])
    def test_a_committed_write_is_not_repeated(
        self, con: Any, table: Table, how: str
    ) -> None:
        rt = runtime(con, sinks={ICE: new_sink()}, clock=Clock(fail_at=(2,)))
        p = ice_plan(rt, table)
        with pytest.raises(TransitionNotRecorded):
            rt.execute(p)  # committed in Iceberg, succeeded not appended
        assert state(con) == "In-flight" and len(table.rows()) == 2
        # a sink that was never attached: the record is read by its own connection
        fresh = runtime(con, sinks={ICE: new_sink()}, clock=later())
        out = getattr(fresh, how)(p)
        assert out.recovered and out.rows_written is None
        assert state(con) == "Complete" and len(table.rows()) == 2
        assert_pa_holds(con)

    def test_an_unreadable_table_leaves_the_run_unresolved(
        self, con: Any, table: Table
    ) -> None:
        rt = runtime(con, sinks={ICE: new_sink()})
        p = ice_plan(rt, table)
        con.execute(f"DROP TABLE {table.relation}")
        with pytest.raises(TransitionNotRecorded, match="could not be read"):
            rt.execute(p)
        assert state(con) == "In-flight"


@needs_catalog
class TestConcurrentWriters:
    @pytest.mark.parametrize("op", [APPEND, MERGE])
    @pytest.mark.parametrize("prefix", ["INSERT INTO", "CALL set_iceberg"])
    @pytest.mark.parametrize("filled", [True, False])
    def test_two_runs_of_one_write_id_write_once(
        self, con: Any, table: Table, op: WriteOperation, prefix: str, filled: bool
    ) -> None:
        """The second one commits while the first is between its statements."""
        if filled:
            table.seed()
        sink, other = new_sink(), con.cursor()

        def rival() -> None:
            assert sink.write(other, request(table.relation, op)) == 2

        racing = Before(con, prefix, rival)
        with pytest.raises(duckdb.TransactionException, match="commit"):
            sink.write(racing, request(table.relation, op))
        assert racing.fired
        kept = 0 if not filled else (1 if op is MERGE else 2)
        assert len(table.rows()) == 2 + kept
        assert table.records() == {"sqldim.write_id.w1": "2"}
        # the connection is usable, and the record now stops the write at once
        with pytest.raises(WriteAlreadyCommitted):
            sink.write(con, request(table.relation, op))

    def test_a_row_of_another_writer_is_not_lost(self, con: Any, table: Table) -> None:
        table.seed()
        other = con.cursor()
        late = f"INSERT INTO {table.relation} VALUES (7, '2024-01-01 08:00', 7)"
        racing = Before(con, "CALL set_iceberg", lambda: other.execute(late))
        with pytest.raises(duckdb.TransactionException):
            new_sink().write(racing, request(table.relation, MERGE))
        assert table.rows() == [*OLD, (7, 7)] and table.records() == {}


COW = iceberg.MERGE_ON_READ.replace("merge-on-read", "copy-on-write")
PARTLY = "WITH ('write.delete.mode' = 'merge-on-read')"


@needs_catalog
class TestMergeOnRead:
    @pytest.mark.parametrize("options", [COW, PARTLY, ""])
    def test_a_merge_into_another_table_is_refused(
        self, con: Any, table: Table, options: str
    ) -> None:
        con.execute(f"DROP TABLE {table.relation}")
        table.create(options)
        table.seed()
        with pytest.raises(NotMergeOnRead, match="write.merge.mode"):
            new_sink().write(con, request(table.relation, MERGE))
        assert table.rows() == OLD and table.records() == {}
        assert new_sink().write(con, request(table.relation, APPEND)) == 2

    @pytest.mark.parametrize("options", [iceberg.MERGE_ON_READ, COW, ""])
    def test_rule_10_plans_from_the_table_itself(
        self, con: Any, table: Table, options: str
    ) -> None:
        """A table that is not merge-on-read is refused before any dispatch."""
        con.execute(f"DROP TABLE {table.relation}")
        table.create(options)
        seed_complete_then_stale(con)
        table.seed()
        sink = new_sink()
        rt = refresh(con, sink)
        (pa,) = model(WriteModeKind.REFRESH).annotations(PipelineArtifact)

        def plan() -> Any:
            return plan_rule_10(
                pa,
                rt.snapshot("Window", KEY),
                now=Clock()(),
                sink=ICE,
                iceberg_catalog=sink.iceberg_catalog(con, table.relation),
                target=ArtifactTarget(table.relation, "ts"),
                query=query(),
            )

        if options == iceberg.MERGE_ON_READ:
            assert rt.execute(plan()).rows_written == 2
        else:
            with pytest.raises(UnsupportedArtifactPlan, match="merge-on-read"):
                plan()
            assert state(con) == "Stale" and table.rows() == OLD


class TestWithoutCatalog:
    """Checks that need no server."""

    @pytest.mark.parametrize("kw", [{"alias": "a.b"}, {"secret": "x y"}])
    def test_identifiers_are_checked(self, kw: dict[str, str]) -> None:
        with pytest.raises(WriteIdSinkError):
            IcebergWriteIdSink("http://x", **kw)

    def test_the_uri_is_required(self) -> None:
        with pytest.raises(WriteIdSinkError):
            IcebergWriteIdSink("")

    @pytest.mark.parametrize("name", ["daily", "other.s.t", "sqldim_ice.s.t;x", None])
    def test_a_target_is_a_table_of_the_attached_catalog(self, name: Any) -> None:
        with pytest.raises(WriteIdSinkError):
            new_sink().committed(name, "w1")

    def test_a_bad_write_id_is_refused(self) -> None:
        with pytest.raises(WriteIdSinkError):
            new_sink().committed("sqldim_ice.s.t", "x'; DROP")

    def test_write_needs_attach(self, con: Any) -> None:
        with pytest.raises(SinkNotAttached):
            new_sink().write(con, request("sqldim_ice.s.daily"))

    def test_a_secret_replaces_the_missing_authorisation(self) -> None:
        sql = IcebergWriteIdSink("http://x", secret="s1", warehouse="w'h")._attach_sql
        assert 'SECRET "s1"' in sql and "'w''h'" in sql
        assert "AUTHORIZATION_TYPE" not in sql

    def test_an_unregistered_sink_is_unsupported(self, con: Any) -> None:
        rt = runtime(con)
        w = write(APPEND, sink=ICE, relation="sqldim_ice.s.daily")
        with pytest.raises(UnsupportedOperation, match="D46"):
            rt.execute(plan_for(rt, w=w))
        assert counts(con) == (0, 0, 0)
