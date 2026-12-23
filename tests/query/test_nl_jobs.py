"""ASYNC jobs: status, cancellation, result, completion (#224).

The sink, the executor, the graph and DuckDB are the real ones.
"""

from __future__ import annotations

import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm.nl.pipeline import TurnOutcome
from sqldim.core.query.dgm.planner import QueryTarget, StaticCatalog
from sqldim.core.query.dgm.runtime import (
    DuckDBBackend,
    DuckDBJobSink,
    InvalidRuntimeArgument,
    JobRecord,
    JobRequest,
    JobStatus,
    NoJobResult,
    NotConfigured,
    PlanExecutor,
    ResultKey,
    StaticDatasets,
    Unauthorized,
    UnsupportedOperation,
)
from tests.query._nl_pipeline_fixtures import SINK, Conversation, Costs, world
from tests.query._runtime_fixtures import DATASETS, RecordingSink, auth, database

EU = "EU customers"
#: Hours of work for DuckDB, and no rows to hold in memory.
ENDLESS = "SELECT sum(a.range * b.range) AS x FROM range(100000000) a, range(1000000) b"
S = JobStatus


class Clock:
    def __init__(self) -> None:
        self.at = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.at


class Desk:
    """One database and the sinks opened on it, closed at the end."""

    def __init__(self) -> None:
        self.con = database()
        self.clock = Clock()
        self.told: list[JobRecord] = []
        self.sinks: list[DuckDBJobSink] = []

    def sink(self, **kw: Any) -> DuckDBJobSink:
        args: dict[str, Any] = {
            "dataset_id": "results",
            "notify": self.told.append,
            "max_run": timedelta(seconds=60),
            "now": self.clock,
        }
        self.sinks.append(DuckDBJobSink(self.con, **{**args, **kw}))
        return self.sinks[-1]

    def tables(self) -> list[str]:
        sql = "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE 'r_j_%'"
        return [r[0] for r in self.con.cursor().execute(sql).fetchall()]


@pytest.fixture
def desk() -> Iterator[Desk]:
    d = Desk()
    yield d
    for s in d.sinks:
        s.close()


def request(sql: str = "SELECT 1 AS x", sid: str = "s", **kw: Any) -> JobRequest:
    r = JobRequest(
        query_text=sql,
        query_target=QueryTarget.SQL_DUCKDB,
        datasets=frozenset({"crm"}),
        sink_dataset="results",
        callback="https://host/cb",
        ttl=timedelta(hours=1),
        idempotency_key=ResultKey("k", "q", "d", (), ("dim_customer",)),
        principal_id="alice",
        tenant_id="acme",
        submission_id=sid,
    )
    return replace(r, **kw)


def until(check: Callable[[], Any], seconds: float = 60) -> Any:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if found := check():
            return found
        time.sleep(0.01)
    raise AssertionError("it did not happen in time")


def ended(sink: DuckDBJobSink, job_id: str) -> JobRecord:
    def over() -> JobRecord | None:
        job = sink.job("acme", job_id)
        assert job is not None
        return None if job.status in (S.QUEUED, S.RUNNING) else job

    return until(over)


# ---------------------------------------------------------------------------
# The sink
# ---------------------------------------------------------------------------


class TestLifecycle:
    async def test_a_job_completes_with_its_rows(self, desk: Desk) -> None:
        sink = desk.sink()
        sql = "SELECT id, region FROM dim_customer ORDER BY id DESC"
        ticket = await sink.enqueue(request(sql))
        assert ticket.status == "QUEUED"
        job = ended(sink, ticket.job_id)
        assert (job.status, job.row_count, job.error) == (S.COMPLETE, 10, None)
        rows = sink.result("acme", ticket.job_id).fetchall()
        assert rows == desk.con.cursor().execute(sql).fetchall()
        until(lambda: desk.told)
        assert [(j.job_id, j.status, j.callback) for j in desk.told] == [
            (job.job_id, S.COMPLETE, "https://host/cb")
        ]

    async def test_a_failure_keeps_its_reason_and_no_rows(self, desk: Desk) -> None:
        sink = desk.sink()
        ticket = await sink.enqueue(request("SELECT * FROM missing"))
        job = ended(sink, ticket.job_id)
        assert job.status is S.FAILED and "missing" in str(job.error)
        assert sink.result("acme", job.job_id) is None and desk.tables() == []
        assert until(lambda: desk.told)[0].status is S.FAILED

    async def test_the_result_goes_after_its_ttl(self, desk: Desk) -> None:
        sink = desk.sink()
        ticket = await sink.enqueue(request())
        ended(sink, ticket.job_id)
        desk.clock.at += timedelta(hours=1)
        assert sink.job("acme", ticket.job_id).status is S.COMPLETE  # type: ignore[union-attr]
        desk.clock.at += timedelta(seconds=1)
        assert sink.result("acme", ticket.job_id) is None
        assert sink.job("acme", ticket.job_id).status is S.STALE  # type: ignore[union-attr]
        assert desk.tables() == []

    async def test_rows_being_read_survive_the_ttl(self, desk: Desk) -> None:
        sink = desk.sink()
        ticket = await sink.enqueue(request("SELECT range AS a FROM range(20000)"))
        ended(sink, ticket.job_id)
        cur = sink.result("acme", ticket.job_id)
        first = cur.fetchmany(10)
        desk.clock.at += timedelta(hours=2)
        assert sink.job("acme", ticket.job_id).status is S.STALE  # type: ignore[union-attr]
        assert len(first) + len(cur.fetchall()) == 20_000


class TestCancel:
    async def test_a_running_job_stops_and_frees_the_worker(self, desk: Desk) -> None:
        sink = desk.sink()
        ticket = await sink.enqueue(request(ENDLESS))
        until(lambda: sink.job("acme", ticket.job_id).status is S.RUNNING)  # type: ignore[union-attr]
        job = sink.cancel("acme", ticket.job_id)
        assert job is not None and job.status is S.CANCELLED
        after = await sink.enqueue(request(sid="s2"))
        assert ended(sink, after.job_id).status is S.COMPLETE
        assert ended(sink, ticket.job_id).status is S.CANCELLED
        assert desk.tables() == [f"r_{after.job_id}"]
        until(lambda: len(desk.told) == 2)
        assert [j.status for j in desk.told] == [S.CANCELLED, S.COMPLETE]

    async def test_a_cancel_before_the_query_starts_is_not_lost(
        self, desk: Desk, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The interrupt finds no statement; the next one must."""
        claimed, go = threading.Event(), threading.Event()
        work = DuckDBJobSink._materialise

        def late(self: Any, job_id: str, cur: Any) -> None:
            claimed.set()
            go.wait(10)
            work(self, job_id, cur)

        monkeypatch.setattr(DuckDBJobSink, "_materialise", late)
        sink = desk.sink()
        ticket = await sink.enqueue(request(ENDLESS))
        assert claimed.wait(10)
        sink.cancel("acme", ticket.job_id)
        go.set()
        until(lambda: not sink._stop)
        assert sink.job("acme", ticket.job_id).status is S.CANCELLED  # type: ignore[union-attr]

    async def test_a_cancel_after_the_work_leaves_no_rows(
        self, desk: Desk, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The result is computed but not committed when the cancel arrives."""
        sink = desk.sink()
        get = sink._get

        def cancelled_now(job_id: str) -> JobRecord:
            on_worker = threading.current_thread().name.startswith("dgm-job_")
            if on_worker and get(job_id).status is S.RUNNING:
                sink._end(job_id, S.CANCELLED)
            return get(job_id)

        monkeypatch.setattr(sink, "_get", cancelled_now)
        ticket = await sink.enqueue(request())
        assert ended(sink, ticket.job_id).status is S.CANCELLED
        until(lambda: not sink._stop)
        assert desk.tables() == []

    async def test_a_queued_job_never_starts(self, desk: Desk) -> None:
        sink = desk.sink()
        first = await sink.enqueue(request(ENDLESS))
        second = await sink.enqueue(request(sid="s2"))
        assert sink.cancel("acme", second.job_id).status is S.CANCELLED  # type: ignore[union-attr]
        sink.cancel("acme", first.job_id)
        until(lambda: len(desk.told) == 2)
        assert sink.job("acme", second.job_id).started_at is None  # type: ignore[union-attr]

    async def test_a_finished_job_stays_complete(self, desk: Desk) -> None:
        sink = desk.sink()
        ticket = await sink.enqueue(request())
        ended(sink, ticket.job_id)
        assert sink.cancel("acme", ticket.job_id).status is S.COMPLETE  # type: ignore[union-attr]
        assert sink.result("acme", ticket.job_id).fetchall() == [(1,)]

    async def test_a_job_that_runs_too_long_fails(self, desk: Desk) -> None:
        sink = desk.sink(max_run=timedelta(milliseconds=200))
        ticket = await sink.enqueue(request(ENDLESS))
        job = ended(sink, ticket.job_id)
        assert job.status is S.FAILED and "longer than" in str(job.error)
        assert desk.tables() == []


class TestAcceptance:
    async def test_one_submission_is_one_job(self, desk: Desk) -> None:
        sink = desk.sink()
        first = await sink.enqueue(request())
        ended(sink, first.job_id)
        again = await sink.enqueue(request())
        assert (again.job_id, again.status) == (first.job_id, "COMPLETE")
        other = await sink.enqueue(request(sid="s2"))
        rival = await sink.enqueue(request(tenant_id="rival"))
        assert len({first.job_id, other.job_id, rival.job_id}) == 3

    async def test_the_same_snapshot_shares_a_usable_job(self, desk: Desk) -> None:
        key = ResultKey("k", "q", "d", ())
        sink = desk.sink()
        first = await sink.enqueue(request(idempotency_key=key))
        ended(sink, first.job_id)
        assert (
            await sink.enqueue(request(idempotency_key=key, sid="s2"))
        ).job_id == first.job_id
        desk.clock.at += timedelta(hours=2)  # stale
        third = await sink.enqueue(request(idempotency_key=key, sid="s3"))
        assert third.job_id != first.job_id

    async def test_another_language_is_refused(self, desk: Desk) -> None:
        other = next(t for t in QueryTarget if t is not QueryTarget.SQL_DUCKDB)
        with pytest.raises(UnsupportedOperation):
            await desk.sink().enqueue(request(query_target=other))

    def test_the_host_must_configure_it(self, desk: Desk) -> None:
        with pytest.raises(NotConfigured):
            desk.sink(notify=None)
        with pytest.raises(InvalidRuntimeArgument):
            desk.sink(max_run=timedelta(0))


class TestRestart:
    async def test_a_killed_process_leaves_a_failed_job(self, tmp_path: Path) -> None:
        path = tmp_path / "jobs.db"
        code = f"""
import asyncio, os, time, duckdb
from datetime import timedelta
from tests.query.test_nl_jobs import ENDLESS, request
from sqldim.core.query.dgm.runtime import DuckDBJobSink
sink = DuckDBJobSink(duckdb.connect({str(path)!r}), dataset_id="results",
                     notify=print, max_run=timedelta(minutes=5))
async def main():
    a = await sink.enqueue(request(ENDLESS))
    b = await sink.enqueue(request("SELECT 7 AS x", sid="s2"))
    while sink.job("acme", a.job_id).status != "RUNNING": time.sleep(0.01)
    print(a.job_id, b.job_id, flush=True)
    os._exit(9)
asyncio.run(main())
"""
        root = Path(__file__).resolve().parents[2]
        child = subprocess.run(
            [sys.executable, "-W", "ignore", "-c", code],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert child.returncode == 9, child.stderr[-2000:]
        running, queued = child.stdout.split()

        told: list[JobRecord] = []
        with duckdb.connect(str(path)) as con:
            sink = DuckDBJobSink(
                con,
                dataset_id="results",
                notify=told.append,
                max_run=timedelta(minutes=1),
            )
            try:
                job = sink.job("acme", running)
                assert job is not None and job.status is S.FAILED
                assert "process stopped" in str(job.error)
                assert ended(sink, queued).status is S.COMPLETE  # it had not begun
                assert sink.result("acme", queued).fetchall() == [(7,)]
                until(lambda: len(told) == 2)
            finally:
                sink.close()

    async def test_a_failed_callback_is_tried_by_the_next_sink(
        self, desk: Desk
    ) -> None:
        def down(job: JobRecord) -> None:
            raise ConnectionError("down")

        first = desk.sink(notify=down)
        ticket = await first.enqueue(request())
        assert ended(first, ticket.job_id).status is S.COMPLETE
        first.close()
        second = desk.sink()
        until(lambda: desk.told)
        second.close()
        desk.sink().close()
        assert [j.job_id for j in desk.told] == [ticket.job_id]


# ---------------------------------------------------------------------------
# The executor: grants at every call
# ---------------------------------------------------------------------------


def executor(desk: Desk, sink: Any, **grants: Any) -> PlanExecutor:
    return PlanExecutor(
        auth=auth(**{"write": ("results",), **grants}),
        datasets=StaticDatasets(DATASETS),
        catalog=StaticCatalog(base=frozenset(DATASETS)),
        backend=DuckDBBackend(desk.con),
        job_sinks={SINK.value: sink},
        stream_batch_size=4,
    )


class TestExecutor:
    async def test_grants_are_checked_at_every_call(self, desk: Desk) -> None:
        sink = desk.sink()
        job_id = (await sink.enqueue(request())).job_id
        ended(sink, job_id)
        calls = ("job", "cancel_job", "job_result")

        def refused(ex: PlanExecutor, name: str, job_id: str = job_id) -> None:
            with pytest.raises(Unauthorized):
                getattr(ex, name)(SINK, job_id)

        for name in calls:
            refused(executor(desk, sink, tenant="rival"), name)
            refused(executor(desk, sink, read=("sales",)), name)
            refused(executor(desk, sink), name, "j_unknown")
        reader = executor(desk, sink, write=())
        assert reader.job(SINK, job_id).status is S.COMPLETE
        refused(reader, "cancel_job")  # no WRITE on the sink's dataset
        refused(reader, "job_result")  # no READ on it either
        done = executor(desk, sink).job_result(SINK, job_id)
        assert (done.mode, done.columns, list(done.chunks or ())) == (
            "ASYNC",
            ("x",),
            [[(1,)]],
        )

    async def test_no_result_is_an_error_not_an_empty_one(self, desk: Desk) -> None:
        sink = desk.sink()
        ex = executor(desk, sink)
        failed = (await sink.enqueue(request("SELECT * FROM missing"))).job_id
        ended(sink, failed)
        with pytest.raises(NoJobResult, match="FAILED.*missing"):
            ex.job_result(SINK, failed)
        running = (await sink.enqueue(request(ENDLESS, sid="s2"))).job_id
        with pytest.raises(NoJobResult) as exc:
            ex.job_result(SINK, running)
        assert exc.value.status in (S.QUEUED, S.RUNNING)
        assert ex.cancel_job(SINK, running).status is S.CANCELLED

    async def test_a_sink_that_does_not_report_is_unsupported(self, desk: Desk) -> None:
        ex = executor(desk, RecordingSink())
        for call in (ex.job, ex.cancel_job, ex.job_result):
            with pytest.raises(UnsupportedOperation):
                call(SINK, "j_1")


# ---------------------------------------------------------------------------
# A turn of the NL graph
# ---------------------------------------------------------------------------


class TestTurn:
    async def _queued(self, desk: Desk, sink: Any) -> tuple[Any, Any]:
        c = Conversation(world(costs=Costs(eu=5_000), sink=sink, con=desk.con))
        return c, await c.pick(await c.ask(), EU)

    async def test_the_answer_comes_from_the_job(self, desk: Desk) -> None:
        sink = desk.sink()
        c, s = await self._queued(desk, sink)
        assert s.outcome is TurnOutcome.QUEUED and s.final_result is None
        assert c.world.backend.statements == []  # nothing ran synchronously
        ended(sink, s.job.job_id)
        ex = c.world.runtime.executor
        result = ex.job_result(s.budget_decision.sink, s.job.job_id)
        rows = [r for chunk in result.chunks for r in chunk]
        region = result.columns.index("region")
        assert len(rows) == 5 and {r[region] for r in rows} == {"EU"}

    async def test_asking_again_after_a_cancel_starts_a_new_job(
        self, desk: Desk
    ) -> None:
        sink = desk.sink()
        blocker = await sink.enqueue(request(ENDLESS))
        c, s = await self._queued(desk, sink)
        ex = c.world.runtime.executor
        assert ex.cancel_job(SINK, s.job.job_id).status is S.CANCELLED
        again = await c.pick(await c.ask(), EU)
        assert again.job.job_id != s.job.job_id
        sink.cancel("acme", blocker.job_id)
        assert ended(sink, again.job.job_id).status is S.COMPLETE
        third = await c.pick(await c.ask(), EU)  # same snapshot, usable job
        assert third.job.job_id == again.job.job_id
