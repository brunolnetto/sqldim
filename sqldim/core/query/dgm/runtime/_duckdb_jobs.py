"""A :class:`JobSink` that runs ASYNC jobs in this process, over DuckDB.

The jobs and their results live in one schema of the host's database.  The
result table and the ``COMPLETE`` status are committed in one transaction, so
a job that failed, was cancelled or died with the process leaves no rows.

One sink per database: a new sink takes over the jobs it finds there.
Every status change happens under one lock and after reading the status
again.  DuckDB does not reliably report two transactions that change the same
row (a plain ``UPDATE`` against an ``UPDATE ... RETURNING``), so a commit
alone would not keep a cancelled job from completing.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from typing import Any

from sqldim.core.query.dgm.planner._ir import check_identifier
from sqldim.core.query.dgm.planner._targets import QueryTarget
from sqldim.core.query.dgm.runtime._errors import (
    InvalidRuntimeArgument,
    NotConfigured,
    UnsupportedOperation,
)
from sqldim.core.query.dgm.runtime._jobs import (
    JobRecord,
    JobRequest,
    JobStatus,
    JobTicket,
)

__all__ = ["DuckDBJobSink"]

_log = logging.getLogger(__name__)

_COLUMNS = (
    "job_id, tenant_id, principal_id, status, datasets, callback, ttl_s, "
    "submitted_at, started_at, finished_at, row_count, error"
)
INTERRUPT_EVERY_S = 0.05
_ENDED = "('COMPLETE', 'FAILED', 'CANCELLED')"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _instant(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)


def _record(row: tuple) -> JobRecord:
    submitted = _instant(row[7])
    assert submitted is not None
    return JobRecord(
        job_id=row[0],
        tenant_id=row[1],
        principal_id=row[2],
        status=JobStatus(row[3]),
        datasets=frozenset(json.loads(row[4])),
        callback=row[5],
        ttl=timedelta(seconds=row[6]),
        submitted_at=submitted,
        started_at=_instant(row[8]),
        finished_at=_instant(row[9]),
        row_count=row[10],
        error=row[11],
    )


class DuckDBJobSink:
    """Runs jobs on *workers* threads and keeps their results for ``ttl``.

    *connection* reaches both the datasets of the jobs and *schema*, which
    this sink creates.  *notify* is called once a job has ended, with its
    record, and delivers it to ``record.callback``; it is called again after
    a restart if it raised or the process died first.  A job that runs longer
    than *max_run* fails.
    """

    def __init__(
        self,
        connection: Any,
        *,
        dataset_id: str,
        notify: Callable[[JobRecord], None],
        max_run: timedelta,
        schema: str = "dgm_jobs",
        workers: int = 1,
        now: Callable[[], datetime] = _utcnow,
    ) -> None:
        if connection is None or not dataset_id or not callable(notify):
            raise NotConfigured("DuckDBJobSink needs a connection, dataset and notify")
        if max_run <= timedelta(0):
            raise InvalidRuntimeArgument("max_run must be positive")
        self.dataset_id = dataset_id
        self._con = connection
        self._notify = notify
        self._max_run = max_run
        self._schema = check_identifier(schema, "job schema")
        self._now = now
        self._lock = threading.RLock()
        self._stop: dict[str, threading.Event] = {}  # running job → stop it
        self._timed_out: set[str] = set()
        self._pool = ThreadPoolExecutor(workers, "dgm-job")
        self._notifier = ThreadPoolExecutor(1, "dgm-job-notify")
        self._create()
        self._take_over()

    def close(self) -> None:
        """Wait for the running jobs; queued ones start with the next sink."""
        self._pool.shutdown(wait=True, cancel_futures=True)
        self._notifier.shutdown(wait=True)

    # -- storage -------------------------------------------------------------

    def _cursor(self) -> Any:
        with self._lock:
            return self._con.cursor()

    def _query(self, sql: str, params: tuple = ()) -> list[tuple]:
        with closing(self._cursor()) as cur:
            return list(cur.execute(sql, list(params)).fetchall())

    def _create(self) -> None:
        self._query(f"CREATE SCHEMA IF NOT EXISTS {self._schema}")
        self._query(
            f"CREATE TABLE IF NOT EXISTS {self._schema}.jobs ("
            "job_id TEXT PRIMARY KEY, tenant_id TEXT, principal_id TEXT, "
            "status TEXT, datasets TEXT, callback TEXT, ttl_s DOUBLE, "
            "submitted_at TEXT, started_at TEXT, finished_at TEXT, "
            "row_count BIGINT, error TEXT, "
            "query_text TEXT, result_key TEXT, notified BOOLEAN)"
        )
        self._query(
            f"CREATE TABLE IF NOT EXISTS {self._schema}.submissions ("
            "tenant_id TEXT, submission_id TEXT, job_id TEXT, "
            "PRIMARY KEY (tenant_id, submission_id))"
        )

    def _table(self, job_id: str) -> str:
        return f"{self._schema}.{check_identifier('r_' + job_id, 'result table')}"

    def _get(self, job_id: str) -> JobRecord:
        sql = f"SELECT {_COLUMNS} FROM {self._schema}.jobs WHERE job_id = ?"
        return _record(self._query(sql, (job_id,))[0])

    def _set(self, cur: Any, job_id: str, **values: Any) -> None:
        cells = ", ".join(f"{name} = ?" for name in values)
        cur.execute(
            f"UPDATE {self._schema}.jobs SET {cells} WHERE job_id = ?",
            [*values.values(), job_id],
        )

    def _end(self, job_id: str, status: JobStatus, error: str | None = None) -> None:
        with closing(self._cursor()) as cur:
            at = self._now().isoformat()
            self._set(cur, job_id, status=status.value, finished_at=at, error=error)

    def _take_over(self) -> None:
        """Settle what an earlier process left behind."""
        jobs = f"{self._schema}.jobs"
        for (job_id,) in self._query(f"SELECT job_id FROM {jobs} WHERE status = 'RUNNING'"):  # fmt: skip
            self._end(job_id, JobStatus.FAILED, "the process stopped during the job")
        for (job_id,) in self._query(
            f"SELECT job_id FROM {jobs} WHERE status IN {_ENDED} AND NOT notified"
        ):
            self._notifier.submit(self._tell, job_id)
        for (job_id,) in self._query(
            f"SELECT job_id FROM {jobs} WHERE status = 'QUEUED' ORDER BY submitted_at"
        ):
            self._pool.submit(self._run, job_id)

    # -- JobSink ---------------------------------------------------------------

    async def enqueue(self, request: JobRequest) -> JobTicket:
        return await asyncio.to_thread(self._accept, request)

    def _existing(self, r: JobRequest) -> JobTicket | None:
        """The job of this submission, or a usable one of the same result."""
        found = self._query(
            f"SELECT job_id FROM {self._schema}.submissions "
            "WHERE tenant_id = ? AND submission_id = ?",
            (r.tenant_id, r.submission_id),
        )
        if found:
            return JobTicket(found[0][0], self._get(found[0][0]).status.value)
        if not r.idempotency_key.versioned:
            return None
        for (job_id,) in self._query(
            f"SELECT job_id FROM {self._schema}.jobs "
            "WHERE tenant_id = ? AND result_key = ?",
            (r.tenant_id, r.idempotency_key.value),
        ):
            job = self._fresh(job_id)
            if job.status.usable:
                return JobTicket(job_id, job.status.value)
        return None

    def _accept(self, r: JobRequest) -> JobTicket:
        if r.query_target is not QueryTarget.SQL_DUCKDB:
            raise UnsupportedOperation(f"this sink cannot run {r.query_target.value}")
        with self._lock:
            known = self._existing(r)
            ticket = known or JobTicket(f"j_{uuid.uuid4().hex}", JobStatus.QUEUED.value)
            with closing(self._cursor()) as cur:
                cur.begin()
                if known is None:
                    self._insert(cur, ticket.job_id, r)
                cur.execute(
                    f"INSERT OR IGNORE INTO {self._schema}.submissions VALUES (?, ?, ?)",
                    [r.tenant_id, r.submission_id, ticket.job_id],
                )
                cur.commit()
            if known is None:
                self._pool.submit(self._run, ticket.job_id)
        return ticket

    def _insert(self, cur: Any, job_id: str, r: JobRequest) -> None:
        values = [
            *(job_id, r.tenant_id, r.principal_id, JobStatus.QUEUED.value),
            *(json.dumps(sorted(r.datasets)), r.callback, r.ttl.total_seconds()),
            *(self._now().isoformat(), None, None, None, None),
            *(r.query_text, r.idempotency_key.value, False),
        ]
        marks = ", ".join("?" * len(values))
        cur.execute(f"INSERT INTO {self._schema}.jobs VALUES ({marks})", values)

    # -- JobControl ------------------------------------------------------------

    def _fresh(self, job_id: str) -> JobRecord:
        """The record, after retiring a result older than its ``ttl``."""
        with self._lock:
            job = self._get(job_id)
            if job.status is not JobStatus.COMPLETE:
                return job
            assert job.finished_at is not None
            if self._now() - job.finished_at <= job.ttl:
                return job
            with closing(self._cursor()) as cur:
                cur.begin()
                cur.execute(f"DROP TABLE {self._table(job_id)}")
                self._set(cur, job_id, status=JobStatus.STALE.value)
                cur.commit()
            return self._get(job_id)

    def _owned(self, tenant_id: str, job_id: str) -> bool:
        sql = f"SELECT 1 FROM {self._schema}.jobs WHERE job_id = ? AND tenant_id = ?"
        return bool(self._query(sql, (job_id, tenant_id)))

    def job(self, tenant_id: str, job_id: str) -> JobRecord | None:
        return self._fresh(job_id) if self._owned(tenant_id, job_id) else None

    def cancel(self, tenant_id: str, job_id: str) -> JobRecord | None:
        if not self._owned(tenant_id, job_id):
            return None
        with self._lock:
            if self._get(job_id).status in (JobStatus.QUEUED, JobStatus.RUNNING):
                self._end(job_id, JobStatus.CANCELLED)
                if job_id in self._stop:
                    self._stop[job_id].set()
                self._notifier.submit(self._tell, job_id)
        return self._fresh(job_id)

    def result(self, tenant_id: str, job_id: str) -> Any | None:
        with self._lock:
            job = self.job(tenant_id, job_id)
            if job is None or job.status is not JobStatus.COMPLETE:
                return None
            cur = self._cursor()
            return cur.execute(f"SELECT * FROM {self._table(job_id)} ORDER BY rowid")

    # -- running ---------------------------------------------------------------

    def _claim(self, job_id: str) -> Any | None:
        """The cursor to run a queued job on; ``None`` if it was cancelled."""
        with self._lock:
            if self._get(job_id).status is not JobStatus.QUEUED:
                return None
            self._stop[job_id] = threading.Event()
            cur = self._cursor()
            at = self._now().isoformat()
            self._set(cur, job_id, status=JobStatus.RUNNING.value, started_at=at)
            return cur

    def _watch(self, job_id: str, cur: Any, over: threading.Event) -> None:
        """Interrupt the query of a job that was cancelled or ran too long."""
        if not self._stop[job_id].wait(self._max_run.total_seconds()):
            with self._lock:
                self._timed_out.add(job_id)
        # Repeated: an interrupt that arrives before the query starts is lost.
        while not over.wait(INTERRUPT_EVERY_S):
            cur.interrupt()

    def _materialise(self, job_id: str, cur: Any) -> None:
        """The result and its status, in one transaction or not at all."""
        sql = f"SELECT query_text FROM {self._schema}.jobs WHERE job_id = ?"
        text = self._query(sql, (job_id,))[0][0]
        cur.begin()
        cur.execute(f"CREATE TABLE {self._table(job_id)} AS {text}")
        rows = cur.fetchone()[0]
        with self._lock:
            running = self._get(job_id).status is JobStatus.RUNNING
            if not running or job_id in self._timed_out:
                raise InterruptedError
            at = self._now().isoformat()
            done = JobStatus.COMPLETE.value
            self._set(cur, job_id, status=done, finished_at=at, row_count=rows)
            cur.commit()

    def _failed(self, job_id: str, exc: Exception) -> None:
        with self._lock:
            if self._get(job_id).status is not JobStatus.RUNNING:
                return  # cancelled: that is how it ended
            why = f"{type(exc).__name__}: {exc}"
            if job_id in self._timed_out:
                why = f"the job ran longer than {self._max_run}"
            self._end(job_id, JobStatus.FAILED, why)

    def _attempt(self, job_id: str, cur: Any) -> Exception | None:
        """Run the job under its watch; why it did not complete, if it did not."""
        over = threading.Event()
        watch = threading.Thread(target=self._watch, args=(job_id, cur, over))
        watch.start()
        try:
            self._materialise(job_id, cur)
        except Exception as exc:  # noqa: BLE001 — recorded as the job's failure
            return exc
        finally:
            over.set()
            self._stop[job_id].set()
            watch.join()  # no interrupt may reach what follows
        return None

    def _run(self, job_id: str) -> None:
        cur = self._claim(job_id)
        if cur is None:
            return
        exc = self._attempt(job_id, cur)
        if exc is not None:
            cur.rollback()
            self._failed(job_id, exc)
        cur.close()
        with self._lock:
            del self._stop[job_id]
            self._timed_out.discard(job_id)
        self._notifier.submit(self._tell, job_id)

    def _tell(self, job_id: str) -> None:
        """Deliver the ending of a job once; a failed delivery stays pending."""
        sql = f"SELECT notified FROM {self._schema}.jobs WHERE job_id = ?"
        if self._query(sql, (job_id,))[0][0]:
            return
        try:
            self._notify(self._get(job_id))
        except Exception:  # noqa: BLE001 — the host's own error types
            _log.exception("the callback of job %s failed", job_id)
            return
        with self._lock, closing(self._cursor()) as cur:
            self._set(cur, job_id, notified=True)
