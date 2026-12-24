"""ASYNC jobs (§6.3 Strategy 4, §11.9): what a sink accepts and reports.

A ticket says that a job was accepted, never that it finished.  How a job
stands is asked of the sink that holds it, through
:meth:`PlanExecutor.job`, which checks the caller's grants each time::

    QUEUED → RUNNING → COMPLETE → STALE      (ttl after completion)
    QUEUED | RUNNING → CANCELLED
    RUNNING → FAILED                         (error, time limit, restart)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Protocol, runtime_checkable

from sqldim.core.query.dgm.planner._targets import QueryTarget
from sqldim.core.query.dgm.runtime._dag import ResultKey
from sqldim.core.query.dgm.runtime._errors import RuntimeAPIError

__all__ = [
    "Cursor",
    "JobControl",
    "JobRecord",
    "JobRequest",
    "JobSink",
    "JobStatus",
    "JobTicket",
    "NoJobResult",
]


class Cursor(Protocol):
    """The part of a DB-API cursor a result is read through."""

    @property
    def description(self) -> Any:
        """One entry per column, its name first."""

    def fetchall(self) -> list[tuple]:
        """Every remaining row."""
        ...

    def fetchmany(self, size: int) -> list[tuple]:
        """At most *size* further rows; empty at the end."""
        ...


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETE = "COMPLETE"  # the whole result is in the sink
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    STALE = "STALE"  # completed more than ttl ago; the result is gone

    @property
    def usable(self) -> bool:
        """Whether the job has, or may still get, a result."""
        return self in (JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.COMPLETE)


@dataclass(frozen=True)
class JobTicket:
    """What the executor accepted (§11.10 ``JobTicket``)."""

    job_id: str
    status: str


@dataclass(frozen=True)
class JobRequest:
    """One ASYNC job as handed to a :class:`JobSink`.

    ``submission_id`` is the same when one submission is sent again after a
    failure; ``idempotency_key`` names the result (§8.14).
    """

    query_text: str
    query_target: QueryTarget
    datasets: frozenset[str]
    sink_dataset: str
    callback: str
    ttl: timedelta
    idempotency_key: ResultKey
    principal_id: str
    tenant_id: str
    submission_id: str


@dataclass(frozen=True)
class JobRecord:
    """How a job stands; it never holds rows."""

    job_id: str
    tenant_id: str
    principal_id: str  # who submitted it
    status: JobStatus
    datasets: frozenset[str]
    callback: str
    ttl: timedelta
    submitted_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    row_count: int | None = None  # COMPLETE only
    error: str | None = None  # FAILED only


class NoJobResult(RuntimeAPIError):
    """The job has no result to read; ``status`` says why (§11.9)."""

    code = "NO_RESULT"

    def __init__(self, job: JobRecord) -> None:
        self.status = job.status
        why = f": {job.error}" if job.error else ""
        super().__init__(f"the job is {job.status.value} and has no result{why}")


class JobSink(Protocol):
    """A host-configured destination for ASYNC jobs (§6.3 Strategy 4).

    ``enqueue`` accepts one job per ``(tenant_id, submission_id)``: a request
    it has already accepted returns the ticket of that job (§11.9).  Only the
    sink can tell, because the process that sent the request may be gone.
    """

    dataset_id: str  # where the job materialises its result

    async def enqueue(self, request: JobRequest) -> JobTicket: ...


@runtime_checkable
class JobControl(Protocol):
    """What a sink adds so that its jobs can be followed.

    Every call names the tenant; a job of another tenant is ``None``, as one
    that does not exist.  Grants are the executor's concern, not the sink's.
    """

    def job(self, tenant_id: str, job_id: str) -> JobRecord | None: ...

    def cancel(self, tenant_id: str, job_id: str) -> JobRecord | None:
        """Stop the job if it has not ended; the record it now has."""
        ...

    def result(self, tenant_id: str, job_id: str) -> Cursor | None:
        """The rows of a ``COMPLETE`` job, ``None`` for any other."""
        ...
