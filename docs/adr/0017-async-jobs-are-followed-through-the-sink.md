# ADR 0017 — ASYNC jobs are followed through the sink that holds them

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #224
- **Spec sections:** §6.3 Strategy 4, §11.9, §12.10, §10.4 (D51)

## Context

The specification defines how an `ASYNC` plan is submitted and what is acknowledged. It does not define how a caller learns how the job stands, stops it, or reads its result, nor who may do so. No sink that runs a job existed.

## Options

1. **The sink holds the state of its jobs; the executor asks it, after checking grants.**
2. The NL turn's checkpoint holds the status and is updated when the job ends.
3. The caller is told only through the callback.

## Decision

Option 1.

- A job is `QUEUED`, `RUNNING`, `COMPLETE`, `FAILED`, `CANCELLED` or `STALE`. `COMPLETE` means that the whole result is in the sink: the result and the status are committed together. A job becomes `STALE` once `ttl` has passed since it completed, and its result is removed.
- `PlanExecutor.job`, `cancel_job` and `job_result` name the sink and the job. A job of another tenant is refused as one that does not exist. Grants are checked at every call:

| Call | Grants |
|---|---|
| `job` | `READ` on the datasets the job reads |
| `cancel_job` | the same, and `WRITE` on the sink's dataset |
| `job_result` | the same as `job`, and `READ` on the sink's dataset |

- Reading the result of a job that has none is an error that carries the status, never an empty result.
- Cancelling a job that has already ended changes nothing. The record returned says how it ended.
- The callback is called for every ending, not only for success, at least once.
- A job that was running when its process died is `FAILED`. A queued one starts with the next process.
- An existing job answers a repeated question (§11.9) only if it can still give a result, so not after it failed, was cancelled or became stale.

`DuckDBJobSink` implements this in one process, over one database. The host supplies the function that delivers the callback, and a time limit for each job.

## Rationale

- Option 2 leaves two copies of the status, and the copy in the checkpoint would claim something the turn cannot know.
- With option 3, a lost callback leaves the caller with no way to ask.

## Consequences

- The turn's outcome stays `QUEUED`. It says what the turn did, not how the job stands.
- Any principal of the tenant with the grants can follow or cancel a job, not only the one who submitted it.
- Grants are checked when the job is submitted and when its result is read, not when it starts.
- The job reads the data as it is when it runs, which may be later than the submission.
- A sink that offers no status can still accept jobs. Asking it for one is `UNSUPPORTED`.
- `sqldim nl ask` still has no sink: its process ends with the answer.
