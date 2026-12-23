# ADR 0016 — A turn resumes without repeating its effects

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #223
- **Spec sections:** §11.9, §11.10, §12.10, §10.4 (D50)

## Context

The §11.10 graph writes a checkpoint after each step. A step that fails, or whose process dies, is run again on resume. Injecting a failure at every node showed four cases the specification did not settle:

- A failure between the acceptance of an `ASYNC` job and the next checkpoint submitted the job twice. The `result_key` does not prevent it: a key with an unversioned dependency never returns an existing job (D41), and the executor's memory of its tickets is lost with the process.
- A resumed process could not find the question behind a `question_key`, because the only `QuestionStore` was in memory.
- Options shown under one schema version were accepted after the schema had changed, and were given a key of the new version.
- The NL graph accepted any `thread_id`, so a checkpoint could be continued by another tenant.

## Options for the duplicated job

1. **An identifier per submission, checked by the sink.** The step derives it from the checkpointed state, so a repetition sends the same one.
2. Reuse the job of an unversioned `result_key`.
3. Write an intent before submitting, and stop for the user if a resume finds it.

## Decision

Option 1.

- `JobRequest` carries a `submission_id`, a hash of the thread, the utterance version, the gate round and the plan. A sink accepts one job per `(tenant_id, submission_id)` and returns the ticket it already issued.
- `SqliteQuestionStore` keeps questions in a file. A host whose turns must survive a restart needs a durable question store and a durable checkpointer.
- An `OptionSet` records the schema version it was drawn from. A selection under another version ends the turn with a typed error.
- The checkpoint key of a thread holds its tenant, as §12.10 requires. The nodes refuse a key of another tenant or of another kind. The key is a JSON list, because `tenant:thread` gives `a:b` + `c` and `a` + `b:c` the same key.

## Rationale

- D41 is about two questions asked at different times over data that may have changed. A repeated step is one request, so returning its job reuses nothing stale. Option 2 would weaken D41.
- Only the sink can tell whether it accepted a job, because the process that sent it may be gone. Option 3 cannot tell either, and asks the user about something they cannot know.

## Consequences

- A sink that ignores `submission_id` can still run a job twice.
- Every other step has no effect outside the state, so repeating it is safe. A query interrupted by a failure runs again.
- A `thread_id` must not be reused after its checkpoints are deleted: the same question could then return the old job.
- A thread belongs to a tenant, not to a principal: any principal of the tenant who knows the `thread_id` can read its checkpoint. Grants are checked again before anything runs.
- The gate's decision is part of the checkpoint. A turn resumed after the gate runs under that decision, even if the budget has changed.
