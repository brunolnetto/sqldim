# ADR 0026: A turn is traced from its checkpoints

Status: accepted (2026-12-24, issue #226, D61)

## Context

A question in words goes through fifteen nodes. When the answer is wrong or missing, one has to know which part failed: the words were mapped wrongly, the wrong reading was taken, the plan was refused, the query broke, or the text misreports the result. The state of a turn kept only its first error. An agent that timed out left no record in it, and no caller could see the query that ran.

A second question is what the text of an answer may say. The explanation agent is told the columns and the number of rows, never the rows. Nothing stopped it from stating a value all the same.

## Decision

- **Each node belongs to one stage**: grounding, interpretation, construction, execution or answer. The topology states it, so there is no node without one.
- **The trace is read from the checkpoints** that LangGraph writes after every step. They already hold the output of each step and the exception that left it. `turn_trace` runs nothing and writes nothing.
- **A result carries the statement that gave its rows** and the datasets it read. `executed` in a trace is that record. `planned_query` is rebuilt from the plan, so a query that broke can be seen too.
- **The ending uses the words of the interpretation contract.** `FAILED` means that a stage did its work and it broke. `INCONCLUSIVE` means that a step was not carried out, for example because the model could not be reached, so nothing is known about the question. `UNSUPPORTED` means that the question is valid and this build or host cannot run it.
- **A word with no counterpart belongs to grounding**, although candidate generation reports it.
- **An explanation with a number that is not in its facts is sent back.** After the retries, the turn keeps its rows and has no text.
- **`dgm_query` returns the trace beside its data**, in `ToolCallResult.trace`, whatever the ending. It includes the queries that ran only to compare readings (D58).

## Alternatives rejected

- **Write a log in the state.** It would be a second record of the same steps, and a step that raises could not write to it.
- **Use the telemetry spans.** They leave the process, may be sampled or turned off, and hold no output.
- **Put the trace in the error of a failed call.** An aborted run prints that error to the user, and a successful call has none.
- **Ask a language model whether the text is faithful.** It is no deterministic check.

## Consequences

- The checkpointer must keep every step. With `durability="exit"` the trace has only the last one.
- The number check catches invented figures written in digits. It does not catch “forty”, a wrong comparison, or a number that is in the facts and used for something else. The rows shown beside the text remain the answer.
- A result stored before this decision has no recorded statement: `query_text` is `None`.
- The trace holds the user's words and the text of the queries. Treat it like the data.
