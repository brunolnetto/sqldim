# NL pipeline (§11.10)

`sqldim.core.query.dgm.nl.pipeline` implements the graph of
[§11.10](../motivation/dimensional_graph_modelling.md): five agent nodes and
ten deterministic nodes. It is not the heuristic graph behind `--demo`
([ADR 0013](../adr/0013-explicit-demo-mode.md)) and shares no node with it.

**Status.** [`sqldim nl ask --dataset`](cli.md) answers through this graph;
the [capability page](capabilities.md) lists what is missing. A host of your
own builds a `DGMRuntime`; `sqldim.application.nl_host` is the one the command
uses.

```python
from langgraph.types import Command
from sqldim.core.query.dgm.nl.pipeline import build_nl_pipeline, thread_config, turn_result

app = build_nl_pipeline(model=model, checkpointer=saver)   # neither has a default
config = thread_config(runtime, "t-1")                     # runtime: a DGMRuntime

shown = turn_result(await app.ainvoke({"utterance": "..."}, config, context=runtime))
answer = {"action": "select", "option_set_version": shown["option_set_version"],
          "candidate_id": shown["options"][0]["candidate_id"]}
done = turn_result(await app.ainvoke(Command(resume=answer), config, context=runtime))
done.outcome                                               # TurnOutcome
```

`turn_result` gives the options while the turn waits for an answer, and the
`NLInterfaceState` when it is over.

## Components

The table is generated from the tables the graph is assembled from, and
`tests/query/test_nl_pipeline_topology.py` compares nodes and edges with the
graph that the code blocks of §11.10 build when executed.

<!-- BEGIN GENERATED: tests/conformance/nl_pipeline.py -->

| Component | Stage | Kind | Callable | Schema | Needs | Writes | Next | Test |
|---|---|---|---|---|---|---|---|---|
| `entity_resolution` | grounding | agent (`NLAgents.entity`) | `pipeline._nodes.entity_resolution` | `EntityResolutionResult` | `utterance` | `utterance_version`, `entity_result`, `temporal_result`, `compositional`, `options`, `option_page`, `selection_error`, `selected`, `plan`, `budget_decision`, `selection`, `invalid_picks`, `gate_rounds`, `job`, `submission_error`, `final_result`, `explanation`, `follow_up_suggestions`, `error` | `route_after_entities`: resolved → `temporal_classification`; ask → `term_clarification` | `TestRefinement::test_new_text_restarts_at_entity_resolution` |
| `temporal_classification` | interpretation | agent (`NLAgents.temporal`) | `pipeline._nodes.temporal_classification` | `TemporalClassificationResult` | `entity_result` | `temporal_result` | `route_after_time`: stated → `compositional_detection`; ask → `term_clarification` | `TestFailures::test_invalid_agent_output_ends_the_turn` |
| `compositional_detection` | interpretation | agent (`NLAgents.compositional`) | `pipeline._nodes.compositional_detection` | `CompositionalDetectionResult` | `temporal_result` | `compositional` | `candidate_generation` | `TestFailures::test_invalid_agent_output_ends_the_turn` |
| `candidate_ranking` | interpretation | agent (`NLAgents.ranking`) | `pipeline._nodes.candidate_ranking` | `CandidateRankingResult` | `options` | `options` | `confirmation_loop` | `TestConfirmation::test_ranking_reorders_and_versions_the_list` |
| `explanation_rendering` | answer | agent (`NLAgents.explanation`) | `pipeline._nodes.explanation_rendering` | `ExplanationRenderResult` | `utterance` | `explanation`, `follow_up_suggestions` | end of the turn | `TestFailures::test_failed_explanation_keeps_the_result` |
| `term_clarification` | grounding | deterministic | `pipeline._nodes.term_clarification` | `Selection` | `entity_result` | `utterance`, `utterance_version`, `invalid_picks`, `entity_result`, `temporal_result`, `compositional`, `options`, `option_page`, `selection_error`, `selected`, `plan`, `budget_decision` | `route_after_term`: reresolve → `entity_resolution`; invalid → `term_clarification`; give_up → `explanation_rendering` | `TestTerms::test_the_meaning_continues_the_same_question` |
| `candidate_generation` | interpretation | deterministic | `pipeline._nodes.candidate_generation` | `OptionSet` | `entity_result`, `temporal_result`, `compositional` | `options`, `option_page`, `selection`, `selection_error` | `candidate_ranking` | `TestRefinement::test_more_pages_without_resolving_again` |
| `confirmation_loop` | interpretation | deterministic | `pipeline._nodes.confirmation_loop` | `Selection` | `options` | `selection`, `selected`, `selection_error`, `invalid_picks` | `route_after_confirmation`: confirmed → `dag_construction`; revise → `apply_refinement`; invalid → `confirmation_loop`; give_up → `explanation_rendering` | `TestConfirmation::test_stale_version_and_unknown_id_are_rejected` |
| `apply_refinement` | interpretation | deterministic | `pipeline._nodes.apply_refinement` | `NLInterfaceState` | `selection` | `utterance`, `utterance_version`, `entity_result`, `temporal_result`, `compositional`, `options`, `option_page`, `selection_error`, `selected`, `plan`, `budget_decision` | `route_after_revision`: reresolve → `entity_resolution`; regenerate → `candidate_generation` | `TestRefinement::test_new_text_restarts_at_entity_resolution` |
| `dag_construction` | construction | deterministic | `pipeline._nodes.dag_construction` | `PlanRefModel` | `selected` | `plan` | `budget_gate` | `TestConfirmation::test_nothing_runs_before_the_user_picks` |
| `budget_gate` | construction | deterministic | `pipeline._nodes.budget_gate` | `BudgetDecisionModel` | `plan` | `gate_rounds`, `budget_decision` | `route_budget`: execute → `execution`; enqueue → `enqueue_async`; rewrite → `apply_rewrite`; clarify → `clarification`; explain → `explanation_rendering` | `TestDelivery::test_clarify_offers_refinements_and_gates_the_choice` |
| `apply_rewrite` | construction | deterministic | `pipeline._nodes.apply_rewrite` | `PlanRefModel` | `plan`, `budget_decision` | `plan` | `route_after_rewrite`: execute → `execution`; enqueue → `enqueue_async` | `TestRewrite::test_allowed_rewrite_runs_once_without_a_second_gate` |
| `enqueue_async` | execution | deterministic | `pipeline._nodes.enqueue_async` | `JobTicketModel` | `plan`, `budget_decision` | `job`, `submission_error` | `explanation_rendering` | `TestAsync::test_accepted_job_has_a_ticket_and_no_rows` |
| `execution` | execution | deterministic | `pipeline._nodes.execution` | `ResultPayload` | `plan`, `budget_decision` | `final_result` | `explanation_rendering` | `TestDelivery::test_every_row_is_delivered` |
| `clarification` | interpretation | deterministic | `pipeline._nodes.clarification` | `OptionSet` | `plan`, `options` | `options`, `option_page`, `selection`, `selection_error` | `confirmation_loop` | `TestDelivery::test_clarify_offers_refinements_and_gates_the_choice` |

Callables are relative to `sqldim.core.query.dgm.nl`; tests are in `tests/query/test_nl_pipeline.py`.

<!-- END GENERATED -->

"Needs" are the state fields that must be set when the node starts. "Writes"
are the only fields it may change; a node that writes another field, or an
invalid value, stops the graph. Any node may also set `error`.

## Candidates

The recommender takes its questions from a `QuestionSpace`:

| Space | Questions |
|---|---|
| `LatticeQuestionSpace(registry, max_anchors=, max_hops=)` | points of the question lattice (§8.11) over the declared model, lowered to a plan through its mapping |
| `DeclaredQuestionSpace(questions, atoms)` | the questions the host declares |

A filter value comes from the user's words
([ADR 0015](../adr/0015-values-come-from-the-user.md)). The entity agent quotes
the words; code checks that they are in the question and reads the value by the
property's declared type. The comparison comes from the words too
([ADR 0033](../adr/0033-the-words-state-the-comparison.md)): code reads those
beside the value, such as “more than”, and an operator that they do not state is
refused. “To 2024-07-01” is never read as before that day. Both spaces leave out a question that would not apply
a stated value, and each lattice option names its filter:

> Total Order revenue for each Customer region; only where Store city =
> 'Lyon'; through Customer placed Order, Store sold Order

## Unknown terms

A term that the entity agent leaves unresolved is asked, one at a time (D59).
If the agent gave it up without looking any property up, it is told so once first.
`turn_result` then gives `{"type": "term", "term": "churn", "question": ...}`:

```python
await app.ainvoke(Command(resume={"action": "explain", "text": "total revenue"}), ...)
```

The meaning takes the place of the term, so “churn by region” goes on as “total
revenue by region”, and the words of the user are checked as always. To ask
something else, send `{"action": "refine", "text": ...}`. With `use_defaults`
nobody is there to answer, and the turn ends with `NO_CANDIDATES`.

A period without dates is asked in the same way (D67). The type is `missing`, and
`missing` is `["period"]`:

```python
await app.ainvoke(
    Command(resume={"action": "explain",
                    "text": "from 2024-04-01 and before 2024-07-01"}), ...)
```

A period has its dates when its words hold one property between two dates, or at
one. “To 2024-06-30” is not exact for a property that holds an instant, so it is not
accepted there. Neither is “April to June 2024”: a date is written in full.

## Failures

| What happened | Effect |
|---|---|
| An agent's output is still invalid after two retries; no candidates; a missing grant; an unsupported plan; a backend error | `error` is set (`code`, `node`, `message`) and the turn goes to `explanation_rendering`; outcome `FAILED` |
| The job sink refuses an ASYNC plan | `submission_error` is set; outcome `NOT_QUEUED`; nothing runs synchronously |
| An agent times out or its model cannot be reached | `AgentTimeout` / `AgentUnavailable` leaves the graph; the checkpoint stays before the step, and `resume_turn` retries it |
| A model, checkpointer or runtime component is missing | `NotConfigured`, naming it, before anything runs |
| A bug, or an update that breaks a state invariant | the exception leaves the graph |

## Trace

`turn_trace` says what each stage of a turn did. It reads the checkpoints and
runs nothing ([ADR 0026](../adr/0026-a-turn-is-traced-from-its-checkpoints.md)):

```python
trace = await turn_trace(app, runtime, "t-1")   # or: await session.trace()

trace.ending          # how the turn stands
trace.stopped_at      # the stage that stopped it; None if it went through all
trace.executed        # the statement that ran, its datasets and its row count
trace.steps           # node, stage, status, output and error of every step
```

| `ending` | Meaning |
|---|---|
| `ANSWERED`, `EMPTY` | the query ran. If `stopped_at` is `ANSWER`, the result could not be put into words |
| `QUEUED`, `NOT_QUEUED` | the job was accepted, or refused |
| `ASKED` | the turn waits for the user |
| `UNINTERPRETABLE`, `REJECTED`, `UNDERSPECIFIED` | the question itself, in the terms of the [contract](nl-interpretation-contract.md#outcomes) |
| `UNSUPPORTED` | the question is valid, and this build or host cannot run it |
| `OVER_BUDGET` | the gate refused the cost |
| `ABANDONED` | three answers in a row were not valid |
| `FAILED` | a stage did its work and it broke; `error` says how |
| `INCONCLUSIVE` | a step was not carried out, for example because the model could not be reached. Trying again can give another ending |

`planned_query` is the statement of the plan, also when it did not run or broke.
`dgm_query` returns the trace in `ToolCallResult.trace`, with the queries that
ran only to compare readings in `compared`. The trace holds the user's words and
the text of the queries, but no rows. A run with `durability="exit"` keeps only its last step.

An explanation that states a number which is not in its facts is sent back to
the agent, because the agent never sees the rows. After two retries the turn
keeps its rows and has no text. Numbers written as words are not checked.

## Recovery

A checkpoint is written after every step. After a failure or a restart,
continue the thread with a new runtime:

```python
shown_or_state = await resume_turn(app, runtime, "t-1")
```

Only the step that did not finish runs again. A thread that waits for an answer
shows the same options, and a finished turn runs nothing. The rules are in
[ADR 0016](../adr/0016-a-turn-resumes-without-repeating-effects.md).

- **To survive a restart**, use a durable LangGraph checkpointer and
  `SqliteQuestionStore(path)`. Pass `durability="sync"` to `ainvoke`, so that
  each checkpoint is on disk before the next step starts.
- **A job is not submitted twice** if the `JobSink` accepts one job per
  `(tenant_id, submission_id)`. A query that was interrupted does run again.
- **A thread belongs to a tenant.** `thread_config` puts the tenant of the
  runtime in the key, and the nodes refuse any other key. Do not reuse a
  `thread_id` after deleting its checkpoints.
- **After a schema change**, options already shown are refused and the question
  must be asked again.
- **Read a thread with `turn_state(snapshot)`**, not from the raw checkpoint:
  until its first step finishes, a new question sits next to the previous
  answer there.

`tests/query/test_nl_recovery.py` injects a failure before and after the work
of each of the fifteen nodes, and kills a process during a query.

## Background jobs

A question above the budget's `async_threshold` is submitted to a `JobSink`,
and the turn ends as `QUEUED`. The turn never changes after that; ask the
executor how the job stands
([ADR 0017](../adr/0017-async-jobs-are-followed-through-the-sink.md)):

```python
sink, job_id = state.budget_decision.sink, state.job.job_id
executor = runtime.executor

executor.job(sink, job_id).status        # QUEUED, RUNNING, COMPLETE, FAILED, CANCELLED, STALE
executor.cancel_job(sink, job_id)        # the record says how the job ended
executor.job_result(sink, job_id)        # chunks of the exact result; NoJobResult if there is none
```

`DuckDBJobSink` runs the jobs on threads of the host's process:

```python
sink = DuckDBJobSink(connection, dataset_id="results", notify=deliver,
                     max_run=timedelta(minutes=10))
```

`notify` receives the `JobRecord` when a job ends in any way, and delivers it
to `record.callback`. Use one sink per database, and call `close()` before
closing the connection. A cancelled or failed job leaves no rows.

A function comes from the user's words in the same way (D58). “Average” gives
the average or a refusal that names the rule, never another function. The words
that state a function are the `agg_terms` of the registry; a host can add its own
with `register_agg`. An agent that leaves one of them out is asked again, and
after two retries the turn fails.

A word that says how two kinds of records are connected, such as “handled”, is
quoted in the same way in `relations`, with every declared relation it could mean.
An edge type declares the words that state it besides its label:
`EdgeType(..., words=("scan",))`. A verb that is neither the label nor declared does
not rule any route out, so it is asked back if the routes give different answers.
The questions over a route that the words support are listed first.

The words that changed nothing in the query are shown with the options. The list
of words that need no mention is English, so in another language more words are
reported.

## Without a user

The supervisor's `dgm_query` (`nl/supervisor/_tools_query.py`) runs the same
graph with nobody to show the options to. It runs every reading of the question,
if their total cost fits the budget, and answers only if all give the same answer
(§12.2, [the contract](nl-interpretation-contract.md)). `readings` then says what
the others are and how many there are. A question over a route that the words do
not support is not run, and `readings.set_aside` says why
([the rule](nl-interpretation-contract.md#a-relation-needs-words)). If the question
states no function, an additive measure is summed: `assumed` and the explanation
say so. `unused_words` lists the words that changed nothing.

| The turn ends with | `dgm_query` returns |
|---|---|
| rows, or none after the query ran | `SUCCEEDED` |
| an accepted `ASYNC` job | `SUCCEEDED` with `job` and no `rows` |
| gate `REJECT` | `REJECTED`, `BUDGET_REJECTED` |
| gate `CLARIFY` | `REJECTED`, `NEEDS_CLARIFICATION`, with the options in `context` |
| readings that differ, or that could not all be compared | `REJECTED`, `NEEDS_CLARIFICATION`, with `reason`, `about` and the readings as `options` |
| no question that fits the utterance | `INVALID_ARGUMENTS`, with `unresolved`, `cause` and `rule` in `context` |
| a valid question that this build cannot run | `UNSUPPORTED` |
| the call cancelled, or its time over | `CANCELLED` or `TIMEOUT`; the query is interrupted |
| an agent that timed out or could not be reached | `TIMEOUT` or `TOOL_FAILURE`, both retryable |

What was asked back is kept for the user's next message
([ADR 0034](../adr/0034-an-open-question-is-kept-as-data.md)): a host passes
`asked_back` of one turn as `open_question` of the next. If the message only
answers, the same question continues with the user's words, and a reading that is
picked is not read again by a model.

The gate decides on the call's child budget (§12.5). `cost_actual` is what
DuckDB counted: the rows every operator produced (`cpu_ops`) and the rows the
scans read (`io_ops`), the unit of the gate's estimate. It leaves out the
loading of the dataset and, for an interrupted query, the operators that had
not finished. Loading counts against the time limit.

## Limits

- The host behind `sqldim nl ask` has no job sink and no result cache: a question too costly for
  its budget is refused, never queued. Costs are DuckDB's own estimates.
- `STREAM` and `PAGINATE` results are emitted chunk by chunk on LangGraph's
  `custom` stream, and the complete result is also kept in the state, so a
  large result is held in memory and in the checkpoint.
- A `SAMPLE` decision ends in `NOT_IMPLEMENTED`: a `PlanRef` cannot carry a
  sampled plan, and the full query is not run in its place.
- `LatticeQuestionSpace` refuses, with a typed error, what it cannot turn into
  a plan: a time window or pattern, a composed question, a constellation, a
  versioned dimension, an edge with a validity window, two values for one
  property and operator, and a question about a single node type.
- It offers no refinements when the gate answers `CLARIFY`: a further filter
  needs a value the user has not given.
