# Natural-language layer: interpretation audit

This page reports what the natural-language (NL) layer does when a question is
unclear, incomplete or cannot be read (issue #214, AB-13.1). It is a diagnosis:
no behaviour was changed. It describes `main` at `ad8c640`, 24 December 2026.

**No real language model was run.** Runs with Ollama, or with any other real
model, are paused. Every test scripts the model's replies and runs the rest for
real: host, graph, lattice, budget gate, DuckDB. The page therefore shows what
the code does with a reading. It does not show how well a model reads.

The words *reading*, *admissible*, *sufficient*, *material* and the outcomes
(`ambiguous`, `underspecified`, `uninterpretable` and so on) are those of the
[benchmark protocol](dgm-benchmark.md#questions-in-words).

## Closed since

The diagnosis below is kept as it was written. The nine gaps were closed after it
(#216), so the text of those findings no longer describes the code. The tests
they name now show the new behaviour.

| Gap | What happens now |
|---|---|
| **G1a** | The result of `dgm_query` has `readings`: the other options of the page, how many readings there are, and whether the ranking was discarded. |
| **G1b** | Without a user, every reading runs within the budget of the call. Equal answers are an answer. If they differ, or cannot be compared, the call asks: `reason`, `about` and the readings as `options`. No rank picks one. |
| **G2** | The entity agent quotes the words of a function, and code checks them: “average” gives an average or no answer. Without a user, an additive measure with no stated function is summed, and `assumed` says so. The words that changed nothing are listed in `unused_words`, and shown to a user with the options. |
| **G3** | A function that the measure does not admit is refused with its rule. No other function answers in its place. |
| **G4** | A filter value that the user did not write is listed in `unstated_values`. The reply names it, and shows the text that was asked. The query still runs. |
| **G5** | A refusal has a `cause` (`UNINTERPRETABLE`, `REJECTED`, `UNDERSPECIFIED`, `UNSUPPORTED`) and the `rule` when it is known. The code is still `NO_CANDIDATES`. |
| **G6** | The options of a clarification are shown to the planner, and to the user unless the question is answered. |
| **G7** | With a user, the turn waits for the meaning of an unknown term, one at a time. The meaning takes the place of the term, and the rest of the question is kept. Without a user, the call still ends with the terms. |
| **G8** | When routes were left out, the last page and `dgm_query` say that others may exist. |

The [interpretation contract](nl-interpretation-contract.md) says what each had to
do, and which parts of it are still partial.

## Decision

**Reuse the architecture, adapt the existing contracts, and fill eight point
gaps. No rewrite, and no second graph.** #216 is needed.

- With a user present (`sqldim nl ask --dataset`), nothing runs until the user
  picks an option. Every option drawn from the lattice is a valid query. This
  part can be kept as it is.
- Without a user (`dgm_query` and the supervisor), the first option is run and
  reported as a success, even when the next one gives a different answer. This
  does not meet the policy of #213.
- In both cases, nothing checks that the whole question was used.

The rest of the page gives the evidence.

| Question | Where |
|---|---|
| What happens to a question, step by step? | [Paths](#paths) |
| Were the suspected risks real? | [Suspected risks](#suspected-risks) |
| What else was found? | [Other findings](#other-findings) |
| Which requirement is met by what? | [Requirements](#requirements) |
| Which types can be reused? | [Types](#types) |
| What should change, at what cost? | [Backlog](#backlog) |
| What could not be checked? | [Not verifiable](#not-verifiable) |

File names are relative to `sqldim/core/query/dgm/`, unless they start with
`sqldim/` or `tests/`. A test written `Class::name` without a file is in
`tests/dgm_ab/test_nl_audit.py`.

## Paths

There are two graphs, and they share no node. The production graph is
`nl/pipeline/`. The demo graph is `nl/_graph.py:build_nl_graph` with
`nl/_node_impls.py`; it is built only with `demo=True` (`--demo`, D47) and
raises `NLPipelineUnavailable` otherwise.

### Production, with a user

`sqldim nl ask --dataset`, through `sqldim/cli/nl_session.py:converse` and
`sqldim/application/nl_host.py:open_session`.

```mermaid
flowchart TD
    Q[question] --> E[entity_resolution<br/>temporal_classification<br/>compositional_detection]
    E -->|agent output still invalid after 2 retries| F
    E --> G[candidate_generation]
    G -->|a term is unresolved, nothing resolved,<br/>or no question fits: NO_CANDIDATES| F
    G -->|time pattern or composed question: UNSUPPORTED| F
    G --> R[candidate_ranking]
    R -->|not a permutation: the order of the code is kept,<br/>and nothing says so| C
    R --> C{confirmation_loop<br/>wait for the user}
    C -->|new text| E
    C -->|more| G
    C -->|3 invalid answers: ABANDONED| X
    C -->|an option is picked| B[dag_construction<br/>budget_gate]
    B -->|too expensive: REJECTED| X
    B -->|CLARIFY: options about cost| C
    B -->|ASYNC, if the host has a job sink| J[enqueue_async] --> X
    B --> D[execution]
    D -->|backend error, missing grant| F
    D --> X[explanation_rendering]
    F[typed error in the state: FAILED] --> X
    E -.->|model unreachable or too slow| L[an exception leaves the graph,<br/>and the step can be resumed]
```

The local host has no job sink and offers no refinements, so `ASYNC` and
`CLARIFY` do not occur there: a question that costs too much is refused
(`TestQuestionsBack::test_a_question_too_expensive_is_refused_without_options`).

### Production, without a user

The supervisor's `dgm_query`, `nl/supervisor/_tools_query.py`.

```mermaid
flowchart TD
    U[user's question and history] --> P[planner: a language model<br/>writes the text of each step]
    P --> V{validate_plan: tools, arguments, grants, budget}
    V -->|invalid| P
    V --> T[dgm_query: the production graph,<br/>asked with the planner's text]
    T -->|options are shown| K[_take_first: the first option is picked]
    K -->|rows, or a job accepted| S[SUCCEEDED<br/>other options of the page named in the explanation]
    K -->|CLARIFY, or too expensive| N[REJECTED<br/>for CLARIFY, options in the error context]
    N -->|at most 2 replans| P
    N -->|no replan left| A[ABORTED]
    T -.->|model unreachable, or time over: one retry| T
    T -->|NO_CANDIDATES| I[FAILED, INVALID_ARGUMENTS]
    T -->|UNSUPPORTED| W[FAILED, UNSUPPORTED]
    S --> O[COMPLETE or PARTIAL]
    I --> O2[FAILED or PARTIAL, not replanned]
    W --> O2
```

### Demo

`sqldim nl ask --demo`, `nl showtime` and `nl evals`. It is not a production
capability.

```mermaid
flowchart TD
    Q[question] --> E{model given?}
    E -->|yes| A[agents]
    E -->|no| Z[the agent nodes do nothing]
    A -->|an agent fails| X
    A --> G[candidate_generation]
    Z --> G
    G -->|no table resolved: every table| C[one text per table:<br/>SELECT from table]
    G -->|tables resolved| C
    C --> Y[confirmation_loop: confirms option 0]
    Y -->|with a model| M[a model writes the SQL,<br/>and the confirmed option is not read]
    Y -->|without a model| K[keywords and defaults make the SQL]
    M -->|it fails, or writes no SELECT| X
    M --> B[budget gate, on a cost made from the length of the SQL]
    K --> B
    K -->|no table, or no numeric column| X
    B -->|CLARIFY, REJECT| X[typed error, marked demo]
    B --> D[result, marked demo]
```

## Suspected risks

The issue lists six risks seen before the production graph existed. They
describe the demo well. Production differs on each of them.

| Suspected | Demo | Production |
|---|---|---|
| **1. With nothing resolved, all tables are used** | **Confirmed.** `nl/_node_impls.py:_candidate_generation_node` takes every table, also when the agent reported an unresolved term. A question about the weather is answered. `TestDemo::test_nothing_resolved_means_every_table`, `TestDemo::test_an_unresolved_term_is_dropped` | **Refuted.** `runtime/_recommender.py:_grounding` and `top_k_candidates` refuse, and no statement runs. One unresolved term stops the whole question. `TestGrounding::test_nothing_resolved_proposes_nothing`, `TestGrounding::test_one_unresolved_term_stops_the_question` |
| **2. Candidates are generic `SELECT … FROM table` texts** | **Confirmed.** Same function. A question about customers is answered from the first table in the alphabet. `TestDemo::test_the_first_table_answers_a_question_about_another` | **Refuted.** `runtime/_lattice_space.py:LatticeQuestionSpace` proposes members of `Q_valid`, with measure, keys, filter and route in words. `TestGrounding::test_a_candidate_is_a_question_of_the_model` |
| **3. `band_coverage` and `cost_estimate` pass for proof of validity** | **Confirmed as meaningless, corrected as a risk.** The bands are always `["B1"]` and the cost is the number of columns. Nothing reads them as proof. `TestDemo::test_bands_and_cost_are_made_up` | **Corrected.** Both are computed from the plan. The cost feeds the gate; it would also order options of equal rank, but both question spaces give every option its own rank. No decision reads the bands. Neither says anything about intent: two readings with different answers have the same values. `TestGrounding::test_bands_and_cost_do_not_tell_readings_apart` |
| **4. The first candidate is confirmed automatically** | **Confirmed, and worse with a model.** `_confirmation_loop_node` always picks option 0. With a model, another agent then writes the SQL without reading the option. `TestDemo::test_the_first_table_answers_a_question_about_another`, `TestDemo::test_with_a_model_the_confirmed_candidate_is_not_what_runs` | **Refuted with a user, confirmed without one.** Interactively nothing runs before a pick (`tests/query/test_nl_pipeline.py::TestConfirmation::test_nothing_runs_before_the_user_picks`, `TestSeveralReadings::test_the_user_is_asked_in_every_case`). `dgm_query` takes the first (`_tools_query.py:_compared`), as §12.2 declares: `TestSeveralReadings::test_different_answers_are_asked_back` |
| **5. Clarification is generic and names no missing parameter** | **Confirmed.** `_clarification_node` lists the gate's options about cost, or says only “the question needs clarification”. `TestDemo::test_the_clarification_names_nothing` | **Corrected.** `CLARIFY` concerns cost only, and its options are concrete. An unresolved term is named, but ends the turn. No contract names a missing parameter. `tests/query/test_nl_pipeline.py::TestDelivery::test_clarify_offers_refinements_and_gates_the_choice`, `TestQuestionsBack::test_an_unresolved_term_is_asked_and_the_question_goes_on` |
| **6. The demo graph passes for production** | **Refuted.** It is never chosen by the code, and its results are marked. `tests/query/test_nl_fail_closed.py::TestNotBuiltOutsideDemo::test_no_selection_no_graph`, `tests/query/test_nl_fail_closed.py::TestDemoStates::test_every_state_is_marked_demo` | **Refuted.** `sqldim nl ask --dataset` and `dgm_query` run the production graph; without a model they are unavailable. `tests/cli/test_ask_command.py::TestFailClosedWithoutDemo::test_cli_without_demo_never_runs_the_demo`, `tests/supervisor/test_query_tool.py::TestRegistration::test_without_a_model_it_stays_unavailable` |

The demo also fills in numbers that the question lacks: “rolling” becomes 30
days, and “top” becomes 10 rows
(`TestDemo::test_missing_numbers_are_filled_in_silence`). The production graph
has no such defaults.

## Other findings

These are not in the issue. All of them concern production. The most serious
come first. The test model has customers who *placed* sales and customers who
*paid for* sales, so “revenue by region” has two readings with different
answers.

### 1. A question with several answers is a success

`dgm_query` runs the first option and returns `SUCCEEDED`. Its readings give
“North 20, South 100” or “North 120”, and only one of them is run
(`TestSeveralReadings::test_different_answers_are_asked_back`).

- The other options are named, but only as text inside `explanation`.
  `NLTurnResult` has no field for them, so no later step can act on them.
- Only the options of the first page are named. Here there are eight; five are
  on the page and three are never mentioned
  (`TestSeveralReadings::test_the_readings_after_the_first_page_count_too`).
- If the two readings give the same answer, the output is worded the same. It
  never says whether the ambiguity is material
  (`TestSeveralReadings::test_equal_answers_are_an_answer`).
- The order comes from the ranking agent. Its confidence is discarded: a
  confidence of 0 for every option changes nothing
  (`TestSeveralReadings::test_a_rank_selects_nothing`). If its reply is
  not a permutation, the order of the code is used without notice, and that
  order puts the total first: “average revenue” is answered with a sum
  (`TestSeveralReadings::test_a_rank_selects_nothing`).

This is what §12.2 of the specification declares, so the code is not at fault.
The specification and the policy of #213 (a rank never authorises an execution)
disagree. #215 has to settle it.

### 2. Words can be ignored without notice

The agent must list the terms it cannot resolve, but no code checks that it
did. “Average revenue by region in 2024, top 1 only” is answered with the total
of all years for all regions. `unresolved` is empty
(`TestWords::test_words_that_no_agent_reports_are_disclosed`).

The contract also has no place for some words.
`nl/pipeline/_schemas.py:EntityResolutionResult` holds properties and values,
but no aggregate function, no order and no limit. “Average” can act only through
the ranking agent. For the same reason, a question about one measure such as
revenue always has four options or more: total, average, lowest and highest.

What limits the damage: the option taken is described by code, with its function
and “no filter”. A user who reads the description can notice. The text of the
explanation agent is free, and it is not compared with the query. In the same
test it claims “Average for 2024.”

Related, and less serious:

- a word in `node_aliases` need not occur in the question
  (`TestWords::test_a_term_that_is_not_in_the_question_is_accepted`);
- the comparison of a value is the agent's word: “outside North” is accepted as
  `= 'North'` (`TestWords::test_the_comparison_is_the_agents_word`). ADR 0015
  accepts this risk, because the user sees the filter. Without a user, nobody
  does.

### 3. An invalid reading is replaced by valid ones

A unit price cannot be summed. “Total unit price by region” is answered by
`dgm_query` with the *lowest* unit price. Neither the result nor the options
shown to a user say that a sum was asked for and is invalid
(`TestWords::test_an_invalid_reading_is_refused`,
`TestWords::test_the_user_is_told_that_a_reading_was_invalid`). The protocol
expects `rejected`, with the rule. The cause is
`runtime/_lattice_space.py:_measure_fns`, which drops the functions that Σ
forbids and keeps no reason.

### 4. The planner can state a value for the user

ADR 0015 says that a value comes from the user's words. The check is
`runtime/_values.py:read_value`, and it looks in the text the graph was given.
Under the supervisor that text is written by the planner. If the planner turns
“my customers” into “my North customers”, the filter passes and the run is
`COMPLETE`. The reply shows the filter, but not that the text was changed
(`TestSupervisor::test_a_value_the_planner_added_is_disclosed`).

A planner has a good reason to rewrite: “and for South?” needs the previous
question. So rewriting cannot simply be forbidden.

### 5. Five causes, one code

`NO_CANDIDATES` covers a term with no meaning, a question about one node type,
two values for one property, a question that breaks a rule of Σ, and one that
the runtime cannot lower. `dgm_query` reports all five as `INVALID_ARGUMENTS`
(`TestQuestionsBack::test_the_cause_of_a_refusal_is_stated`). The protocol
separates them as `uninterpretable`, `rejected` and `unsupported`. Only the text
of the message tells them apart. No code can say `ambiguous` or
`underspecified`
(`tests/dgm_ab/test_runtime_probes.py::TestOutsideSupport::test_a_turn_cannot_end_as_ambiguous_or_underspecified`).

One name can mislead: `TurnOutcome.REJECTED` means *too expensive*. It is not
the `rejected` of the protocol.

### 6. The options of a clarification are lost in the supervisor

§12.2 says that the options of a `CLARIFY` “are kept in the result for the final
response”. The call does return them. But the planner is only told to “pick one
of the options”, without the options
(`nl/supervisor/_planner.py:_render_previous`), and a new plan discards the
rejected result. If the planner then gives up, the user
reads “Outcome: FAILED” and nothing else
(`TestSupervisor::test_the_options_of_a_clarification_are_shown`). The one case
in which they reach the user is an aborted run, as raw data in the diagnostic
(`TestSupervisor::test_an_aborted_run_still_holds_the_options`).

The local host never clarifies, so today this needs a host with refinements.

### 7. A question back cannot be answered

An unresolved term ends the turn as `FAILED`. The message says that the term is
“asked back”, but nothing waits for an answer. The next question starts from
its own text alone, so the user must repeat everything
(`TestQuestionsBack::test_an_unresolved_term_is_asked_and_the_question_goes_on`). In the command,
the process has ended.

An open grain or measure is not asked about at all: “how are customers doing
with their sales” is offered counts only, with no grouping and no comment
(`TestSeveralReadings::test_an_open_grain_or_measure_is_not_asked_about`).

### 8. Limits that are not stated

- At most eight routes between the node types are offered (`MAX_JOINS`). With
  nine, the ninth is missing, and the user is told “There are no more options
  for this question.”
  (`TestSeveralReadings::test_a_reading_that_is_not_listed_is_not_compared`).
- A value that the data does not hold gives a NULL sum, without a remark
  (`TestWords::test_a_value_the_data_lacks_is_not_reported`). By the protocol
  this is a correct answer, and ADR 0015 accepts it. It is listed because a
  misspelt value looks the same. It is not a gap.

### What held up

The audit also looked for failures it did not find.

- A stated value is never dropped once the agent reports it, and a value that is
  not in the question is refused
  (`tests/query/test_lattice_space.py::TestThroughThePipeline::test_a_value_the_user_did_not_state_fails`).
- A time pattern or a composed question is refused, not simplified, whatever
  the confidence (`TestWords::test_a_time_pattern_is_refused_at_any_confidence`).
- No approximation is made: the default budget allows no substitution
  (`TestWords::test_the_default_budget_allows_no_substitution`).
- Two routes with the same plan are one option
  (`TestSeveralReadings::test_two_routes_with_one_plan_are_one_reading`).
- A stale or unknown pick is refused
  (`tests/query/test_nl_pipeline.py::TestConfirmation::test_stale_version_and_unknown_id_are_rejected`).

## Requirements

| Class | Meaning |
|---|---|
| **reusable** | production does it, and a test shows it |
| **partial** | production does it within the limit stated |
| **absent** | production does not do it; a type with that name does not count |
| **demo-only** | only the demo graph does it |
| **not verifiable** | it cannot be shown without a real model |

| Requirement | Implementation | Evidence | Class |
|---|---|---|---|
| Names outside the model are refused | `nl/pipeline/_agents.py:_declared_entities` | `tests/query/test_nl_pipeline.py::TestFailures::test_invalid_agent_output_ends_the_turn` | reusable |
| The right name is chosen for a word | the entity agent | none possible with a scripted model | not verifiable |
| A candidate is a valid query | `runtime/_lattice_space.py:LatticeQuestionSpace` | `TestGrounding::test_a_candidate_is_a_question_of_the_model` | reusable |
| A candidate points to the words behind it | `ValueMention.words` for values; `node_aliases`, unchecked; nothing for properties | `TestWords::test_a_term_that_is_not_in_the_question_is_accepted` | partial |
| Every word of the question is accounted for | none | `TestWords::test_words_that_no_agent_reports_are_disclosed` | absent |
| Rank is kept apart from validity | the agent only reorders valid options | `tests/query/test_nl_pipeline.py::TestConfirmation::test_ranking_cannot_add_or_drop_a_candidate` | reusable |
| Rank is kept apart from intent | the user picks; `dgm_query` picks the first | `TestSeveralReadings::test_different_answers_are_asked_back` | partial: only with a user |
| Rank is kept apart from sufficiency | whole grounding or nothing, `_lattice_space.py:_request` | `tests/query/test_lattice_space.py::TestQuestions::test_every_question_uses_the_whole_grounding` | reusable |
| No candidate: nothing runs | `runtime/_recommender.py:top_k_candidates` | `TestGrounding::test_nothing_resolved_proposes_nothing` | reusable |
| Several candidates, with a user | `nl/pipeline/_nodes.py:confirmation_loop` | `TestSeveralReadings::test_the_user_is_asked_in_every_case` | reusable |
| Several candidates, without a user | `nl/supervisor/_tools_query.py:_compared` | `TestSeveralReadings::test_the_readings_after_the_first_page_count_too` | partial: disclosed in text, first page only |
| Ambiguity is detected | several options may exist; nothing names the kind or the difference | `TestSeveralReadings::test_an_open_grain_or_measure_is_not_asked_about` | absent |
| Material and immaterial ambiguity are told apart | none; only equal plans are merged | `TestSeveralReadings::test_equal_answers_are_an_answer` | absent |
| A missing parameter is named | `Neighbour.needs`, only in `dgm_explore_from` | `tests/supervisor/test_explore_tool.py::TestSuggestions::test_no_value_is_supplied_for_a_new_filter` | partial: not for a question |
| Defaults are authorised and disclosed | budget substitutions only; “no filter” is stated | `TestWords::test_the_default_budget_allows_no_substitution` | partial: no defaults for a parameter |
| Numbers that are missing are filled in | the demo's keyword rules | `TestDemo::test_missing_numbers_are_filled_in_silence` | demo-only, and not wanted |
| `rejected` names the rule | the message text, if no other reading is left | `TestWords::test_an_invalid_reading_is_refused` | partial |
| `unsupported` is stated | code `UNSUPPORTED` for time and composition; `NO_CANDIDATES` for the rest | `TestQuestionsBack::test_the_cause_of_a_refusal_is_stated` | partial |
| `ambiguous`, `underspecified` | no outcome | `tests/dgm_ab/test_runtime_probes.py::TestOutsideSupport::test_a_turn_cannot_end_as_ambiguous_or_underspecified` | absent |
| `uninterpretable` names the terms | `EntityResolutionResult.unresolved` | `TestGrounding::test_one_unresolved_term_stops_the_question` | partial: only if the agent lists them |
| Clarification of cost | `nl/pipeline/_nodes.py:clarification` | `tests/query/test_nl_pipeline.py::TestDelivery::test_clarify_offers_refinements_and_gates_the_choice` | reusable; not offered by the local host |
| Clarification of meaning | new text replaces the whole question | `tests/query/test_nl_pipeline.py::TestRefinement::test_new_text_restarts_at_entity_resolution` | partial |
| The conversation is context | the supervisor's planner sees the history; the graph sees one text | `TestQuestionsBack::test_an_unresolved_term_is_asked_and_the_question_goes_on` | partial |
| A value comes from the user | `runtime/_values.py:read_value` | `TestSupervisor::test_a_value_the_planner_added_is_disclosed` | partial: not under the supervisor |
| Supervisor errors are typed | `nl/supervisor/_types.py:ToolErrorKind` | `tests/supervisor/test_query_tool.py::TestRefusals::test_a_term_that_is_not_grounded` | reusable |
| The supervisor hands on a clarification | the context of the error | `TestSupervisor::test_the_options_of_a_clarification_are_shown` | partial |
| A question is checked against the model before it is asked | `dgm_map_analytical_space` with an utterance (§12.8) | `tests/supervisor/test_analytical_space.py::TestFailClosed::test_utterance_is_not_implemented_and_opens_nothing` | absent |
| The explanation agrees with the query | the option taken is described by code; the agent's text is free | `TestWords::test_words_that_no_agent_reports_are_disclosed` | partial |
| Good order, good explanations | the ranking and explanation agents | none possible with a scripted model | not verifiable |

## Types

What exists to represent each concept, and whether production uses it.

| Concept | Existing type | State |
|---|---|---|
| Candidate reading | `nl/pipeline/_schemas.py:QueryCandidate`, with the skeleton and parameters in `point`; `OptionSet` | reusable |
| Its origin | `ValueMention.words`; `utterance_version` ties every result to one text | partial: nothing for a property or a function |
| Semantic validity | membership in the lattice, `QuestionLattice.contains` | reusable; the reason for a refusal is only text (`NoCandidates`) |
| Validity of a host's own questions | `runtime/_recommender.py:DeclaredQuestionSpace` | not checked against the model; the host vouches for them |
| Admissibility for the intent | `Selection`, the user's pick | reusable; there is nothing in its place without a user |
| Rank and confidence | `CandidateRankingResult.confidence`, `SupervisorPlan.confidence` | not evidence; the first is discarded, and no decision reads the second |
| Sufficiency for execution | `runtime/_lattice_space.py:_request`, `_refuse_intents`, `lower_skeleton` | reusable as a check; it has no result type |
| Parameters | `point["parameters"]`, slots such as `Customer.region =` (D53) | reusable |
| Open parameters | `runtime/_recommender.py:Neighbour.needs` | reusable type, not used for questions |
| Evidence | `ValueMention`, `GroundedValue` | partial: values only |
| Assumptions and defaults | `QueryCandidate.warning`, for a substitution | absent for anything else |
| Ambiguity | `nl/_types.py:AmbiguityKind`, `PathResolutionResult` | **unused**: exported and tested as types, read by no code |
| Materiality | none; `question_key` recognises equal plans, not equal answers | absent |
| Need for clarification | `ClarifyDecision` for cost; `EntityResolutionResult.unresolved` for terms | partial |
| Resolution of a clarification | `Selection` (`select`, `refine`, `more`) with the version of the list | reusable |
| Outcome | `TurnOutcome`, `TurnError.code`, `ToolErrorKind` | partial: see finding 5 |

## Recommendation

**Reuse without change:** the graph and its recovery, the lattice space, the
versioned options and the pick, the reading of values, the gate, the typed
errors of the tools.

**Adapt:** four existing contracts are too narrow. `EntityResolutionResult`
lacks the function and the words that were not used. `NLTurnResult` lacks the
other readings. `NoCandidates` lacks a cause. The planner's step lacks the link
to the user's words.

**Fill:** the comparison of answers, and a question back that waits.

**Leave alone:** the demo graph. Its faults are real, but it is marked, it is
never chosen by the code, and ADR 0013 plans its removal.

Order matters. As long as “average” has no place in the contract, every question
about a measure has at least four readings with different answers. A policy that
asks whenever answers differ would then ask nearly always. So G2 comes before
the second half of G1.

## Backlog

Only gaps shown above. O, M and P are the optimistic, most likely and
pessimistic estimates, in working days of one developer who knows the
repository, with tests and review. E is (O + 4M + P) / 6. “After #215” means that
the change needs a decision of that contract first.

| Gap | Smallest change | O | M | P | E | Risk | When |
|---|---|---|---|---|---|---|---|
| **G1a** Other readings are only text (1) | a field in `NLTurnResult` with the other readings and how many there are; say when a ranking was discarded | 1 | 2 | 4 | 2.2 | low: the output schema changes, additively | now |
| **G1b** Different answers are a success (1) | a policy for `dgm_query`: compare the sufficient readings within the budget, and return `NEEDS_CLARIFICATION` when they differ | 3 | 5 | 10 | 5.5 | high: more queries per question, fewer questions answered, and §12.2 must change | after #215 and G2 |
| **G2** Words are ignored (2) | a mention of the aggregate function, checked against the words like a value; the words that nothing used are reported by code | 3 | 5 | 9 | 5.3 | high: false alarms on harmless words; the prompt can be judged only with a real model | after #215 |
| **G3** An invalid reading is replaced (3) | with the function known, refuse it and name the rule | 1 | 2 | 4 | 2.2 | low | after G2 |
| **G4** The planner adds a value (4) | look for the value in the user's question and history too, and disclose it when it is only in the plan; show the text that was asked | 1 | 2 | 4 | 2.2 | medium: a rewrite in other words may be flagged for no reason | now |
| **G5** One code for five causes (5) | a cause in `NoCandidates`, mapped to the outcomes of the protocol | 2 | 3 | 6 | 3.3 | medium: hosts may test for `NO_CANDIDATES`, so keep the code and add the cause | after #215 |
| **G6** Options of a clarification are lost (6) | show them to the planner and in the reply | 0.5 | 1 | 2 | 1.1 | low; §12.2 already asks for it | now |
| **G7** A question back ends the turn (7) | wait for the meaning of the term or for the open parameter, as for a pick; keep the rest of the question | 2 | 4 | 7 | 4.2 | medium: a new wait in the graph, so recovery must be tested again | after #215 |
| **G8** The limit of routes is not stated (8) | say that more routes exist | 0.5 | 1 | 2 | 1.1 | low | now |

Together that is about 27 days, of which 6.5 do not depend on #215.

## Not verifiable

- Whether a real model lists the words it cannot place, picks the right property
  and comparison, or orders “average” first. Findings 1 to 4 show that the code
  does not notice when it fails to. They do not show how often it fails.
- Whether a real planner keeps the user's words.
- Whether the free text of an explanation is faithful.
- How often real questions are ambiguous, and how often that is material. The
  reference model (#202) and the corpus (#206) do not exist yet.
- How a host with its own question space or a job sink behaves in use. The only
  production host in the repository is the local one.

These need the first recorded run with a real model (#212). It is paused, and
nothing on this page replaces it.

## Closing

The audit is complete within the limits above. The layer needs changes, but not
a new design: production already keeps invalid queries out and asks the user
first. What it lacks is the ability to say that a question was read only in
part, that it has several answers, or why it has none. Those are the eight gaps
above. #215 should decide the policy for G1b, G2, G5 and G7. G1a, G4, G6 and G8
can be fixed without waiting for it.
