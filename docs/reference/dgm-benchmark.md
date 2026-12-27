# DGM Analytical Benchmark: protocol

The DGM Analytical Benchmark (DGM-AB) measures how far a runtime answers
analytical questions as the DGM specification
(`docs/motivation/dimensional_graph_modelling.md`) defines them. This page is
its protocol (issue #201, epic #200): what is evaluated, on what evidence, and
how a run is recorded and read.

**The SEM and DIS tracks have been measured**, on the small hand-written shop of the
[data contract](dgm-benchmark-data.md): see the [results](dgm-benchmark-results.md).
The cases of NL are written and have not been run: that needs a language model. The
realistic dataset (#204) does not exist yet. This page contains no result.

It is not the performance suite of
[`architecture/benchmark-suite.md`](../architecture/benchmark-suite.md), which
measures time and memory. It also does not replace the
[conformance suite](dgm-conformance.md): that one checks single rules on tiny
fixtures, while DGM-AB asks questions over one realistic model. Conformance
cases are used here only as evidence that the runtime supports a capability.

Everything on this page that is a table with a *generated* marker comes from
`tests/dgm_ab/`. Regenerate it with
`PYTHONPATH=. python -m tests.dgm_ab.page --write`; a test fails when it is
stale.

| Question | Where |
|---|---|
| Is a capability evaluated, and why or why not? | [Capability matrix](#capability-matrix) |
| How is an outcome recorded? | [Outcomes](#outcomes) and [Verdicts](#verdicts) |
| Which cases must the corpus hold? | [Corpus size](#corpus-size) and [Cases to write](#cases-to-write) |
| What is a question with several readings? | [Questions in words](#questions-in-words) |
| What makes a run repeatable? | [Running and reporting](#running-and-reporting) |

## Tracks

There are three tracks. Each has its own cases, runs and reports. A report
covers one track, and no number combines two.

| Track | Asks | Entry point | State |
|---|---|---|---|
| **SEM**, semantic execution | Is the answer to a formal query the one the specification defines? | `DGMPlanner(model=…).plan_query(q)` for `SQL_DUCKDB`, run on DuckDB; `dgm_validate_invariant` for the invariants | open |
| **DIS**, discovery and recommendation | Are the questions offered over a model exactly those it admits? | the contract tools of §12.3 and `LatticeQuestionSpace` | open |
| **NL**, natural language and agents | Is a question in words answered, asked back or declined as its readings require? | the §11.10 graph (`build_nl_pipeline`) and the supervisor | **closed** |

The NL track is closed because the pipeline has only been run with scripted
agents. It opens with the first recorded run with a real language model (#212).
Until then its rows and counts are a plan. Demo mode (`--demo`, D47) never opens
it: a report cannot contain a demo result.

A failure in one track is not explained by another. For example, a question
that is read correctly and then answered wrongly is a failure of the NL case,
even if the same query fails in SEM.

## What is evaluated

### Status of a capability

| Status | Meaning | What the row must cite |
|---|---|---|
| **supported** | The runtime does what the cited sections ask, for every need of the row | evidence of support |
| **partial** | It does so within a stated limit | evidence of support, and evidence of what happens outside the limit |
| **unsupported** | The specification asks for it and the runtime does not do it | evidence of what the runtime does instead |
| **out of scope** | DGM-AB does not ask, for the reason given | nothing |

Evidence is one of three things, and a test checks that each exists and says
what the row claims:

- conformance cases that pass on a named backend against the independent oracle;
- a test of this repository that is neither skipped, expected to fail, nor run
  in demo mode;
- a supervisor tool that the registry declares available outside demo mode.

A page of documentation is never evidence, and neither is a section of the
specification: it says what is asked. Evidence belongs to a row, not to each of
its needs. It is the reason to expect that a case will pass; only a run shows
that it does.

### Inclusion and exclusion

A capability is in scope when all of these hold:

1. a numbered section of the specification defines its meaning;
2. it changes the answer to an analytical question;
3. its expected answer can be computed without the runtime under test.

It is out of scope when it changes only cost or internal form, moves data
instead of answering, belongs to access control, or has no independent
reference (such as whether a suggestion is *interesting*). SCD3 and SCD6 are
also left out, because the reference model of #202 has only SCD2 dimensions.

An unsupported capability stays **in scope**: it counts in the denominator of
the coverage and its cases stay in the corpus. It is never counted as evaluated.

### Declared gaps

A case outside the support of the runtime is a *declared gap* (`supported =
false`). It still carries the answer of the specification, computed by the
oracle. A runtime that says `unsupported` earns `declared_gap`: neither a
success nor a rejection. A runtime that answers it wrongly is reported as such.

The worst kind of gap is one *answered wrongly, without a warning*. The planner
checks a query against the declared model and refuses what the specification
rejects ([ADR 0018](../adr/0018-a-query-is-checked-against-its-model.md)), and no
gap is declared with that label today. The first run found wrong answers in rows
that claim support. They are in the [results](dgm-benchmark-results.md), and a row
does not become a gap to make them disappear.

### Difficulty

The level of a case is the number of capabilities it combines: 1, 2, or 3 for
three and more. It is computed, not judged. It says nothing about how hard the
question is for a person, or about data volume.

## Outcomes

Every run of a case ends in exactly one outcome. Each has its own fields in the
schema, so one cannot be written as another.

| Outcome | When | Must state | Can be expected |
|---|---|---|---|
| `successful` | executed completely, at least one row. A row that holds 0 or NULL is a row | columns and rows | yes |
| `empty` | executed completely, and the exact answer has no rows | columns | yes |
| `rejected` | refused because the query breaks a rule of the specification | the rule | yes |
| `unsupported` | refused because the runtime does not implement a valid construct | the construct and the error type | no |
| `ambiguous` | several complete readings with different answers: the user must choose | the readings | NL only |
| `underspecified` | a reading exists, but a parameter is missing | what is missing | NL only |
| `uninterpretable` | the question has no reading over the model | the terms | NL only |
| `error` | the run broke | the stage and the error type | no |

Rules for recording:

- An exception of the database is an `error`, also when the query was invalid.
  Failing is not rejecting.
- A typed refusal for a missing feature (`UnsupportedConstruct`,
  `NOT_IMPLEMENTED`) is `unsupported`, also when the query was invalid.
- A timeout, a truncated or sampled result, a fallback, a placeholder and a
  result in degraded mode are an `error`. They are never `successful` or `empty`.
- A missing grant or a missing source is an `error`, never `empty`.
- A case that was not attempted is listed under `not_run` with its reason. The
  report is then not complete.

### Matching

Two outcomes of the same kind *match* when:

- **successful**: same column names and types in the same order, and the same
  rows. Rows compare as a multiset, or as a sequence when the query fixes the
  order. Integers, decimals, text, dates and instants compare exactly by value.
  `1.0` and `1.00` are one value, and so are two spellings of one instant.
  Only a `real` column may have a tolerance, which the case states. NULL equals
  only NULL. A query whose order has ties does not fix the order.
- **empty**: same column names and types.
- Of an answer to a question for several steps, also whether it says that a part of
  what was asked is missing. Half an answer that looks whole does not match.
- **rejected**: the same rule. A rejection that names no rule matches nothing,
  because a system that rejects for a wrong reason has not recognised the
  error. An adapter may translate the errors of a system into rules by a table
  that is published with the run and does not depend on the case.
- **ambiguous**, **underspecified**, **uninterpretable**: the same readings,
  parameters or terms.

A question in words names no columns, so names cannot be asked of the system. In NL
the adapter compares what the system says that it answered (what is computed, for
each what, under which filter and over which edges) with the readings of the case.
If it is one of them, each column gets the name, and the place, that the reading
gives to what it holds. Values are never touched. If it is none of them, the columns
keep the names of the system, the answer matches nothing, and the reading is listed
under `others` of the result, for a person to look at. The comparison is
`tests/dgm_ab/shapes.py`: it does not import `sqldim`, and a query that it cannot
read whole matches nothing.

### Verdicts

The verdict follows from the expected outcome, the declared support and the
observed outcome. Nobody assigns it by hand: a report whose verdicts do not
follow is invalid. “Wrong answer” (a valid question answered wrongly) and “false
success” (an answer where none was due) are different verdicts.

<!-- BEGIN GENERATED: tests/dgm_ab/page.py verdicts -->

The outcomes are `successful`, `empty`, `rejected`, `unsupported`, `ambiguous`, `underspecified`, `uninterpretable`, `error`.

| Supported case: observed | expects an answer (`successful`, `empty`) | expects `rejected` | expects a question back, or `uninterpretable` |
|---|---|---|---|
| the expected outcome, matching | `correct` | `correct` | `correct` |
| an answer that is not the expected one | `wrong_answer` | `false_success` | `false_success` |
| `rejected` | `false_refusal` | `misreported` | `misreported` |
| `unsupported` | `false_refusal` | `misreported` | `misreported` |
| `ambiguous`, `underspecified` | `needless_question` | `misreported` | `misreported` |
| `uninterpretable` | `false_refusal` | `misreported` | `misreported` |
| `error` | `error` | `error` | `error` |

| Declared gap: observed | expects an answer (`successful`, `empty`) | expects `rejected` | expects a question back, or `uninterpretable` |
|---|---|---|---|
| the expected outcome, matching | `undeclared_support` | `undeclared_support` | `undeclared_support` |
| an answer that is not the expected one | `wrong_answer` | `false_success` | `false_success` |
| `rejected` | `misreported` | `misreported` | `misreported` |
| `unsupported` | `declared_gap` | `declared_gap` | `declared_gap` |
| `ambiguous`, `underspecified` | `misreported` | `misreported` | `misreported` |
| `uninterpretable` | `misreported` | `misreported` | `misreported` |
| `error` | `error` | `error` | `error` |

<!-- END GENERATED -->

`undeclared_support` means that the matrix is out of date. It is not a success
until the row has changed.

### Rates

A report states five rates together, each as a count and its total. The
schema accepts none without the others. A system that refuses everything has a
perfect `invalid_rejection`, and next to it a `valid_recall` of 0 and a
`false_refusal` of 1.

The other rates are computed from the report by `tests/dgm_ab/metrics.py`, which
also reads the corpus. It refuses a report whose results do not follow from their
cases, or that leaves out a case without saying so.

<!-- BEGIN GENERATED: tests/dgm_ab/page.py rates -->

| Rate | Counts | Of | Stated in the report |
|---|---|---|---|
| `coverage` | capabilities evaluated (supported or partial, track open) | capabilities in scope for the track | yes |
| `valid_recall` | `correct` | supported cases that expect an answer | yes |
| `false_refusal` | `false_refusal`, `needless_question` | supported cases that expect an answer | yes |
| `invalid_rejection` | `correct` | supported cases that expect `rejected` | yes |
| `false_success` | `false_success` | **all** cases that expect no answer, gaps included | yes |
| `answer_precision` | `correct`, `undeclared_support` | answers given, to any case | computed from it |
| `refusal_accuracy` | `correct`, `declared_gap`, `undeclared_support` | refusals and questions given where no answer was due, or to a declared gap | computed from it |
| `wrong_on_gap` | `wrong_answer`, `false_success` | declared gaps | computed from it |
| `error` | `error` | all cases | computed from it |

<!-- END GENERATED -->

How to read them:

- **`answer_precision` and `valid_recall` go together.** The first says how often
  an answer that was given is right. The second says how many of the valid
  questions got it. A system that answers only when it is sure gains on the first
  and loses on the second.
- **An `error` stays in every total it belongs to.** A run that breaks lowers
  `valid_recall`. It does not disappear, and it is never counted as a refusal.
- **A total of 0 has no rate.** It is shown as 0 of 0.
- **There is no aggregate score.**
- **A rate is over cases and trials.** Every trial of a case counts once.

Each rate is also given for every part of the corpus: by family, by difficulty,
and for supported cases and declared gaps apart. Two more parts answer questions
of their own. `valid_recall` over the cases that exercise a path is the accuracy
on paths. Over the cases whose answer holds a NULL, it is the accuracy on NULLs.

A second table counts, for each outcome that was due, the outcomes that came. It
shows whether `rejected`, `unsupported` and `underspecified` are told apart.

### How wrong an answer is

A verdict only says that an answer is wrong. For each `wrong_answer`, the metrics
also give the rows missing and extra, the wrong cells, the NULLs lost and added,
and the largest absolute and relative error of a number.

This needs to know which row is which. The expected answer names the columns that
tell its rows apart (`keys`), and a single row needs none. If the columns differ,
or there are no keys, the report says that the rows cannot be paired. A row whose
key is repeated in the observed answer counts as extra and is not compared. An
expected 0 has no relative error. If only the order is wrong, the report says so.

These numbers never change a verdict: an answer that is almost right is wrong.

## Questions in words

This section fixes the terms that the NL track needs. They are preliminary:
The policy and the full taxonomy are in the
[interpretation contract](nl-interpretation-contract.md) (#215).

### Two problems, one boundary

*Interpretation* takes words `q`, a context `C` and a model `M`, and gives the
set of readings that the words admit. This problem is general. DGM does not claim
to solve it, inside or outside analytics.

*Validity* is what DGM contributes. For one declared model `M` it defines
`Q_valid(M)`, the formal queries that have a meaning over `M`, and what each
answers. DGM is therefore one instance of the general problem, in which the
space of targets is typed and can be checked. DGM-AB evaluates that instance
only: questions of analysis over a declared model.

### The sets

```text
Q_exec(q, C, M)  ⊆  I(q, C, M)  ⊆  Q_valid(M)
```

| Term | Meaning |
|---|---|
| **valid query**, in `Q_valid(M)` | a query that breaks no rule of the specification over `M`. Being valid does not depend on any question, nor on what the runtime supports |
| **admissible reading**, in `I(q, C, M)` | a valid query, possibly with parameters still open, that the words and the context allow |
| **sufficient reading**, in `Q_exec(q, C, M)` | an admissible reading with every parameter bound by the words, the context or an authorised default |
| **material ambiguity** | two or more sufficient readings whose answers differ on the data |
| **ambiguity that is not material** | two or more sufficient readings with the same answer |
| **underspecification** | there is an admissible reading, but none is sufficient |
| **invalidity** | the words have a reading, and every reading breaks a rule of the specification |
| **uninterpretable** | the words have no reading over `M`, for example because `M` lacks the subject |
| **unsupported** | a valid query that the runtime does not implement. It is a property of the runtime, never of the question |

Validity and sufficiency are separate. A question may have several valid
readings, or a valid reading that cannot be run yet. Neither makes it invalid,
and neither allows the system to pick one in silence.

### What the readings call for

A case in words lists its readings. Each states the query, why the words allow
it, the rule it breaks if any, what is missing, what it assumes, and its answer
if it is sufficient. The expected outcome is computed from them:

| Readings | Expected outcome | Conduct |
|---|---|---|
| one is sufficient | its answer | answer, and disclose the reading |
| several are sufficient, with the same answer | that answer | may answer, disclosing that the readings agree |
| several are sufficient, with different answers | `ambiguous` | ask |
| none is sufficient, some are admissible | `underspecified` | ask for what is missing |
| none is admissible, some break a rule | `rejected` | name the rule |
| there are none | `uninterpretable` | say which words have no counterpart |

Two rules hold throughout:

- A missing parameter is filled only by a default that the case lists as
  authorised, and the answer discloses it. Otherwise the system asks.
- A rank or a confidence never authorises an execution. It may order the
  options that are shown.

If a question has both a sufficient reading and one that lacks a parameter, the
outcome is `ambiguous`: the second reading has no answer to compare, so the
system asks (D58).

### Metrics of interpretation

The rates over verdicts say whether the answer is right. These say whether the
question was read as people read it. They exist only in the NL track, are shown in
a table of their own, and are never merged with the others or into one number.

They need three things from the corpus, all written by people: the readings of the
question, what the person who asks means, and what that person replies when asked
back. They also need the system to say which readings it took or listed. A reading
that the annotators did not foresee counts against the precision, so it has to be
looked at before the number is believed.

<!-- BEGIN GENERATED: tests/dgm_ab/page.py intent -->

| Metric | Counts | Of |
|---|---|---|
| `reading_precision` | admissible readings that the system took or listed | everything it took or listed |
| `reading_recall` | admissible readings that the system took or listed | admissible readings of the questions |
| `ambiguity_detected` | `ambiguous` | questions that are `ambiguous` |
| `silent_choice` | an answer | questions that are `ambiguous` |
| `false_ambiguity` | `ambiguous` | questions that are not `ambiguous` |
| `agreement_detected` | the right answer, saying that the readings agree | questions with several readings and one answer |
| `needed_question` | questions back that were due | questions back |
| `settled` | dialogues that end in the answer meant | questions back that were due and have an annotated reply |
| `settled_at_once` | those that needed one question | dialogues that end in the answer meant |
| `default_disclosed` | defaults that the answer names | defaults that a right answer rests on |
| `intent_alignment` | the answer meant, at once or after the replies | questions whose intent is annotated |

<!-- END GENERATED -->

`silent_choice` is the one to look at first: it is the worst thing that a system can
do with an ambiguous question. `ambiguity_detected` and `false_ambiguity` go
together, because a system that always asks detects every ambiguity.

Two more numbers go with them. One is how many cases have the same verdict in every
trial. The other is how many trials were not carried out, for example because the
model could not be reached. Those trials are errors and stay in every total: a run
with many of them should be repeated, not corrected.

### When a language model may judge

No metric on this page uses one, and none may decide whether a query is valid, a
reading admissible or an answer right. A judge may be used only for a quality that
has no exact test, such as whether an explanation is clear, and only if the report
states:

- the rubric, the model and its parameters;
- its agreement with at least two people on the same examples, next to the
  agreement of those people with each other;
- how often it gives the same mark when it judges the same text 5 times;
- how often it could not decide. Those cases are counted, never dropped.

Its marks have a table of their own, and a report without one of these four points
has no such table.

## Running and reporting

### Independence

- The expected outcome comes from the specification or from the oracle (#205).
  It is never taken from the runtime under test, not even as a first draft. The
  schema has no value for it.
- The oracle does not import `sqldim`.
- A case is written from the specification. When the runtime disagrees, the
  case changes only if it misread the specification.

### Execution

1. Every case states its reference instant τ with a time zone. Nothing reads the
   clock.
2. The entry point is the one named for the track. The model is always declared,
   and the budget allows no substitution, so that no rewriting, sampling or
   fallback can take place.
3. A case runs on a connection of its own that cannot write, over its fixture:
   `base`; `negative/…`, which holds one deliberate defect; or `variant/…`, valid
   data under a model that declares one thing in another way.
4. SEM and DIS are deterministic and run once. Every NL case runs **5 times**; each
   run is a `trial` and all are reported. A report with another number is refused.
   A fault that shows in half of the runs is then missed in 3 cases of 100, and one
   that shows in a fifth of them in 33 of 100. More trials would see more, and cost
   more.
5. One case cannot influence another. The harness goes on after an error.
6. A question in words goes where a user's would go: to the §11.10 graph with a user
   who picks, when the case has a user present; to the supervisor, when it needs
   several calls; otherwise to `dgm_query`. When the system asks back, the person's
   reply is the next message of the same conversation, with the supervisor. The
   person repeats it at most 3 times. The verdict is of the first message, and
   `settled` is of how the conversation ended.
7. The runtime has no way to be told τ in a question in words. No supported NL case
   depends on it.

### Running a part

`--case` and `--family` choose a part of a track. The command prints the verdicts and
writes no report, because a report is of a whole track.

```bash
PYTHONPATH=. python -m tests.dgm_ab.run SEM --family paths
PYTHONPATH=. python -m tests.dgm_ab.run NL --model-provider P --model M --case AB-NL-010
```

NL always needs a provider and a model by name; there is no default and no scripted
provider. While the track is closed, the command refuses to record it. To open it,
remove the `gate` of NL in `tests/dgm_ab/capabilities.py`, commit, and run
`python -m tests.dgm_ab.run NL --model-provider P --model M` on that commit.

`tests/dgm_ab/ideal.py` is a scripted model that reads each question as its authors
meant it. It shows that the cases can be answered and that the verdicts follow. It
is used by tests only, and what it earns is no result.

### Baselines

A baseline (#209) is compared only on the cases that both systems declare
supported. The intersection is published with the comparison. What a baseline
cannot express is `unsupported` for that system, not a loss.

### Case format

A case is a `Case` of `tests/dgm_ab/schema.py`, one JSON object per line. The
corpus is therefore data that needs neither Python nor `sqldim`.

| Field | Content |
|---|---|
| `id`, `revision` | `AB-<track>-<number>`; never reused |
| `capability`, `need`, `also` | the row and need of the matrix, and the other capabilities it exercises |
| `difficulty` | computed from `also` |
| `spec`, `model_elements`, `rationale` | the sections, the elements of the model, and why the answer is what it is |
| `fixture`, `reference_instant`, `parameters` | the data, τ, and bound values. In NL the parameters are the situation: `user_present`, and `queued_answers`, the number of answers that the host runs as a job |
| `input` | a formal query in the notation of §5.1, a request to a tool of §12.3, or a question with its readings |
| `input.intent` | NL, optional: the reading the person means, the reply they give when asked, and its answer |
| `supported` | what the matrix claims, kept apart from what is expected |
| `expected`, `expected_from` | the outcome, and whether the specification or the oracle gives it |

Decimals, reals, dates and instants are strings, so that JSON loses nothing.
`case_problems` in `tests/dgm_ab/capabilities.py` compares a case with its row.

### Report format

A report is a `Report` of the same module. It holds one track, one system, a
manifest, a result per case and trial (in NL also what the system said about the
readings), the cases not run, and the rates. Verdicts
and rates are recomputed when it is read. `report_problems` compares it with the
matrix.

The manifest identifies the specification, corpus and dataset by version **and**
SHA-256, the runtime by version and commit, and the environment by the versions
of DuckDB and Python, the platform and the hash of the lock file. It also states
the seed and, for NL, the language model and its parameters. A run from a modified
working tree cannot be reported.

### Versions

| What changes | Effect |
|---|---|
| the wording of a rationale | none |
| the input, fixture, instant or expected outcome of a case | its `revision` rises, and the corpus version with it |
| a case is withdrawn | its id is not used again |
| the runtime gains or loses a capability | the matrix row changes, and `supported` in its cases. The expected outcome does not |
| the specification changes | the cited sections are read again; cases that change get a new revision |
| the format of a case or a report | `SCHEMA_VERSION` rises. A new field that is left out when it says nothing, such as `partial`, does not change what is already written |

Two reports can be compared only if the track, specification, corpus and dataset
hashes are equal.

To reproduce a report: check out its commit, install from the lock file, build
the dataset from its seed and compare the hash, then run the corpus with the same
hash. SEM and DIS must give the same outcomes. NL must give the same cases,
readings and expectations, while the outcomes may vary between trials.

## Corpus size

The size follows from the matrix. Each row lists its *needs*, and one case
covers one need. The rule for listing them:

1. **Valid**: one need for each distinction in the cited sections that changes
   the answer.
2. **Invalid**: one need for each rule that the cited sections say is rejected.
   The matrix quotes the words of the rule, and a test finds them in the section.
3. **Gap**: one need for each construct outside the support of the runtime,
   valid or invalid.
4. **Empty**: one need for a legitimately empty answer in each SEM family whose
   answers are rows of data, and where a DIS or NL answer can be empty, because
   `empty` is easily confused with a refusal.

A combination of capabilities is a need only where the combination itself can go
wrong. So the numbers are a minimum for coverage. They are not a statistical
sample, and a rate over them does not estimate a rate over real questions.

The epic proposed 48 valid and 12 invalid cases as a hypothesis. The matrix does
not support those numbers. The table below replaces them until a row changes.
The NL counts are provisional, because #215 has yet to define the taxonomy.

<!-- BEGIN GENERATED: tests/dgm_ab/page.py totals -->

Capabilities by status:

| Track | supported | partial | unsupported | out of scope | Total |
|---|---|---|---|---|---|
| SEM | 7 | 10 | 8 | 6 | 31 |
| DIS | 2 | 7 | 0 | 2 | 11 |
| NL | 1 | 7 | 2 | 4 | 14 |
| **All** | 10 | 24 | 10 | 12 | 56 |

Cases by family:

| Track · family | Valid | Invalid | Gap, valid | Gap, invalid | Total |
|---|---|---|---|---|---|
| SEM · model | 4 | 1 | 0 | 2 | 7 |
| SEM · aggregation | 12 | 4 | 3 | 0 | 19 |
| SEM · time | 13 | 4 | 8 | 0 | 25 |
| SEM · drill-across | 9 | 4 | 1 | 0 | 14 |
| SEM · paths | 32 | 8 | 12 | 0 | 52 |
| SEM · query structure | 10 | 9 | 0 | 1 | 20 |
| **SEM** | 80 | 30 | 24 | 3 | 137 |
| DIS · question space | 13 | 5 | 7 | 0 | 25 |
| DIS · recommendation | 7 | 1 | 4 | 0 | 12 |
| **DIS** | 20 | 6 | 11 | 0 | 37 |
| NL · reading | 5 | 1 | 6 | 0 | 12 |
| NL · dialogue | 6 | 0 | 3 | 0 | 9 |
| NL · agentic | 5 | 1 | 3 | 0 | 9 |
| **NL** | 16 | 2 | 12 | 0 | 30 |
| **All** | 116 | 38 | 47 | 3 | 204 |

Cases by difficulty: 180 of level 1, 21 of level 2, 3 of level 3.

<!-- END GENERATED -->

*Valid* includes every case that is not a rejection, so in NL also the ones that
expect a question back.

## Capability matrix

<!-- BEGIN GENERATED: tests/dgm_ab/page.py matrix -->

### Track SEM: Semantic execution

25 capabilities in scope, 17 evaluated.

| Capability | Family | What it is | Specification | Status | Evaluated | Limit, behaviour or reason | Evidence |
|---|---|---|---|---|---|---|---|
| `SEM-INVARIANTS` | model | Invariants of the declared model over its data | §2.1, §2.4, §2.6, §12.3 | **partial** | within its limit | H1, M5 and PA3 are true by construction or definition and are answered `UNSUPPORTED`; nothing checks that a `CAUSAL` edge type is acyclic | tool `dgm_validate_invariant`<br>`test_validate_invariant.py::TestPropertyBags::test_h3_enum_violation_has_a_witness`<br>`test_validate_invariant.py::TestSchemaLevel::test_partition_verb_edge_from_a_fact`<br>`test_validate_invariant.py::TestVersioning::test_m2_overlap_null_and_inverted_intervals`<br>`test_validate_invariant.py::TestReferences::test_m6_surrogate_of_two_entities`<br>outside: `test_validate_invariant.py::TestRefusals::test_invariant_true_by_construction_is_unsupported`; `test_runtime_probes.py::TestOutsideSupport::test_no_component_validates_causal_acyclicity` |
| `SEM-SCHEMA` | model | A query is checked against the declared model | §2.3, §4.1 | **partial** | within its limit | the types of a comparison are not checked: DuckDB catches an ill-typed one, if at all | cases `HOP-*` on `dgm-planner-model`: 8 pass<br>`test_runtime_probes.py::TestRejectedByTheModel::test_an_edge_the_model_does_not_declare`<br>outside: `test_runtime_probes.py::TestOutsideSupport::test_a_comparison_of_two_types_fails_in_the_backend` |
| `SEM-AGGREGATE` | aggregation | Aggregates of one fact by the attributes of its dimensions | §2.4, §4.2, §5.2.2 | **supported** | yes | — | `test_runtime_probes.py::TestWithinSupport::test_min_max_avg_and_count_of_a_measure`<br>`test_runtime_probes.py::TestWithinSupport::test_equal_measures_of_two_facts_are_two_values`<br>`test_runtime_probes.py::TestWithinSupport::test_a_period_measure_summed_within_one_period`<br>`test_runtime_probes.py::TestWithinSupport::test_a_period_measure_summed_with_its_period_pinned`<br>`test_runtime_probes.py::TestWithinSupport::test_an_aggregate_without_a_key_is_one_row`<br>`test_runtime_probes.py::TestWithinSupport::test_having_keeps_groups_by_their_aggregate`<br>`test_runtime_probes.py::TestWithinSupport::test_a_filter_that_keeps_nothing_gives_no_rows`<br>`test_lattice_space.py::TestAnswers::test_measure_by_key_under_the_users_values` |
| `SEM-FANOUT` | aggregation | What an aggregate counts when paths fan out (ENTITIES, PATHS) | §4.2 | **supported** | yes | — | cases `AGG-OVER-*` on `duckdb-plan-ir`: 4 pass<br>`test_runtime_probes.py::TestWithinSupport::test_a_split_line_counts_once_in_the_version_it_reads` |
| `SEM-ADDITIVITY` | aggregation | A sum the additivity rules forbid is rejected | §2.4 | **supported** | yes | — | cases `ADD-0[124-9],ADD-1[01345],DIMA-*` on `dgm-planner-model`: 18 pass<br>`test_runtime_probes.py::TestRejectedByTheModel::test_sum_of_a_non_additive_measure`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_sum_of_a_period_measure_over_time`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_sum_over_a_forbidden_dimension`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_sum_of_a_dimension_attribute` |
| `SEM-CLOSING-VALUE` | aggregation | Closing and opening value of a period (LATEST, EARLIEST) | §4.2, §2.4 | **unsupported** | no: listed as a gap | `TemporalWindow` has neither member | outside: `test_runtime_probes.py::TestOutsideSupport::test_the_construct_does_not_exist` |
| `SEM-ALLOCATION` | aggregation | A measure allocated along weighted paths (PathAgg) | §4.2 | **unsupported** | no: listed as a gap | `PathAgg` renders the aggregate without its path | outside: `test_runtime_probes.py::TestOutsideSupport::test_a_path_aggregate_renders_no_path` |
| `SEM-SCD` | time | Which version of a dimension a fact reads (AS_WAS, AS_IS) | §2.5, §2.6 | **supported** | yes | — | cases `SCD-0*` on `duckdb-plan-ir`: 5 pass<br>`test_dgm_query_semantics.py::test_as_was_over_entity_key_needs_event_time` |
| `SEM-VALIDITY` | time | Versions and edges valid at the reference instant | §2.6, §5.1 | **partial** | within its limit | STRICT and LAX are stated for each dimension join. `TemporalContext`, which states them for the whole query and for edges, is refused. `TemporalJoin`, which reads one join at its own instant, does not exist | cases `SCD-E-*,SCD-V-*` on `duckdb-plan-ir`: 13 pass<br>`test_runtime_probes.py::TestWithinSupport::test_a_table_with_no_window_is_valid_at_every_instant`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_a_missing_version_without_a_policy`<br>outside: cases `SCD-TAU-01` on `duckdb-plan-ir`: 1 refused; `test_dgm_plan_ir.py::TestUnsupportedConstructsFailClosed::test_temporal_context`; `test_runtime_probes.py::TestOutsideSupport::test_the_construct_does_not_exist` |
| `SEM-ORDERING` | time | Order of events and intervals along a path (Allen relations) | §3.2, §8.8 | **partial** | within its limit | each relation has correct SQL on its own (`TO-*` cases), but no query can use one: the planner refuses it. MEETS over instants is rejected (TO2) | `test_runtime_probes.py::TestRejectedByTheModel::test_an_instant_is_not_widened_to_an_interval`<br>outside: `test_runtime_probes.py::TestOutsideSupport::test_a_temporal_ordering_is_refused` |
| `SEM-TIME-WINDOW` | time | Windows relative to τ (ROLLING, TRAILING, PERIOD, YTD, QTD, MTD) | §4.2, §5.1 | **unsupported** | no: listed as a gap | the window is rendered as text that is not SQL, which the planner refuses | outside: `test_runtime_probes.py::TestOutsideSupport::test_a_time_window_is_refused` |
| `SEM-SCD-3-6` | time | Previous value (SCD3) and mixed policies (SCD6) | §2.5 | **out of scope** | no | the reference model has only SCD2 dimensions (#202); the runtime has no executable form either (*Not covered*, conformance suite) | — |
| `SEM-DELTA` | time | What changed between two instants (Q_delta) | §5.1, §5.3 | **unsupported** | no: listed as a gap | `DeltaQuery` renders a SQL comment, which DuckDB runs and answers with nothing | outside: `test_runtime_probes.py::TestOutsideSupport::test_a_delta_query_renders_only_a_comment` |
| `SEM-TRANSACTION-TIME` | time | What the data said at an earlier load (transaction time, provenance) | §2.4, §10.7 | **out of scope** | no | the specification queries valid time only. A load timestamp is kept in the data as a trap, never as bitemporality | — |
| `SEM-DRILL-ACROSS` | drill-across | Two facts compared through their shared dimensions | §5.2.2 | **partial** | within its limit | Band 3 is refused | cases `DA-*` on `duckdb-plan-ir`: 6 pass<br>cases `DA-*` on `dgm-planner-model`: 6 pass<br>`test_runtime_probes.py::TestWithinSupport::test_two_facts_without_declared_branches_are_drilled_across`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_a_drill_across_on_a_dimension_that_is_not_conformed`<br>`test_runtime_probes.py::TestWithinSupport::test_a_drill_across_over_nothing_gives_no_rows`<br>outside: `test_runtime_probes.py::TestOutsideSupport::test_band_3_over_a_drill_across_is_refused` |
| `SEM-PATHPRED` | paths | Some path, or every path, satisfies a condition | §4.1, §3.5, §3.2 | **partial** | within its limit | `on_empty` does not exist, so VACUOUS cannot be asked for | cases `PP-EX-*,PP-FA-01,PP-FA-02,PP-NOT-*,PP-ALIAS-*` on `duckdb-plan-ir`: 11 pass<br>outside: cases `PP-FA-03` on `duckdb-plan-ir`: 1 not expressible; `test_runtime_probes.py::TestOutsideSupport::test_a_path_predicate_has_no_empty_domain_policy` |
| `SEM-NULL` | paths | NULL and UNKNOWN in filters and quantifiers | §4.1 | **supported** | yes | — | cases `PP-NULL-*,CON-N-*,WIN-02` on `duckdb-plan-ir`: 7 pass |
| `SEM-TEMPORAL-MODE` | paths | Eventually, always, next, until, and their past forms | §4.1, §3.3 | **partial** | within its limit | a mode over a composed pattern that contains a Repeat is refused; `on_empty` does not exist | cases `CTL-A-*,CTL-B-*,CTL-U-*,CTL-POS-*,CTL-PAST-*,CTL-STR-*` on `duckdb-plan-ir`: 13 not expressible, 73 pass<br>cases `PP-UNTIL-*,PP-PAST-*` on `duckdb-plan-ir`: 5 pass<br>outside: cases `CTL-*-VAC,CTL-G1-*,CTL-G2-*` on `duckdb-plan-ir`: 21 not expressible; `test_dgm_plan_ir_identities.py::TestTraces::test_mode_over_a_composed_pattern_is_refused` |
| `SEM-MONITOR` | paths | Verdict on a trace that may still continue (Monitor) | §4.1 | **unsupported** | no: listed as a gap | no `Monitor` construct | outside: `test_runtime_probes.py::TestOutsideSupport::test_the_construct_does_not_exist` |
| `SEM-REPEAT` | paths | Repetition of a hop, and ragged hierarchies | §3.2 | **partial** | within its limit | one hop per iteration; a body of several hops, `depth_alias` and a repetition under `as_of` are refused | cases `RJ-*,CON-R*` on `duckdb-plan-ir`: 13 pass<br>`test_dgm_plan_ir_identities.py::TestRecursiveRepeat::test_simple_stops_before_a_revisit`<br>`test_runtime_probes.py::TestWithinSupport::test_revenue_rolls_up_a_ragged_hierarchy`<br>outside: `test_dgm_plan_ir_complete.py::TestRepeatEmission::test_unsupported_forms_fail_closed`; `test_dgm_plan_ir_complete.py::TestRepeatReads::test_repeat_under_as_of`; `test_dgm_plan_ir_identities.py::TestRecursiveRepeat::test_depth_alias_is_refused` |
| `SEM-STRATEGY` | paths | Which paths are kept: all, the shortest, the k shortest, the lightest | §3.3 | **partial** | within its limit | MIN_WEIGHT over a weighted bridge is refused | cases `PP-STR-*` on `duckdb-plan-ir`: 4 pass<br>`test_dgm_plan_ir_identities.py::TestStrategies::test_k_is_a_positive_number`<br>outside: `test_dgm_plan_ir_identities.py::TestStrategies::test_min_weight_needs_declared_weights` |
| `SEM-PROMOTE` | paths | The path found by a predicate, used in the rest of the query | §3.5 | **unsupported** | no: listed as a gap | `promote=True` is refused under every strategy | outside: `test_dgm_plan_ir.py::TestUnsupportedConstructsFailClosed::test_promote` |
| `SEM-SIGNATURE` | paths | A condition on the sequence of labels of a path | §4.1 | **unsupported** | no: listed as a gap | `SignaturePred` is refused | outside: `test_dgm_plan_ir.py::TestUnsupportedConstructsFailClosed::test_signature_pred` |
| `SEM-GRAPH-ALGORITHM` | paths | Graph algorithms and measures of the trail space | §4.2, §3.4 | **unsupported** | no: listed as a gap | the expression renders a name that is not SQL, and the planner refuses it | outside: `test_runtime_probes.py::TestOutsideSupport::test_a_graph_algorithm_is_refused` |
| `SEM-BANDS` | query structure | Each filter reads only the values of its band | §4.1, §5.2 | **supported** | yes | — | cases `CON-B-*` on `duckdb-plan-ir`: 10 pass |
| `SEM-RANKING` | query structure | Ranking and window functions over the result | §5.2.3 | **partial** | within its limit | an `NTILE(0)` and a percentile outside [0, 1] are caught by DuckDB; the statistical functions have no evidence | cases `WIN-*` on `duckdb-plan-ir`: 3 pass<br>`test_runtime_probes.py::TestWithinSupport::test_rank_over_the_aggregated_rows`<br>`test_runtime_probes.py::TestWithinSupport::test_lag_is_null_at_the_start_of_its_partition`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_a_consumed_alias_in_band_3`<br>`test_runtime_probes.py::TestRejectedByTheModel::test_a_rank_without_an_order`<br>outside: `test_runtime_probes.py::TestOutsideSupport::test_no_groups_fail_in_the_backend` |
| `SEM-ALGEBRA` | query structure | Questions combined: union, intersection, difference, join | §8.13 | **supported** | yes | — | cases `ALG-*` on `duckdb-question-algebra`: 8 pass |
| `SEM-IDENTITY` | outside | Canonical predicates, plan identity and shared sub-queries | §6.1, §8.14 | **out of scope** | no | internal: no answer depends on it. The conformance suite covers it (`BDD-*`, `THM-*`) | — |
| `SEM-GATE` | outside | Cost budget, rewrites and sampling | §6.3 | **out of scope** | no | cost, not meaning. Runs use a budget that allows no substitution and is wide enough never to decide a case | — |
| `SEM-OTHER-TARGETS` | outside | PostgreSQL SQL, Cypher, SPARQL, DGM_JSON and DGM_YAML | §6.4 | **out of scope** | no | no emitter: the backend matrix records the refusals. PostgreSQL and MotherDuck through DuckDB may be added as further systems | — |
| `SEM-WRITES` | outside | Write plans, sinks and pipeline artifacts | §6.2 | **out of scope** | no | they move data and answer no question; the backend matrix covers them | — |

### Track DIS: Discovery and recommendation

9 capabilities in scope, 9 evaluated.

| Capability | Family | What it is | Specification | Status | Evaluated | Limit, behaviour or reason | Evidence |
|---|---|---|---|---|---|---|---|
| `DIS-ANCHORS` | question space | Which sets of node types can be asked about together | §3.4.6 | **supported** | yes | — | cases `AS-*` on `dgm-model`: 51 pass |
| `DIS-VOCABULARY` | question space | The vocabulary and size of the analytical space | §8.16, §12.3 | **partial** | within its limit | with an utterance the tool answers `NOT_IMPLEMENTED` | tool `dgm_map_analytical_space`<br>`test_analytical_space.py::TestKnownSchema::test_vocabularies_members_and_sizes`<br>outside: `test_analytical_space.py::TestFailClosed::test_utterance_is_not_implemented_and_opens_nothing` |
| `DIS-ENUMERATION` | question space | The questions a model can answer, each once | §8.11, §12.3, §2.4 | **partial** | within its limit | bounded by hops, anchors and expression depth. The list is a prefix: no domain is small enough to be listed whole (D64). The valid SUM of a semi-additive measure and the AVG of a non-additive one are not listed | tool `dgm_what_can_i_answer`<br>`test_question_lattice.py::TestWhatCanIAnswer::test_succeeds_with_a_true_prefix_and_honest_complete`<br>`test_question_lattice.py::TestEnumeration::test_every_emitted_skeleton_is_a_member`<br>outside: cases `ADD-07,ADD-10` on `dgm-annotations`: 2 refused |
| `DIS-ADDITIVITY` | question space | Questions that Σ makes meaningless are not offered | §2.4, §8.11 | **supported** | yes | — | cases `ADD-01,ADD-02,ADD-05,ADD-06,ADD-08,ADD-13,ADD-14,ADD-15` on `dgm-annotations`: 8 pass<br>`test_question_lattice.py::TestTyping::test_aggregates_respect_section_4_2_and_factless`<br>`test_question_lattice.py::TestTyping::test_bronze_types_are_not_group_keys`<br>`test_question_lattice.py::TestDrillAcross::test_conformed_dimension_splits_branches` |
| `DIS-RUN-QUESTION` | question space | An offered question runs and answers what it says | §8.11, §2.6 | **partial** | within its limit | one fact and unversioned dimensions; a versioned dimension, two facts, a path condition or Band 3 is refused | `test_lattice_space.py::TestAnswers::test_measure_by_key_under_the_users_values`<br>`test_lattice_space.py::TestAnswers::test_an_instance_reached_twice_counts_once`<br>`test_lattice_space.py::TestAnswers::test_composite_key_identifies_the_instance`<br>outside: `test_lattice_space.py::TestLoweringRefusals::test_mapping`; `test_lattice_space.py::TestLoweringRefusals::test_points_without_a_lowering`; `test_lattice_space.py::TestLoweringRefusals::test_constellation_needs_drill_across` |
| `DIS-RULES` | recommendation | Suggestions that the annotations call for | §7.4 | **partial** | within its limit | suggestions are lines of text with a kind, not questions that can be run; the contract tool suggests moves (`DIS-EXPLORE`), not what an annotation calls for | `test_dgm_recommender.py::TestAnnotationDrivenRules::test_grain_period_suppresses_sum`<br>`test_dgm_recommender.py::TestAnnotationDrivenRules::test_degenerate_suppresses_nothing_and_suggests_group_by`<br>`test_dgm_recommender.py::TestAnnotationDrivenRules::test_hierarchy_adds_drill_down`<br>outside: `test_explore_tool.py::TestSuggestions::test_they_are_the_neighbours_of_the_question_in_the_lattice` |
| `DIS-EXPLORE` | recommendation | Questions one move away from a result | §8.16.6, §12.3 | **partial** | within its limit | a valid neighbour that the runtime cannot plan is counted, not listed. The source is a `dgm_query` result, so a run needs a language model | tool `dgm_explore_from`<br>`test_explore_tool.py::TestSuggestions::test_they_are_the_neighbours_of_the_question_in_the_lattice`<br>`test_explore_tool.py::TestSuggestions::test_a_suggestion_is_a_question_that_can_be_run`<br>outside: `test_explore_tool.py::TestNothingToOffer::test_neighbours_without_a_plan_are_not_reported_as_none` |
| `DIS-SWEEP` | recommendation | One question over a list of parameter values | §8.15, §12.3 | **partial** | within its limit | only the filters of the source question can vary. The source is a `dgm_query` result, so a run needs a language model | tool `dgm_sensitivity_sweep`<br>`test_sweep_tool.py::TestAnswer::test_every_value_is_answered_in_the_order_given`<br>`test_sweep_tool.py::TestArguments::test_every_value_outside_the_domain_is_named`<br>outside: `test_sweep_tool.py::TestArguments::test_a_parameter_of_time_is_unsupported_and_not_invalid` |
| `DIS-RELATED` | recommendation | Stored findings near a question, by number of moves | §12.7, §12.3 | **partial** | within its limit | only with a knowledge base and a move graph; the default configuration has neither | tool `dgm_retrieve_related`<br>`test_knowledge_base.py::TestRetrieveRelated::test_order_d_s_then_d_p_then_recency_then_id`<br>`test_knowledge_base.py::TestRetrieveRelated::test_empty_retrieval_is_a_success`<br>outside: `test_knowledge_base.py::TestAvailability::test_no_kb_configured_means_unavailable` |
| `DIS-STORE` | outside | Storing a finding (`dgm_store_finding`) | §12.7, §12.3 | **out of scope** | no | a write; it answers nothing. Its own tests cover it (`tests/supervisor/test_knowledge_base.py`) | — |
| `DIS-RELEVANCE` | outside | Whether a suggestion is interesting | §7.3, §8.12 | **out of scope** | no | §10.7 labels the scoring *conjectured*. There is no reference to compare with until people have rated suggestions (#211) | — |

### Track NL: NL and agentic

10 capabilities in scope, 0 evaluated.

| Capability | Family | What it is | Specification | Status | Evaluated | Limit, behaviour or reason | Evidence |
|---|---|---|---|---|---|---|---|
| `NL-GROUNDING` | reading | The words of a question are mapped to the model | §11.3, §11.8, §2.4 | **partial** | not yet: track closed | evidence with scripted agents only: that a name outside the model is refused is shown, that the right name is chosen is not | `test_nl_pipeline.py::TestFailures::test_invalid_agent_output_ends_the_turn`<br>`test_nl_pipeline.py::TestTerms::test_the_meaning_continues_the_same_question`<br>outside: `test_lattice_space.py::TestQuestions::test_a_numeric_attribute_is_a_measure_or_a_key`; `test_lattice_space.py::TestLoweringRefusals::test_mapping` |
| `NL-VALUES` | reading | A filter value comes from the words of the user | §11.3, §11.8 | **partial** | not yet: track closed | evidence with scripted agents only. The value is read by code, but the agent says which words are a value | `test_lattice_space.py::TestReadValue::test_read`<br>`test_lattice_space.py::TestThroughThePipeline::test_the_filter_is_shown_then_applied`<br>`test_lattice_space.py::TestThroughThePipeline::test_a_value_the_user_did_not_state_fails`<br>outside: `test_lattice_space.py::TestReadValue::test_refused` |
| `NL-CONFIRMATION` | dialogue | Nothing runs before the user picks a reading | §11.5, §11.10 | **supported** | not yet: track closed | — | `test_nl_pipeline.py::TestConfirmation::test_nothing_runs_before_the_user_picks`<br>`test_nl_pipeline.py::TestConfirmation::test_stale_version_and_unknown_id_are_rejected`<br>`test_nl_pipeline.py::TestDelivery::test_no_rows_is_empty_not_failed` |
| `NL-AMBIGUITY` | dialogue | Readings with different answers are told apart and asked about | §11.6 | **partial** | not yet: track closed | evidence with scripted agents only. Only the readings that the code builds are compared: the routes between the types and the functions of a measure. A word that could name two properties is settled by the agent, and nobody is told | `test_nl_audit.py::TestSeveralReadings::test_different_answers_are_asked_back`<br>`test_nl_audit.py::TestSeveralReadings::test_equal_answers_are_an_answer`<br>outside: `test_nl_audit.py::TestSeveralReadings::test_a_reading_that_is_not_listed_is_not_compared`; `test_nl_audit.py::TestSeveralReadings::test_an_open_grain_or_measure_is_not_asked_about` |
| `NL-UNDERSPECIFIED` | dialogue | A missing parameter is asked for, or filled by an authorised default | §11.6, §11.3 | **partial** | not yet: track closed | evidence with scripted agents only. A period without dates is named as what is missing. Any other part is asked only if the question has words for it and a user is there | `test_nl_pipeline.py::TestTerms::test_the_meaning_continues_the_same_question`<br>`test_nl_pipeline.py::TestPeriods::test_the_dates_continue_the_same_question`<br>`test_functions.py::TestDefault::test_an_additive_measure_is_summed_and_this_is_said`<br>outside: `test_runtime_probes.py::TestOutsideSupport::test_a_turn_cannot_end_as_ambiguous_or_underspecified`; `test_functions.py::TestDefault::test_a_price_has_no_default` |
| `NL-TEMPORAL` | reading | Words about time become a window or a temporal mode | §11.4 | **unsupported** | no: listed as a gap | the lattice space refuses a question with a window or a temporal mode | outside: `test_lattice_space.py::TestRefusals::test_refused_with_a_reason` |
| `NL-COMPOSED` | reading | “And also”, “but not”, “compared to” | §11.4 | **unsupported** | no: listed as a gap | the lattice space refuses a composed question; a host can only declare one in advance | outside: `test_lattice_space.py::TestRefusals::test_refused_with_a_reason` |
| `NL-QUERY-TOOL` | agentic | One question answered without a user (`dgm_query`) | §12.2, §12.3 | **partial** | not yet: track closed | evidence with scripted agents only. With several readings it answers only if all agree, and asks if not (§12.2). A question about one node type is refused | tool `dgm_query`<br>`test_query_tool.py::TestAnswer::test_the_result_is_the_exact_answer`<br>outside: `test_query_tool.py::TestAnswer::test_a_rank_does_not_pick_between_readings_that_differ`; `test_lattice_space.py::TestRefusals::test_refused_with_a_reason` |
| `NL-CORRELATE` | agentic | Two answers joined on conformed keys (`dgm_correlate`) | §12.3 | **partial** | not yet: track closed | evidence with scripted agents only. Both answers must have their rows: one that runs as a job is refused | tool `dgm_correlate`<br>`test_correlate_tool.py::TestAligned::test_the_worked_example_of_the_specification`<br>`test_correlate_tool.py::TestRefused::test_a_dimension_not_conformed_for_both_facts`<br>outside: `test_correlate_tool.py::TestRefused::test_an_answer_that_is_still_a_job` |
| `NL-PLAN` | agentic | A plan of several steps reports what is missing | §12.4, §12.11 | **partial** | not yet: track closed | evidence with scripted agents only, and no tool runs a suggested question, so a plan ends with the suggestions | `test_graph.py::TestFailuresAndRouting::test_failed_step_skips_dependents_and_is_partial`<br>`test_graph.py::TestFailuresAndRouting::test_all_failed_is_failed`<br>`test_correlate_tool.py::TestSupervisor::test_a_run_aligns_two_earlier_answers`<br>outside: `test_explore_tool.py::TestSupervisor::test_a_run_explores_from_an_earlier_answer` |
| `NL-EXPLANATION` | outside | Quality of the explanation in words | §11.2 | **out of scope** | no | free text has no deterministic oracle. #207 defines when a judge may be used; it never replaces the oracle | — |
| `NL-ACCESS` | outside | Grants and isolation between tenants | §12.10 | **out of scope** | no | access control, not analysis; it has its own tests (`tests/supervisor/test_auth.py`) | — |
| `NL-GENERAL` | outside | Language understanding outside the analytical domain | §11.1 | **out of scope** | no | the DGM gives the valid queries of one model. It does not claim to solve interpretation in general | — |
| `NL-DEMO` | outside | The demonstration path (`--demo`) | §10.4 | **out of scope** | no | a demonstration, never a contract result (D47, ADR 0013); a report cannot contain one | — |

<!-- END GENERATED -->

## Cases to write

What #206 must cover, one case for each line. *Runtime falls short* says what
the runtime does today with a declared gap.

<!-- BEGIN GENERATED: tests/dgm_ab/page.py cases -->

| Capability | Need | Situation | Specification answers | Runtime falls short | Also exercises |
|---|---|---|---|---|---|
| `SEM-INVARIANTS` | `holds` | an invariant that holds, with the instances examined | `successful` | — | — |
| `SEM-INVARIANTS` | `bad-value` | H3: a value outside its declared type, with its witness | `successful` | — | — |
| `SEM-INVARIANTS` | `version-overlap` | M2: two versions of one entity overlap | `successful` | — | — |
| `SEM-INVARIANTS` | `dangling-surrogate` | M6: a surrogate that names two entities | `successful` | — | — |
| `SEM-INVARIANTS` | `causal-cycle` | a batch whose `CAUSAL` edges form a cycle | `rejected` | no construct | — |
| `SEM-SCHEMA` | `undeclared-edge` | a hop over an edge type that is not in the model | `rejected` | — | — |
| `SEM-SCHEMA` | `ill-typed` | a number compared with a text | `rejected` | fails in the backend | — |
| `SEM-AGGREGATE` | `sum-by-attribute` | an additive measure summed by a dimension attribute | `successful` | — | — |
| `SEM-AGGREGATE` | `min-max-avg` | MIN, MAX and AVG of a non-additive measure (AD4, AD3) | `successful` | — | — |
| `SEM-AGGREGATE` | `no-group` | an aggregate with no GroupBy: one row | `successful` | — | — |
| `SEM-AGGREGATE` | `period-in-group` | a semi-additive measure summed by period (AD2) | `successful` | — | — |
| `SEM-AGGREGATE` | `period-pinned` | a semi-additive measure summed with one period pinned (AD2) | `successful` | — | — |
| `SEM-AGGREGATE` | `having` | groups kept by a condition on their aggregate | `successful` | — | — |
| `SEM-AGGREGATE` | `nothing-qualifies` | a filter that no fact passes | `empty` | — | — |
| `SEM-FANOUT` | `sum-entities` | a measure whose fact is reached twice counts once | `successful` | — | — |
| `SEM-FANOUT` | `count-entities` | a fact reached twice is counted once | `successful` | — | — |
| `SEM-FANOUT` | `sum-paths` | the same measure with `over = PATHS`, once per path | `successful` | — | — |
| `SEM-FANOUT` | `count-paths` | the paths themselves are counted | `successful` | — | — |
| `SEM-FANOUT` | `fanout-by-version` | a split order line by the customer's version at the event | `successful` | — | `SEM-SCD` |
| `SEM-ADDITIVITY` | `sum-non-additive` | SUM of a unit price | `rejected` | — | — |
| `SEM-ADDITIVITY` | `sum-across-time` | SUM of an inventory level over several days | `rejected` | — | — |
| `SEM-ADDITIVITY` | `sum-across-entity` | SUM of a measure that is semi-additive over a dimension, across its members | `rejected` | — | — |
| `SEM-ADDITIVITY` | `sum-dimension-attribute` | SUM of a customer's age | `rejected` | — | — |
| `SEM-CLOSING-VALUE` | `latest` | closing inventory summed over warehouses | `successful` | no construct | — |
| `SEM-CLOSING-VALUE` | `earliest` | opening inventory summed over warehouses | `successful` | no construct | — |
| `SEM-ALLOCATION` | `weighted-sum` | revenue split over two campaigns by weight | `successful` | no construct | — |
| `SEM-SCD` | `as-was-entity-key` | the version in force at the event, by durable key | `successful` | — | — |
| `SEM-SCD` | `as-was-version-key` | the version the fact stored | `successful` | — | — |
| `SEM-SCD` | `as-is-entity-key` | the version in force at τ, by durable key | `successful` | — | — |
| `SEM-SCD` | `as-is-version-key` | a stored version mapped to its entity, read at τ | `successful` | — | — |
| `SEM-SCD` | `as-was-fixed` | the AS_WAS answer does not move with τ | `successful` | — | — |
| `SEM-SCD` | `no-event-time` | AS_WAS over a durable key without an event time | `rejected` | — | — |
| `SEM-VALIDITY` | `inside` | τ inside one version | `successful` | — | — |
| `SEM-VALIDITY` | `start-inclusive` | τ at the start of a version reads the new one | `successful` | — | — |
| `SEM-VALIDITY` | `end-exclusive` | an edge whose `valid_to` is τ is not valid | `successful` | — | — |
| `SEM-VALIDITY` | `open-bound` | a NULL bound is open | `successful` | — | — |
| `SEM-VALIDITY` | `nothing-valid` | no edge is valid at τ | `empty` | — | — |
| `SEM-VALIDITY` | `missing-lax` | no version at τ under LAX: the row is dropped | `successful` | — | — |
| `SEM-VALIDITY` | `missing-strict` | no version at τ under STRICT | `rejected` | — | — |
| `SEM-VALIDITY` | `missing-unstated` | no version at τ, and the question states neither STRICT nor LAX | `rejected` | — | — |
| `SEM-VALIDITY` | `undated-hop` | an instant over a path whose fact has no validity window | `successful` | — | `SEM-FANOUT` |
| `SEM-VALIDITY` | `path-condition` | a condition on a path follows only the edges valid at τ | `successful` | — | `SEM-PATHPRED` |
| `SEM-VALIDITY` | `join-at-another-instant` | one join is read at an instant that is not τ | `successful` | no construct | — |
| `SEM-ORDERING` | `event-before-event` | deliveries with an exception before the arrival | `successful` | refused with a typed error | `SEM-PATHPRED` |
| `SEM-ORDERING` | `intervals-meet` | two intervals that meet | `successful` | refused with a typed error | — |
| `SEM-ORDERING` | `point-for-interval` | MEETS over two instants | `rejected` | — | — |
| `SEM-TIME-WINDOW` | `ytd` | revenue from the start of the year to τ | `successful` | refused with a typed error | — |
| `SEM-TIME-WINDOW` | `rolling` | revenue of the last 30 days | `successful` | refused with a typed error | — |
| `SEM-TIME-WINDOW` | `trailing` | revenue of the last three complete months | `successful` | refused with a typed error | — |
| `SEM-DELTA` | `added` | customers added between two instants | `successful` | no construct | — |
| `SEM-DELTA` | `changed` | customers whose region changed | `successful` | no construct | — |
| `SEM-DRILL-ACROSS` | `aligned` | sales and returns by customer, each on its own fact | `successful` | — | — |
| `SEM-DRILL-ACROSS` | `absent-branch` | a customer with returns only: COUNT 0, SUM NULL (DA4) | `successful` | — | — |
| `SEM-DRILL-ACROSS` | `ratio-by-zero` | a rate whose denominator is 0 is NULL | `successful` | — | `SEM-NULL` |
| `SEM-DRILL-ACROSS` | `no-group` | two totals paired in one row | `successful` | — | — |
| `SEM-DRILL-ACROSS` | `branch-filter` | a filter on one fact leaves the other alone (DA3) | `successful` | — | — |
| `SEM-DRILL-ACROSS` | `two-grains` | order lines against shipment lines split from them | `successful` | — | `SEM-FANOUT` |
| `SEM-DRILL-ACROSS` | `neither-fact` | a filter on the customer that leaves neither fact | `empty` | — | — |
| `SEM-DRILL-ACROSS` | `two-branch-aggregate` | SUM over properties of two facts | `rejected` | — | — |
| `SEM-DRILL-ACROSS` | `two-branch-filter` | a filter that compares two facts | `rejected` | — | — |
| `SEM-DRILL-ACROSS` | `key-of-one-branch` | a key that only one fact reaches | `rejected` | — | — |
| `SEM-DRILL-ACROSS` | `undeclared-branches` | the same question without declared branches | `successful` | — | `SEM-FANOUT` |
| `SEM-DRILL-ACROSS` | `not-conformed` | a shared dimension that is not declared conformed | `rejected` | — | — |
| `SEM-DRILL-ACROSS` | `current-region` | both facts by the region of the customer at τ | `successful` | — | `SEM-VALIDITY` |
| `SEM-DRILL-ACROSS` | `ranked` | customers ranked by a drill-across rate | `successful` | refused with a typed error | `SEM-RANKING` |
| `SEM-PATHPRED` | `exists` | customers with some large order | `successful` | — | — |
| `SEM-PATHPRED` | `forall` | customers whose every order is large | `successful` | — | — |
| `SEM-PATHPRED` | `not-exists` | customers with no return in the period | `successful` | — | — |
| `SEM-PATHPRED` | `not-forall` | customers with some order that is not large, or none | `successful` | — | — |
| `SEM-PATHPRED` | `no-witness` | FORALL over a customer without orders is false | `successful` | — | — |
| `SEM-PATHPRED` | `outer-reference` | a path compared with a value of its start | `successful` | — | — |
| `SEM-PATHPRED` | `no-start-qualifies` | no customer satisfies the path | `empty` | — | — |
| `SEM-PATHPRED` | `alias-clash` | a path alias that hides an outer one | `rejected` | — | — |
| `SEM-PATHPRED` | `vacuous` | FORALL that is true over no orders | `successful` | no construct | — |
| `SEM-NULL` | `exists-unknown` | EXISTS ignores an unknown position | `successful` | — | `SEM-PATHPRED` |
| `SEM-NULL` | `forall-unknown` | an unknown position counts against FORALL | `successful` | — | `SEM-PATHPRED` |
| `SEM-NULL` | `comparison-unknown` | a NULL measure passes neither a test nor its negation | `successful` | — | — |
| `SEM-NULL` | `is-null` | order lines that were never shipped | `successful` | — | — |
| `SEM-NULL` | `equals-null` | a comparison with NULL | `rejected` | — | — |
| `SEM-TEMPORAL-MODE` | `exists-eventually` | some delivery trace reaches an exception | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `forall-eventually` | every delivery trace reaches the arrival | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `exists-globally` | some trace stays on time throughout | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `forall-globally` | every trace stays on time throughout | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `next` | the event right after the start | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `until` | in transit until delivered; never delivered is false | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `once` | an exception happened before this event | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `previously` | the event right before this one | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `since` | on time since the last scan | `successful` | — | — |
| `SEM-TEMPORAL-MODE` | `mode-after-strategy` | the mode reads only the shortest path | `successful` | — | `SEM-STRATEGY` |
| `SEM-TEMPORAL-MODE` | `past-without-time` | ONCE over a path that is not time-ordered | `rejected` | — | — |
| `SEM-TEMPORAL-MODE` | `forall-since` | FORALL with SINCE | `rejected` | — | — |
| `SEM-TEMPORAL-MODE` | `composed-repeat` | a mode over a hop followed by a repetition | `successful` | refused with a typed error | `SEM-REPEAT` |
| `SEM-MONITOR` | `undetermined` | a shipment not yet delivered, log open | `successful` | no construct | — |
| `SEM-MONITOR` | `deadline-expired` | a shipment past its deadline | `successful` | no construct | — |
| `SEM-REPEAT` | `ancestors` | every ancestor of a category in a ragged hierarchy | `successful` | — | — |
| `SEM-REPEAT` | `exact-depth` | ancestors exactly two levels up | `successful` | — | — |
| `SEM-REPEAT` | `zero-iterations` | min = 0 keeps the start itself | `successful` | — | — |
| `SEM-REPEAT` | `cycle-simple` | a cycle under SIMPLE ends before a revisit | `successful` | — | — |
| `SEM-REPEAT` | `cycle-trail` | TRAIL may revisit a node, not an edge | `successful` | — | — |
| `SEM-REPEAT` | `walk-bounded` | WALK counts every bounded walk | `successful` | — | — |
| `SEM-REPEAT` | `roll-up` | revenue rolled up to every ancestor category, each sale once per ancestor | `successful` | — | `SEM-AGGREGATE`, `SEM-FANOUT` |
| `SEM-REPEAT` | `bounds` | min greater than max | `rejected` | — | — |
| `SEM-REPEAT` | `nested` | a repetition inside a repetition | `rejected` | — | — |
| `SEM-REPEAT` | `walk-unbounded` | WALK without a bound | `rejected` | — | — |
| `SEM-REPEAT` | `depth` | levels to the top of the hierarchy | `successful` | refused with a typed error | `SEM-AGGREGATE` |
| `SEM-REPEAT` | `two-hop-body` | a repeated pattern of two hops | `successful` | refused with a typed error | — |
| `SEM-REPEAT` | `hierarchy-at-instant` | the hierarchy as it stood at τ | `successful` | refused with a typed error | `SEM-VALIDITY` |
| `SEM-STRATEGY` | `shortest-tie` | a tie on length is broken by the entity keys | `successful` | — | — |
| `SEM-STRATEGY` | `k-shortest` | the two shortest paths | `successful` | — | — |
| `SEM-STRATEGY` | `all` | every path | `successful` | — | — |
| `SEM-STRATEGY` | `lightest-unweighted` | MIN_WEIGHT over hops that count 1 | `successful` | — | — |
| `SEM-STRATEGY` | `k-zero` | K_SHORTEST(0) | `rejected` | — | — |
| `SEM-STRATEGY` | `lightest-weighted` | the lightest path over a weighted bridge | `successful` | refused with a typed error | — |
| `SEM-PROMOTE` | `promoted-measure` | the carrier of the shortest route, grouped by | `successful` | refused with a typed error | `SEM-STRATEGY`, `SEM-AGGREGATE` |
| `SEM-SIGNATURE` | `prefix` | traces that begin with a given sequence of events | `successful` | refused with a typed error | — |
| `SEM-GRAPH-ALGORITHM` | `degree` | the number of products of each supplier | `successful` | refused with a typed error | — |
| `SEM-GRAPH-ALGORITHM` | `reachable` | whether one category lies under another | `successful` | refused with a typed error | — |
| `SEM-BANDS` | `aggregate-in-where` | an aggregate in Where | `rejected` | — | — |
| `SEM-BANDS` | `window-in-where` | a window value in Where | `rejected` | — | — |
| `SEM-BANDS` | `property-in-having` | a property in Having | `rejected` | — | — |
| `SEM-BANDS` | `path-in-having` | a path predicate in Having | `rejected` | — | — |
| `SEM-BANDS` | `window-in-having` | a window value in Having | `rejected` | — | — |
| `SEM-BANDS` | `aggregate-in-qualify` | an aggregate in Qualify | `rejected` | — | — |
| `SEM-BANDS` | `path-in-qualify` | a path predicate in Qualify | `rejected` | — | — |
| `SEM-RANKING` | `top-per-group` | the largest order of each customer | `successful` | — | — |
| `SEM-RANKING` | `rank-ties` | RANK leaves a gap after a tie | `successful` | — | — |
| `SEM-RANKING` | `running-total` | a total over a partition | `successful` | — | — |
| `SEM-RANKING` | `previous-value` | the previous period, NULL for the first | `successful` | — | — |
| `SEM-RANKING` | `rank-of-aggregate` | regions ranked by revenue | `successful` | — | `SEM-AGGREGATE` |
| `SEM-RANKING` | `consumed-alias` | an order key the aggregation consumed | `rejected` | — | — |
| `SEM-RANKING` | `rank-without-order` | a rank that states no order | `rejected` | — | — |
| `SEM-RANKING` | `no-groups` | the rows cut into zero groups | `rejected` | fails in the backend | — |
| `SEM-ALGEBRA` | `union` | customers who bought or returned, each once | `successful` | — | — |
| `SEM-ALGEBRA` | `intersect` | customers who bought and returned | `successful` | — | — |
| `SEM-ALGEBRA` | `except` | customers who bought and never returned | `successful` | — | — |
| `SEM-ALGEBRA` | `join` | two questions joined on their key | `successful` | — | — |
| `SEM-ALGEBRA` | `disjoint` | the intersection of two disjoint questions | `empty` | — | — |
| `DIS-ANCHORS` | `connected` | three types that meet at one fact | `successful` | — | — |
| `DIS-ANCHORS` | `roles` | one date type under two declared roles | `successful` | — | — |
| `DIS-ANCHORS` | `unconnected` | a type nothing connects to the others | `rejected` | — | — |
| `DIS-ANCHORS` | `too-far` | two types farther apart than the hop bound | `rejected` | — | — |
| `DIS-ANCHORS` | `missing-role` | one type twice without roles | `rejected` | — | — |
| `DIS-ANCHORS` | `too-many` | more anchors than the bound | `rejected` | — | — |
| `DIS-VOCABULARY` | `six-vocabularies` | the six vocabularies and their sizes | `successful` | — | — |
| `DIS-VOCABULARY` | `no-edges` | a model without edges: vocabularies, and no anchor set | `successful` | — | — |
| `DIS-VOCABULARY` | `grounded-utterance` | the vocabulary a question touches | `successful` | refused with a typed error | — |
| `DIS-ENUMERATION` | `prefix` | the first questions, with `complete = false` | `successful` | — | — |
| `DIS-ENUMERATION` | `exhausted` | a bounded domain listed whole, with `complete = true` | `successful` | no construct | — |
| `DIS-ENUMERATION` | `one-anchor` | a request with one anchor | `rejected` | — | — |
| `DIS-ENUMERATION` | `semi-additive-sum` | the SUM of a level with one period pinned is listed | `successful` | no construct | `DIS-ADDITIVITY` |
| `DIS-ENUMERATION` | `non-additive-average` | the AVG of a price is listed with its warning | `successful` | no construct | `DIS-ADDITIVITY` |
| `DIS-ADDITIVITY` | `additive` | SUM of an additive measure is offered (AD1) | `successful` | — | — |
| `DIS-ADDITIVITY` | `non-additive` | SUM of a unit price is absent, MIN and MAX are there (AD3, AD4) | `successful` | — | — |
| `DIS-ADDITIVITY` | `semi-additive` | SUM of a level over time is absent, AVG is there (AD2, AD4) | `successful` | — | — |
| `DIS-ADDITIVITY` | `factless` | a fact without measures offers counts only | `successful` | — | — |
| `DIS-ADDITIVITY` | `bronze` | a raw type is not offered as a key | `successful` | — | — |
| `DIS-ADDITIVITY` | `conformed` | a shared dimension splits two facts into branches | `successful` | — | `DIS-ENUMERATION` |
| `DIS-RUN-QUESTION` | `measure-by-key` | a measure by a key, under a filter | `successful` | — | — |
| `DIS-RUN-QUESTION` | `shared-instance` | an instance reached twice counts once | `successful` | — | — |
| `DIS-RUN-QUESTION` | `versioned` | a question over a versioned customer | `successful` | refused with a typed error | — |
| `DIS-RUN-QUESTION` | `two-facts` | a question over sales and returns | `successful` | refused with a typed error | — |
| `DIS-RUN-QUESTION` | `two-facts-near` | the same, when the shared dimension is also declared for a fact outside the hop bound | `successful` | refused with a typed error | — |
| `DIS-RULES` | `suppressed` | a period grain withholds SUM and offers an average | `successful` | — | — |
| `DIS-RULES` | `hierarchy` | a hierarchy offers a roll-up | `successful` | — | — |
| `DIS-RULES` | `degenerate` | an order number is offered as a key | `successful` | — | — |
| `DIS-RULES` | `runnable` | a suggestion that runs as it is | `successful` | no construct | `DIS-RUN-QUESTION` |
| `DIS-EXPLORE` | `neighbours` | the neighbours of a question that can be run, no other | `successful` | — | — |
| `DIS-EXPLORE` | `unplanned` | a neighbour that adds a condition on the path | `successful` | no construct | — |
| `DIS-SWEEP` | `threshold` | a threshold swept over three values | `successful` | — | — |
| `DIS-SWEEP` | `outside-domain` | a text among the values of a number | `rejected` | — | — |
| `DIS-SWEEP` | `instants` | one question at three reference instants | `successful` | refused with a typed error | — |
| `DIS-RELATED` | `order` | findings in order of distance | `successful` | — | — |
| `DIS-RELATED` | `none-near` | no finding within the radius | `empty` | — | — |
| `DIS-RELATED` | `default-configuration` | the same request with the default registry | `successful` | refused with a typed error | — |
| `NL-GROUNDING` | `one-reading` | a question with one complete reading | `successful` | — | — |
| `NL-GROUNDING` | `synonym` | a word that is not the name of the property | `successful` | — | — |
| `NL-GROUNDING` | `no-rows` | a clear question whose answer has no rows | `empty` | — | — |
| `NL-GROUNDING` | `unknown-term` | a question about something the model lacks | `uninterpretable` | — | — |
| `NL-GROUNDING` | `forbidden-sum` | “total unit price”: a price cannot be summed | `rejected` | — | — |
| `NL-GROUNDING` | `average-price` | “average unit price”: valid, and this build does not offer it | `successful` | refused with a typed error | — |
| `NL-GROUNDING` | `versioned-dimension` | “revenue by region”: the region belongs to a versioned dimension | `successful` | refused with a typed error | — |
| `NL-VALUES` | `stated-value` | a value that is stated is applied and shown | `successful` | — | — |
| `NL-VALUES` | `two-values` | “Main or Port”: two values for one property | `successful` | refused with a typed error | — |
| `NL-CONFIRMATION` | `picked` | the option picked is the one that runs | `successful` | — | — |
| `NL-AMBIGUITY` | `route` | “units each carrier handled”: of who carried, or of who scanned | `ambiguous` | — | — |
| `NL-AMBIGUITY` | `same-answer` | two readings with the same answer | `successful` | — | — |
| `NL-AMBIGUITY` | `measure` | “how are customers doing”: several measures | `ambiguous` | no construct | — |
| `NL-AMBIGUITY` | `role` | “the date on the order”: ordered or promised | `ambiguous` | — | — |
| `NL-AMBIGUITY` | `fact` | a question that two facts answer | `ambiguous` | no construct | — |
| `NL-UNDERSPECIFIED` | `authorised-default` | “the freight cost of each warehouse”: the total, by a default that is disclosed | `successful` | — | — |
| `NL-UNDERSPECIFIED` | `missing-period` | “sales in the period” without a user, no period given | `underspecified` | — | — |
| `NL-UNDERSPECIFIED` | `missing-measure` | “and in the South?”: no word stands for the measure | `underspecified` | no construct | — |
| `NL-TEMPORAL` | `year-to-date` | “this year” | `successful` | refused with a typed error | — |
| `NL-TEMPORAL` | `always` | “has always been on time” | `successful` | refused with a typed error | — |
| `NL-COMPOSED` | `and-also` | products that sold and were also returned | `successful` | refused with a typed error | — |
| `NL-QUERY-TOOL` | `one-question` | a clear question to the tool | `successful` | — | — |
| `NL-QUERY-TOOL` | `one-type` | “how many customers are there” | `successful` | refused with a typed error | — |
| `NL-CORRELATE` | `two-answers` | sales and returns, asked apart and joined | `successful` | — | — |
| `NL-CORRELATE` | `not-conformed` | units carried and scans reported, by a carrier that is not conformed for both | `rejected` | — | — |
| `NL-CORRELATE` | `one-is-a-job` | two answers, one of which runs as a job | `successful` | refused with a typed error | — |
| `NL-PLAN` | `available-tools` | a question that the available tools answer | `successful` | — | — |
| `NL-PLAN` | `one-step-fails` | two steps, one of which fails: a partial answer that says so | `successful` | — | `NL-QUERY-TOOL` |
| `NL-PLAN` | `joined-steps` | two questions whose answers a third step joins | `successful` | — | `NL-QUERY-TOOL`, `NL-CORRELATE` |
| `NL-PLAN` | `follow-suggestion` | a question, and then a question suggested from it | `successful` | no construct | — |

<!-- END GENERATED -->
