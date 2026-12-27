# DGM Analytical Benchmark: results

The recorded runs of DGM-AB (issue #207). What the outcomes, the verdicts and the
rates mean, and what counts as evidence, is in the [protocol](dgm-benchmark.md).

**Read these limits first.**

- **Two tracks.** SEM has 136 cases and DIS has 37, one for each need of the
  matrix. They are never added up. NL is closed. Nothing here says how well a
  question in words is understood: where a tool of DIS starts from a result of
  `dgm_query`, the language model is scripted.
- **A small dataset.** The queries run on the
  [hand-written shop](dgm-benchmark-data.md), which has eight order lines. It is
  made of difficult situations and shows whether an answer is right. It says
  nothing about volume, speed or realistic distributions: that needs the dataset
  of #204.
- **One case for each need.** A rate counts needs. It is not the share of real
  questions that would be answered.
- **One author.** The same author wrote the cases, the oracle and the adapter.
  Where the runtime does not confirm an answer, a second derivation does, in plain
  SQL or on paper (`tests/dgm_ab/test_corpus.py`).

## How a case is run

The expected answer comes from `tests/dgm_ab/oracle.py`, which uses the standard
library only. The runtime has no parser for the notation of §5.1, so
`tests/dgm_ab/sem_runtime.py` writes each query again with the constructs of
`sqldim`. The adapter does not read what is expected, says `unsupported` when no
construct states the query, and turns a message into the name of a rule by one
table that does not know the case.

In DIS the expected answer comes from `tests/dgm_ab/space.py`, which describes the
declared model a second time, by hand, and computes anchor sets, vocabularies and
moves from it. `tests/dgm_ab/dis_runtime.py` calls the contract tools and reads a
table out of each result; the case names its columns.

A case that ends badly stays as it was written, and so does its row of the matrix.

```bash
PYTHONPATH=. python -m tests.dgm_ab.corpus --write  # corpora/sem.jsonl, dis.jsonl
PYTHONPATH=. python -m tests.dgm_ab.run SEM DIS     # reports/*.json and this page
```

A run is of a commit, so it is refused while a tracked file is modified. A test
runs the corpus again and fails when a verdict is no longer the recorded one.

## What the first run of SEM found

The tables below are of the last recorded run. This list is of the first, and says what
was fixed since.

- **Two wrong answers without a warning. Fixed (#294).** `as_of(τ)` did not choose the
  version of an Anchor on a dimension with history: every version was read. AB-SEM-033
  listed C1 in two regions, and C6 after it left. In AB-SEM-066 an old version of C1
  passed a condition that C1 does not satisfy.
- **One cause behind five errors of ranking. Fixed (#296).** In AB-SEM-123 to 127 the
  aggregate is called `revenue`, like the column it sums. In a window, DuckDB read the
  column and not the aggregate. When that column was a GroupBy key, the answer was
  wrong and there was no error: the corpus has no case for it, a test of the runtime
  does.
- **An instant over tables without validity. Fixed (#300).** AB-SEM-041 and AB-SEM-062
  failed in DuckDB, because the validity columns were asked of a fact that has none.
  Both were gaps that the matrix declared.
- **Two rules that only DuckDB enforced.** A number compared with a text (AB-SEM-007) is
  not rejected before the query runs, and the matrix declares the gap. An alias that
  the aggregation consumed (AB-SEM-128) is, **since #296**.
- **One refusal of the wrong kind. Fixed (#297).** `K_SHORTEST(0)` is an invalid query, and
  it was reported as a feature that is missing (AB-SEM-110).

Outside the corpus, writing the adapter showed one more, **fixed since (#295)**:
`COUNT(o)` over a fan-out counted the rows and not the distinct `o`. The adapter used
`COUNT(o.order_line_id)` in the first run. AB-SEM-016 and AB-SEM-018 now use the
literal form.

The corpus itself missed one: `as_of(τ)` was ignored inside a `PathPred`, so an edge
that had ended still satisfied a condition. **Fixed (#300)**, and AB-SEM-134 was added
for it. AB-SEM-135 was added with it, as a declared gap: a join read at an instant of
its own. AB-SEM-136 came with #296, also as a declared gap: `RANK() OVER ()` states no
order, and gives 1 to every row instead of being rejected. The first run had 133
cases.

## What the first run of DIS found

Three cases ended badly: two that the matrix calls supported, and one that it declared
as a silent gap. This list says what was fixed since.

- **Two facts joined row to row, without a warning. Fixed (#305).** AB-DIS-037 asks for the revenue
  and the refunds of each brand. Product is conformed for both facts, so each must be
  summed on its own (§5.2.2). The answer left out the lines of a product that nobody
  returned: 90.00 instead of 90.30 for one brand. The declaration of Product also names
  a third fact, `InventorySnapshot`, which is outside `N_𝒜` within two hops. §3.4.6
  kept an annotation only if every type it names was inside, so the declaration was
  dropped and nothing separated the two facts. `dgm_query` searches within two hops, so
  a question in words could be offered this reading. An annotation now goes with its
  subject (ADR 0028), and the question is refused, as it is with three hops.
- **An average that is not offered.** For a period grain, §7.4 withholds SUM and offers
  LATEST, AVG and Q_delta. The recommender leaves AVG out (AB-DIS-025).
- **A list that never ends.** `dgm_what_can_i_answer` reports `complete = true` when the
  domain is exhausted. Two types without a property already have 2^16 conditions, and
  the tool lists 200 questions at most, so it cannot happen (AB-DIS-011).

One more, outside the corpus: a sweep over `as_of` on a question that the runtime can
run is answered `INVALID_ARGUMENTS`, as if the request were wrong. §8.15 has `as_of`
among the parameters. AB-DIS-033 does not reach that answer, because its source question
is refused first.

<!-- BEGIN GENERATED: tests/dgm_ab/run.py report -->

| What | Which |
|---|---|
| Run | `sem-54c7f5ac5e0b`, 2026-12-27 |
| Runtime | sqldim 2.0.1, commit `54c7f5ac5e0b` |
| Specification | 0.26, `e0b449b728ca` |
| Corpus | 3, `d1d20251abb8` |
| Dataset | shop-1, `deb0d82d7012` |
| DuckDB, Python | 2.0.1, 3.12.15 |

## sqldim, track SEM, run sem-54c7f5ac5e0b

136 cases run, 0 not run. Coverage: 17 of 25 (68.0%) capabilities in scope.

| Rates | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| all | 80 of 80 (100.0%) | 0 of 80 (0.0%) | 29 of 29 (100.0%) | 1 of 32 (3.1%) | 80 of 81 (98.8%) | 54 of 54 (100.0%) | 1 of 27 (3.7%) | 1 of 136 (0.7%) |

| Family | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| model | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 1 of 1 (100.0%) | 0 of 3 (0.0%) | 4 of 4 (100.0%) | 2 of 2 (100.0%) | 0 of 2 (0.0%) | 1 of 7 (14.3%) |
| aggregation | 12 of 12 (100.0%) | 0 of 12 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 12 of 12 (100.0%) | 7 of 7 (100.0%) | 0 of 3 (0.0%) | 0 of 19 (0.0%) |
| time | 13 of 13 (100.0%) | 0 of 13 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 13 of 13 (100.0%) | 12 of 12 (100.0%) | 0 of 8 (0.0%) | 0 of 25 (0.0%) |
| drill-across | 9 of 9 (100.0%) | 0 of 9 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 9 of 9 (100.0%) | 5 of 5 (100.0%) | 0 of 1 (0.0%) | 0 of 14 (0.0%) |
| paths | 32 of 32 (100.0%) | 0 of 32 (0.0%) | 8 of 8 (100.0%) | 0 of 8 (0.0%) | 32 of 32 (100.0%) | 20 of 20 (100.0%) | 0 of 12 (0.0%) | 0 of 52 (0.0%) |
| query structure | 10 of 10 (100.0%) | 0 of 10 (0.0%) | 8 of 8 (100.0%) | 1 of 9 (11.1%) | 10 of 11 (90.9%) | 8 of 8 (100.0%) | 1 of 1 (100.0%) | 0 of 19 (0.0%) |

| Difficulty | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| level 1 | 68 of 68 (100.0%) | 0 of 68 (0.0%) | 29 of 29 (100.0%) | 1 of 32 (3.1%) | 68 of 69 (98.6%) | 48 of 48 (100.0%) | 1 of 21 (4.8%) | 1 of 118 (0.8%) |
| level 2 | 11 of 11 (100.0%) | 0 of 11 (0.0%) | 0 of 0 | 0 of 0 | 11 of 11 (100.0%) | 5 of 5 (100.0%) | 0 of 5 (0.0%) | 0 of 16 (0.0%) |
| level 3 | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 0 | 0 of 0 | 1 of 1 (100.0%) | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 2 (0.0%) |

| Support | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| supported | 80 of 80 (100.0%) | 0 of 80 (0.0%) | 29 of 29 (100.0%) | 0 of 29 (0.0%) | 80 of 80 (100.0%) | 29 of 29 (100.0%) | 0 of 0 | 0 of 109 (0.0%) |
| declared gap | 0 of 0 | 0 of 0 | 0 of 0 | 1 of 3 (33.3%) | 0 of 1 (0.0%) | 25 of 25 (100.0%) | 1 of 27 (3.7%) | 1 of 27 (3.7%) |

| Paths | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| exercises a path | 34 of 34 (100.0%) | 0 of 34 (0.0%) | 8 of 8 (100.0%) | 0 of 8 (0.0%) | 34 of 34 (100.0%) | 21 of 21 (100.0%) | 0 of 13 (0.0%) | 0 of 55 (0.0%) |

| NULL | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| the answer holds a NULL | 6 of 6 (100.0%) | 0 of 6 (0.0%) | 0 of 0 | 0 of 0 | 6 of 6 (100.0%) | 0 of 0 | 0 of 0 | 0 of 6 (0.0%) |

### What was due, and what came

| Due | got `successful` | got `unsupported` | got `rejected` | got `error` | got `empty` |
|---|---|---|---|---|---|
| `successful` | 75 | 0 | 0 | 0 | 0 |
| `unsupported` | 1 | 25 | 0 | 1 | 0 |
| `rejected` | 0 | 0 | 29 | 0 | 0 |
| `empty` | 0 | 0 | 0 | 0 | 5 |

### Cases that did not end as the matrix says

| Case | Need | Verdict | What came |
|---|---|---|---|
| AB-SEM-007 | `SEM-SCHEMA`, ill-typed | `error` | ConversionException: Conversion Error: Could not convert string "many" to DECIMAL(12,2) |
| AB-SEM-136 | `SEM-RANKING`, rank-without-order | `false_success` | 2 rows: North, 391.00, 1; South, 286.40, 1 |

| What | Which |
|---|---|
| Run | `dis-2e41426b1a66`, 2026-12-27 |
| Runtime | sqldim 2.0.1, commit `2e41426b1a66` |
| Specification | 0.26, `e0b449b728ca` |
| Corpus | 1, `e94e9c878bf0` |
| Dataset | shop-1, `deb0d82d7012` |
| DuckDB, Python | 2.0.1, 3.12.15 |

## sqldim, track DIS, run dis-2e41426b1a66

37 cases run, 0 not run. Coverage: 9 of 9 (100.0%) capabilities in scope.

| Rates | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| all | 19 of 21 (90.5%) | 1 of 21 (4.8%) | 6 of 6 (100.0%) | 0 of 6 (0.0%) | 19 of 21 (90.5%) | 15 of 15 (100.0%) | 1 of 10 (10.0%) | 0 of 37 (0.0%) |

| Family | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| question space | 13 of 14 (92.9%) | 1 of 14 (7.1%) | 5 of 5 (100.0%) | 0 of 5 (0.0%) | 13 of 14 (92.9%) | 10 of 10 (100.0%) | 1 of 6 (16.7%) | 0 of 25 (0.0%) |
| recommendation | 6 of 7 (85.7%) | 0 of 7 (0.0%) | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 6 of 7 (85.7%) | 5 of 5 (100.0%) | 0 of 4 (0.0%) | 0 of 12 (0.0%) |

| Difficulty | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| level 1 | 18 of 20 (90.0%) | 1 of 20 (5.0%) | 6 of 6 (100.0%) | 0 of 6 (0.0%) | 18 of 20 (90.0%) | 12 of 12 (100.0%) | 1 of 7 (14.3%) | 0 of 33 (0.0%) |
| level 2 | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 0 | 0 of 0 | 1 of 1 (100.0%) | 3 of 3 (100.0%) | 0 of 3 (0.0%) | 0 of 4 (0.0%) |

| Support | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| supported | 19 of 21 (90.5%) | 1 of 21 (4.8%) | 6 of 6 (100.0%) | 0 of 6 (0.0%) | 19 of 20 (95.0%) | 6 of 6 (100.0%) | 0 of 0 | 0 of 27 (0.0%) |
| declared gap | 0 of 0 | 0 of 0 | 0 of 0 | 0 of 0 | 0 of 1 (0.0%) | 9 of 9 (100.0%) | 1 of 10 (10.0%) | 0 of 10 (0.0%) |

| Paths | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|

| NULL | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| the answer holds a NULL | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 0 | 0 of 0 | 1 of 1 (100.0%) | 0 of 0 | 0 of 0 | 0 of 1 (0.0%) |

### What was due, and what came

| Due | got `successful` | got `rejected` | got `unsupported` | got `empty` |
|---|---|---|---|---|
| `successful` | 19 | 0 | 1 | 0 |
| `rejected` | 0 | 6 | 0 | 0 |
| `unsupported` | 1 | 0 | 9 | 0 |
| `empty` | 0 | 0 | 0 | 1 |

### Wrong answers

| Case | Trial | Rows | Wrong cells | NULLs | Largest absolute error | Largest relative error |
|---|---|---|---|---|---|---|
| AB-DIS-025 | 1 | 1 missing, 0 extra | 0 | 0 lost, 0 added | — | — |
| AB-DIS-037 | 1 | 0 missing, 0 extra | 1 | 0 lost, 0 added | 0.30 | 0.00332226 |

### Cases that did not end as the matrix says

| Case | Need | Verdict | What came |
|---|---|---|---|
| AB-DIS-011 | `DIS-ENUMERATION`, exhausted | `false_refusal` | no construct: a list of a whole domain: the smallest one has 2^16 conditions, and dgm_what_can_i_answer lists 200 questions |
| AB-DIS-025 | `DIS-RULES`, suppressed | `wrong_answer` | 3 rows: withheld, SUM; offered, LATEST; offered, Q_delta |
| AB-DIS-037 | `DIS-RUN-QUESTION`, two-facts-near | `wrong_answer` | 2 rows: Acme, 587.10, 260.90; Bora, 90.00, 30.00 |

<!-- END GENERATED -->
