# DGM Analytical Benchmark: results

The recorded runs of DGM-AB (issue #207). What the outcomes, the verdicts and the
rates mean, and what counts as evidence, is in the [protocol](dgm-benchmark.md).

**Read these limits first.**

- **One track.** Only SEM has a corpus: 136 formal queries, one for each need of
  the matrix. DIS has none yet, and NL is closed. Nothing here says how well a
  question in words is understood.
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

A case that ends badly stays as it was written, and so does its row of the matrix.

```bash
PYTHONPATH=. python -m tests.dgm_ab.corpus --write  # corpora/sem.jsonl
PYTHONPATH=. python -m tests.dgm_ab.run SEM         # reports/sem.json and this page
```

A run is of a commit, so it is refused while a tracked file is modified. A test
runs the corpus again and fails when a verdict is no longer the recorded one.

## What the first run found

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

<!-- BEGIN GENERATED: tests/dgm_ab/run.py report -->

| What | Which |
|---|---|
| Run | `sem-1999d79620a4`, 2026-12-27 |
| Runtime | sqldim 2.0.1, commit `1999d79620a4` |
| Specification | 0.26, `e0b449b728ca` |
| Corpus | 2, `2d842a350ac2` |
| Dataset | shop-1, `deb0d82d7012` |
| DuckDB, Python | 2.0.1, 3.12.15 |

## sqldim, track SEM, run sem-1999d79620a4

135 cases run, 0 not run. Coverage: 17 of 25 (68.0%) capabilities in scope.

| Rates | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| all | 75 of 80 (93.8%) | 0 of 80 (0.0%) | 27 of 28 (96.4%) | 0 of 31 (0.0%) | 75 of 75 (100.0%) | 52 of 53 (98.1%) | 0 of 27 (0.0%) | 7 of 135 (5.2%) |

| Family | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| model | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 1 of 1 (100.0%) | 0 of 3 (0.0%) | 4 of 4 (100.0%) | 2 of 2 (100.0%) | 0 of 2 (0.0%) | 1 of 7 (14.3%) |
| aggregation | 12 of 12 (100.0%) | 0 of 12 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 12 of 12 (100.0%) | 7 of 7 (100.0%) | 0 of 3 (0.0%) | 0 of 19 (0.0%) |
| time | 13 of 13 (100.0%) | 0 of 13 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 13 of 13 (100.0%) | 12 of 12 (100.0%) | 0 of 8 (0.0%) | 0 of 25 (0.0%) |
| drill-across | 9 of 9 (100.0%) | 0 of 9 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 9 of 9 (100.0%) | 5 of 5 (100.0%) | 0 of 1 (0.0%) | 0 of 14 (0.0%) |
| paths | 32 of 32 (100.0%) | 0 of 32 (0.0%) | 7 of 8 (87.5%) | 0 of 8 (0.0%) | 32 of 32 (100.0%) | 19 of 20 (95.0%) | 0 of 12 (0.0%) | 0 of 52 (0.0%) |
| query structure | 5 of 10 (50.0%) | 0 of 10 (0.0%) | 7 of 7 (100.0%) | 0 of 8 (0.0%) | 5 of 5 (100.0%) | 7 of 7 (100.0%) | 0 of 1 (0.0%) | 6 of 18 (33.3%) |

| Difficulty | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| level 1 | 64 of 68 (94.1%) | 0 of 68 (0.0%) | 27 of 28 (96.4%) | 0 of 31 (0.0%) | 64 of 64 (100.0%) | 46 of 47 (97.9%) | 0 of 21 (0.0%) | 6 of 117 (5.1%) |
| level 2 | 10 of 11 (90.9%) | 0 of 11 (0.0%) | 0 of 0 | 0 of 0 | 10 of 10 (100.0%) | 5 of 5 (100.0%) | 0 of 5 (0.0%) | 1 of 16 (6.2%) |
| level 3 | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 0 | 0 of 0 | 1 of 1 (100.0%) | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 2 (0.0%) |

| Support | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| supported | 75 of 80 (93.8%) | 0 of 80 (0.0%) | 27 of 28 (96.4%) | 0 of 28 (0.0%) | 75 of 75 (100.0%) | 27 of 28 (96.4%) | 0 of 0 | 5 of 108 (4.6%) |
| declared gap | 0 of 0 | 0 of 0 | 0 of 0 | 0 of 3 (0.0%) | 0 of 0 | 25 of 25 (100.0%) | 0 of 27 (0.0%) | 2 of 27 (7.4%) |

| Paths | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| exercises a path | 34 of 34 (100.0%) | 0 of 34 (0.0%) | 7 of 8 (87.5%) | 0 of 8 (0.0%) | 34 of 34 (100.0%) | 20 of 21 (95.2%) | 0 of 13 (0.0%) | 0 of 55 (0.0%) |

| NULL | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| the answer holds a NULL | 5 of 6 (83.3%) | 0 of 6 (0.0%) | 0 of 0 | 0 of 0 | 5 of 5 (100.0%) | 0 of 0 | 0 of 0 | 1 of 6 (16.7%) |

### What was due, and what came

| Due | got `successful` | got `unsupported` | got `rejected` | got `error` | got `empty` |
|---|---|---|---|---|---|
| `successful` | 70 | 0 | 0 | 5 | 0 |
| `unsupported` | 0 | 25 | 0 | 2 | 0 |
| `rejected` | 0 | 1 | 27 | 0 | 0 |
| `empty` | 0 | 0 | 0 | 0 | 5 |

### Cases that did not end as the matrix says

| Case | Need | Verdict | What came |
|---|---|---|---|
| AB-SEM-007 | `SEM-SCHEMA`, ill-typed | `error` | ConversionException: Conversion Error: Could not convert string "many" to DECIMAL(12,2) |
| AB-SEM-110 | `SEM-STRATEGY`, k-zero | `misreported` | UnsupportedConstruct: K_SHORTEST needs k ≥ 1 (§3.3), got 0 |
| AB-SEM-123 | `SEM-RANKING`, top-per-group | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-124 | `SEM-RANKING`, rank-ties | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-125 | `SEM-RANKING`, running-total | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-126 | `SEM-RANKING`, previous-value | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-127 | `SEM-RANKING`, rank-of-aggregate | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-128 | `SEM-RANKING`, consumed-alias | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |

<!-- END GENERATED -->
