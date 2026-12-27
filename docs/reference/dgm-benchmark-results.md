# DGM Analytical Benchmark: results

The recorded runs of DGM-AB (issue #207). What the outcomes, the verdicts and the
rates mean, and what counts as evidence, is in the [protocol](dgm-benchmark.md).

**Read these limits first.**

- **One track.** Only SEM has a corpus: 134 formal queries, one for each need of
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
- **One cause behind five errors of ranking (#296).** In AB-SEM-123 to 127 the aggregate is
  called `revenue`, like the column it sums. In a window, DuckDB then reads the
  column and not the aggregate. The same queries are right when the aggregate has a
  name that no column has.
- **An instant over tables without validity. Fixed (#300).** AB-SEM-041 and AB-SEM-062
  failed in DuckDB, because the validity columns were asked of a fact that has none.
  Both were gaps that the matrix declared.
- **Two rules that only DuckDB enforces.** A number compared with a text
  (AB-SEM-007) and an alias that the aggregation consumed (AB-SEM-128) are not
  rejected before the query runs. The matrix declares both gaps.
- **One refusal of the wrong kind (#297).** `K_SHORTEST(0)` is an invalid query, and it is
  reported as a feature that is missing (AB-SEM-110).

Outside the corpus, writing the adapter showed one more, **fixed since (#295)**:
`COUNT(o)` over a fan-out counted the rows and not the distinct `o`. The adapter used
`COUNT(o.order_line_id)` in the first run. AB-SEM-016 and AB-SEM-018 now use the
literal form.

The corpus itself missed one: `as_of(τ)` was ignored inside a `PathPred`, so an edge
that had ended still satisfied a condition. **Fixed (#300)**, and AB-SEM-134 was added
for it. The first run had 133 cases.

<!-- BEGIN GENERATED: tests/dgm_ab/run.py report -->

| What | Which |
|---|---|
| Run | `sem-0e38d6e250c0`, 2026-12-26 |
| Runtime | sqldim 2.0.1, commit `0e38d6e250c0` |
| Specification | 0.26, `e0b449b728ca` |
| Corpus | 1, `524e38bfbffb` |
| Dataset | shop-1, `deb0d82d7012` |
| DuckDB, Python | 2.0.1, 3.12.15 |

## sqldim, track SEM, run sem-0e38d6e250c0

133 cases run, 0 not run. Coverage: 17 of 25 (68.0%) capabilities in scope.

| Rates | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| all | 72 of 77 (93.5%) | 0 of 77 (0.0%) | 27 of 28 (96.4%) | 0 of 31 (0.0%) | 72 of 72 (100.0%) | 51 of 52 (98.1%) | 0 of 28 (0.0%) | 9 of 133 (6.8%) |

| Family | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| model | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 1 of 1 (100.0%) | 0 of 3 (0.0%) | 4 of 4 (100.0%) | 2 of 2 (100.0%) | 0 of 2 (0.0%) | 1 of 7 (14.3%) |
| aggregation | 12 of 12 (100.0%) | 0 of 12 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 12 of 12 (100.0%) | 7 of 7 (100.0%) | 0 of 3 (0.0%) | 0 of 19 (0.0%) |
| time | 11 of 11 (100.0%) | 0 of 11 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 11 of 11 (100.0%) | 11 of 11 (100.0%) | 0 of 8 (0.0%) | 1 of 23 (4.3%) |
| drill-across | 8 of 8 (100.0%) | 0 of 8 (0.0%) | 4 of 4 (100.0%) | 0 of 4 (0.0%) | 8 of 8 (100.0%) | 5 of 5 (100.0%) | 0 of 2 (0.0%) | 1 of 14 (7.1%) |
| paths | 32 of 32 (100.0%) | 0 of 32 (0.0%) | 7 of 8 (87.5%) | 0 of 8 (0.0%) | 32 of 32 (100.0%) | 19 of 20 (95.0%) | 0 of 12 (0.0%) | 0 of 52 (0.0%) |
| query structure | 5 of 10 (50.0%) | 0 of 10 (0.0%) | 7 of 7 (100.0%) | 0 of 8 (0.0%) | 5 of 5 (100.0%) | 7 of 7 (100.0%) | 0 of 1 (0.0%) | 6 of 18 (33.3%) |

| Difficulty | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| level 1 | 64 of 68 (94.1%) | 0 of 68 (0.0%) | 27 of 28 (96.4%) | 0 of 31 (0.0%) | 64 of 64 (100.0%) | 45 of 46 (97.8%) | 0 of 20 (0.0%) | 6 of 116 (5.2%) |
| level 2 | 7 of 8 (87.5%) | 0 of 8 (0.0%) | 0 of 0 | 0 of 0 | 7 of 7 (100.0%) | 5 of 5 (100.0%) | 0 of 7 (0.0%) | 3 of 15 (20.0%) |
| level 3 | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 0 | 0 of 0 | 1 of 1 (100.0%) | 1 of 1 (100.0%) | 0 of 1 (0.0%) | 0 of 2 (0.0%) |

| Support | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| supported | 72 of 77 (93.5%) | 0 of 77 (0.0%) | 27 of 28 (96.4%) | 0 of 28 (0.0%) | 72 of 72 (100.0%) | 27 of 28 (96.4%) | 0 of 0 | 5 of 105 (4.8%) |
| declared gap | 0 of 0 | 0 of 0 | 0 of 0 | 0 of 3 (0.0%) | 0 of 0 | 24 of 24 (100.0%) | 0 of 28 (0.0%) | 4 of 28 (14.3%) |

| Paths | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| exercises a path | 33 of 33 (100.0%) | 0 of 33 (0.0%) | 7 of 8 (87.5%) | 0 of 8 (0.0%) | 33 of 33 (100.0%) | 20 of 21 (95.2%) | 0 of 13 (0.0%) | 0 of 54 (0.0%) |

| NULL | `valid_recall` | `false_refusal` | `invalid_rejection` | `false_success` | `answer_precision` | `refusal_accuracy` | `wrong_on_gap` | `error` |
|---|---|---|---|---|---|---|---|---|
| the answer holds a NULL | 5 of 6 (83.3%) | 0 of 6 (0.0%) | 0 of 0 | 0 of 0 | 5 of 5 (100.0%) | 0 of 0 | 0 of 0 | 1 of 6 (16.7%) |

### What was due, and what came

| Due | got `successful` | got `unsupported` | got `rejected` | got `error` | got `empty` |
|---|---|---|---|---|---|
| `successful` | 67 | 0 | 0 | 5 | 0 |
| `unsupported` | 0 | 24 | 0 | 4 | 0 |
| `rejected` | 0 | 1 | 27 | 0 | 0 |
| `empty` | 0 | 0 | 0 | 0 | 5 |

### Cases that did not end as the matrix says

| Case | Need | Verdict | What came |
|---|---|---|---|
| AB-SEM-007 | `SEM-SCHEMA`, ill-typed | `error` | ConversionException: Conversion Error: Could not convert string "many" to DECIMAL(12,2) |
| AB-SEM-041 | `SEM-VALIDITY`, undated-hop | `error` | BinderException: Binder Error: Table "s" does not have a column named "valid_from" |
| AB-SEM-062 | `SEM-DRILL-ACROSS`, current-region | `error` | BinderException: Binder Error: Table "r" does not have a column named "valid_from" |
| AB-SEM-110 | `SEM-STRATEGY`, k-zero | `misreported` | UnsupportedConstruct: K_SHORTEST needs k ≥ 1 (§3.3), got 0 |
| AB-SEM-123 | `SEM-RANKING`, top-per-group | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-124 | `SEM-RANKING`, rank-ties | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-125 | `SEM-RANKING`, running-total | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-126 | `SEM-RANKING`, previous-value | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-127 | `SEM-RANKING`, rank-of-aggregate | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |
| AB-SEM-128 | `SEM-RANKING`, consumed-alias | `error` | BinderException: Binder Error: column "revenue" must appear in the GROUP BY clause or must be part of an aggregate function. |

<!-- END GENERATED -->
