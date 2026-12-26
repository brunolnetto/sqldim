# DGM Analytical Benchmark: results

The recorded runs of DGM-AB (issue #207). What the outcomes, the verdicts and the
rates mean, and what counts as evidence, is in the [protocol](dgm-benchmark.md).

**Read these limits first.**

- **One track.** Only SEM has a corpus: 133 formal queries, one for each need of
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

- **Two wrong answers without a warning.** `as_of(τ)` does not choose the version of
  an Anchor on a dimension with history: every version is read. AB-SEM-033 lists C1
  in two regions, and C6 after it left. In AB-SEM-066 an old version of C1 passes a
  condition that C1 does not satisfy.
- **One cause behind five errors of ranking.** In AB-SEM-123 to 127 the aggregate is
  called `revenue`, like the column it sums. In a window, DuckDB then reads the
  column and not the aggregate. The same queries are right when the aggregate has a
  name that no column has.
- **An instant over tables without validity.** AB-SEM-041 and AB-SEM-062 fail in
  DuckDB, because the validity columns are asked of a fact that has none. Both are
  gaps that the matrix declares.
- **Two rules that only DuckDB enforces.** A number compared with a text
  (AB-SEM-007) and an alias that the aggregation consumed (AB-SEM-128) are not
  rejected before the query runs.
- **One refusal of the wrong kind.** `K_SHORTEST(0)` is an invalid query, and it is
  reported as a feature that is missing (AB-SEM-110).

Outside the corpus, writing the adapter showed one more: `COUNT(o)` over a fan-out
counts the rows and not the distinct `o`. `COUNT(o.order_line_id)` is right, and
is the form that AB-SEM-016 uses.

<!-- BEGIN GENERATED: tests/dgm_ab/run.py report -->
<!-- END GENERATED -->
