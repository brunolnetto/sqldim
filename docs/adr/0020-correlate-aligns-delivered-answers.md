# ADR 0020 — `dgm_correlate` aligns delivered answers

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #133
- **Spec sections:** §2.4 (Conformed), §5.2.2 (DA1–DA4), §12.3, §12.10, §10.4 (D54)

## Context

The contract of `dgm_correlate` is a drill-across of two `dgm_query` results: a FULL OUTER JOIN on `keys`, refused when a DA rule is broken. Three points were open:

- A result held rows with column names, and nothing said which dimension a column came from. `region` may be the region of a customer or of a store.
- The two questions may have different filters.
- The two results may come from different datasets.

## Decision

- **It joins the delivered rows.** Step 1 of §5.2.2 was done by the two queries. The tool does step 2 and runs no query, so its cost is zero.
- **A result says what its columns hold.** `NLTurnResult.question.columns` maps each column to a GroupBy key (`Customer.region`) or to an aggregate and its argument.
- **Keys are named by type and property**, and must be exactly the GroupBy keys of both questions. A subset would join a finer grain to a coarser one and repeat values.
- **Conformance comes from the declared model.** Every key is an attribute of a dimension declared `Conformed` for the facts of both questions. If the model does not state `Conformed` at all, the call is `UNSUPPORTED` (§2.6).
- **One dataset.** `Conformed` relates types of one model. No declaration covers two datasets, so such a pair is refused.
- **Each measure keeps its own filters.** They are not compared. The output names both questions, and its columns carry the `call_id` they came from.

## Alternatives rejected

- **Match the columns by name.** Two columns called `region` need not be the same dimension.
- **Run one drill-across query again.** The rows could differ from the ones the user was shown, and the budget would be spent twice.
- **Refuse questions with different filters.** Comparing one segment with the total is a valid question, and each measure is correct for the question that defines it.
- **Let two datasets share a dimension by equal type names.** That is the inferred correspondence that #133 rules out.

## Consequences

- With different filters, DA4 fills a key that a filter left out: "0 returns" then means 0 among the instances that question asked about.
- Two questions over the same fact can be aligned only if the dimension is declared `Conformed` for it.
- The call needs the grant `CORRELATE` besides `READ` (§12.10). The local command-line host grants only `READ`, so the tool is refused there.
- The tool computes no ratio or coefficient. A cross-branch expression (step 3) belongs to a single drill-across query.
