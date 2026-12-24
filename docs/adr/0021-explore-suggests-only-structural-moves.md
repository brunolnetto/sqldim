# ADR 0021 — `dgm_explore_from` suggests only structural moves

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #133
- **Spec sections:** §7.1, §7.4, §8.16.6, §12.3, §12.7, §10.4 (D55)

## Context

The contract of `dgm_explore_from` returns the structural moves of §8.16.6 from the source question, each a member of `Q_valid`, "ordered by recommender score (§7)". Three points were open:

- §7.1 says that Layer 3 scores with statistics and trail metrics, without a formula. The recommender that runs today ranks by estimated cost.
- One of the four moves adds a filter. The filter needs a value, and nobody has stated one.
- Some valid neighbours have no plan in this build, for example those with a temporal path atom.

## Decision

- **Only the four moves.** Neighbours come from the generator that defines the move graph of ADR 0007.
- **The score is the estimated cost**, lowest first, then `question_key`. It is the score the `dgm_query` options already use.
- **An added filter stays open.** The suggestion names the slot in `needs`. It has no value and no cost, and comes after the suggestions that have one.
- **What cannot be planned is counted.** `not_offered` is the number of valid neighbours without a plan. If no neighbour can be offered but some are valid, the call is `UNSUPPORTED`. An empty list means that no valid neighbour exists.
- **`complete` says whether `limit` cut the list.**
- **A suggestion can be reproduced.** It carries its skeleton and parameters (§8.15), and its key enters the index the move graph reads.

## Alternatives rejected

- **Fill the new filter with a common value from the data.** It would put a condition in the user's question that the user did not state.
- **Leave out moves that add a filter.** It would hide one of the four moves, the one that narrows the question.
- **Rank by similarity of text or embeddings.** Issue #133 rules it out, and §8.16.6 defines nearness by moves.

## Consequences

- Low cost is not analytical value. The order is reproducible, and it does not claim that the first suggestion is the most useful.
- The rule of §7.4 that withholds a GroupBy key of high cardinality is not applied, so grouping by an identifier can be suggested. Such a question is valid.
- The dataset is opened to estimate costs, but no query runs.
