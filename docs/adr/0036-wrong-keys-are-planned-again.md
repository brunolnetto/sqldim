# ADR 0036 — A correlation that names the keys wrongly is planned again

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #342
- **Spec sections:** §12.3, §12.4, §10.4 (D72)
- **Extends:** [ADR 0012](0012-supervisor-and-nl-fail-closed.md)

## Context

`dgm_correlate` takes `keys` as `Product.brand` (D54). The planner writes the whole plan before any question is answered, and it sees only the names of the datasets. In rehearsals with a real model it wrote `brand` or `Brand.brand`, and the call failed after both questions were answered.

A call that fails with `INVALID_ARGUMENTS` is FAILED, and only a REJECTED call leads to a new plan (§12.4). A better message alone was tried and changed nothing: nobody read it.

## Decision

- **The message names the GroupBy keys of both questions.**
- **If both questions have the same keys, the call is REJECTED**, so the planner is asked for a new plan. The answers are kept and not computed again.
- **Any other fault stays FAILED**: two different grains, a dimension that is not `Conformed`, a question that measures no fact. No other name of the keys would help.
- **Code never puts the keys in.** The call that runs is one that the planner wrote and validation accepted.

## Alternatives rejected

- **Accept a short name**, `brand` for `Product.brand`. It does not cover `Brand.brand`, the most frequent error, and it changes D54.
- **Let `keys` be left out**, for the keys that both questions have. It changes D54, and the plan would no longer say what is aligned.
- **Give the planner the schema.** It would change every plan for the sake of one argument.

## Consequences

- A wrong name costs one more call of the language model, and counts as a replan.
- A planner that repeats the error until `MAX_REPLANS` ends the run as ABORTED, where it was PARTIAL.
