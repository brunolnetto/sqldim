# ADR 0037 — Code keeps the answered calls in a new plan

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #356
- **Spec sections:** §12.5, §10.4 (D73)
- **Extends:** [ADR 0036](0036-wrong-keys-are-planned-again.md)

## Context

After a rejection the planner gives a new plan, and §12.5 asks it to keep every call that succeeded, unchanged. The language model had to copy them. With a real model the new plan often had the right correction and was refused all the same: the answered calls were missing, or their question was written in other words. The run then ended with nothing.

## Decision

- **The language model gives only the calls that still have to run.** It may refer to an answered call by its `call_id`.
- **Code puts the answered calls before them**, as they were.
- **What the model writes under the `call_id` of an answered call is left out.** To ask something else it has to use a new `call_id`.
- **A plan without calls is a refusal**, and nothing is added to it.
- **The fraction of an answered call no longer counts in P5.** Its cost is spent already. Measured without this, the model asked for all that was left for the one call it wrote, and the sum with the kept calls was over 1.
- **The checks of §12.5 stay**, on the whole plan and for every planner.

## Alternatives rejected

- **A clearer message.** The model had one, and tried again with the same error.
- **Relax the check**, and accept a call whose question changed. An answer would be computed twice, or a result would not be the answer of the call in the plan.

## Consequences

- A model that rewrites an answered question under the same `call_id` gets the first answer. The answer names its question, as always.
- The budget that is left is shown rounded down. Rounded up, a call that asked for all of it did not fit.
