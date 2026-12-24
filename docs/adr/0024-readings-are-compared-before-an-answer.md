# ADR 0024 — Without a user, readings are compared before one is an answer

- **Status:** Accepted
- **Date:** 2026-12-24
- **Issue:** #215
- **Spec sections:** §11.6, §12.2, §10.4 (D58)

## Context

`dgm_query` has nobody to ask. §12.2 told it to run the first reading and to name the others. The audit (#214) showed the effect: "revenue by region" gave the revenue of the customers who paid, reported as a success, although the revenue of the customers who bought was different.

The policy of #213 says that a rank never authorises an execution. The two could not both hold.

## Decision

- **The admissible readings are all run, within the budget of the call, and compared.**
- **If the answers are equal, the answer is returned**, and it says that there were other readings.
- **If they differ, or if one of them cannot be compared, the call is `REJECTED` with `NEEDS_CLARIFICATION`** and carries the readings. A reading cannot be compared if it lacks a parameter, if the runtime cannot run it, or if it does not fit the budget exactly and at once.
- **The total is the default for an `ADDITIVE` measure when the words state no function.** The answer says so. It does not apply to `SEMI_ADDITIVE` or `NON_ADDITIVE` measures. The only other default is "no filter", when the words state no value.
- **With a user present nothing changes**: the user picks, and nothing runs before.

The details are in `docs/reference/nl-interpretation-contract.md`.

## Alternatives rejected

- **Always ask when there is more than one reading.** It is simpler and costs less, but it asks also when every reading gives the same answer.
- **Keep running the first reading, and disclose the others.** A program that reads the result sees a success. #213 would have to change.
- **No default for the function.** Every question such as "revenue by region" would be asked back, because the total and the average almost always differ.

## Consequences

- One question can run several queries. The budget is checked on their sum before the first one runs.
- Fewer questions are answered at once. How many depends on how often real questions are ambiguous, which is not known yet.
- The aggregate function must have a place in the contract first (gap G2). Without it almost every question about a measure would be ambiguous.
- The planner of the supervisor may ask again in other words after a question back, and so pick a reading. The reply then still shows the question back, its readings and the words that were asked.
