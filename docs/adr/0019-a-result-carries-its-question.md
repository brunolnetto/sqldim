# ADR 0019 — A query result carries its question

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #134
- **Spec sections:** §8.11 (QH5), §8.15, §12.2, §12.3, §10.4 (D53)

## Context

`dgm_sensitivity_sweep` answers "the source question at every listed value". Its source is the result of a `dgm_query`, and that result held rows, an explanation and a `question_key`. The key is a hash: it identifies the question but cannot be turned back into it.

The contract also left open what a `parameter` is and how a plan names one. `Π(q)` in §8.15 lists six families, and one of them, the aggregate function, is part of the skeleton in §8.11 as implemented by the question lattice.

## Decision

- **The result carries the question.** `NLTurnResult.question` holds the skeleton `q` and `π`, the value of each open slot. Both are plain JSON.
- **A tool receives the results it depends on.** `ToolContext.results` maps the `call_id` of each step in `depends_on` to its result. A tool sees no other result.
- **A parameter is an open slot of the skeleton (QH5).** For a question drawn from the lattice, these are the thresholds of its Where atoms. A slot is named `<NodeType>.<property> <operator>`, for example `Customer.country_code =`. A question has one slot per property and operator, so the name is unique.
- **A value is data.** It must have the type of the property. It is not read from the utterance, because the plan states it (§12.3).
- **The sweep rebuilds the question.** It lowers the same skeleton at each value. First it lowers it at the source's own values and compares the key with `question_key`. If they differ, the declared model has changed and nothing runs.
- **One decision.** The gate is asked once, with the sum of the estimates and no substitution allowed. `REJECT` and `CLARIFY` both end as REJECTED.

## Alternatives rejected

- **Replace the literal in the SQL or in the plan.** The plan does not say which literal came from which slot. Two conditions on one column would be told apart by guessing.
- **Ask the language model again for each value.** It may read the question differently, and the points would not be comparable.
- **Sweep the aggregate function too.** It changes the skeleton, and AD1–AD4 decide whether the result is a question at all. That is a structural move, which `dgm_explore_from` proposes (#133).
- **Apply an allowed substitution to the sweep.** Points computed exactly and points computed approximately cannot be compared.

## Consequences

- A planner has to know a parameter's name. A wrong one is refused with the list of names the question has, so a replan can correct it.
- A sweep varies only a condition the source question already has. It does not add one.
- A sweep that stops early reports the completed points in the error's `context`. It is never a success.
- `dgm_explore_from` (#133) can start from the same `question` field.

## Amendment (2026-12-27, issue #309)

`as_of`, `node_resolution` and `edge_resolution` belong to `Π(q)` of every question (§8.15), but no lattice question has a slot for them. Naming one was answered `INVALID_ARGUMENTS`, as if the request were wrong. It is now `UNSUPPORTED`, with the parameters that can vary. Any other name that is no slot of the question stays `INVALID_ARGUMENTS`.
