# ADR 0025 — A missing version is never answered as NULL

- **Status:** Accepted
- **Date:** 2026-12-24
- **Issue:** #257
- **Spec sections:** §2.5, §5.1, §10.4 (D60)

## Context

A fact can refer to a customer who has no version at the instant that the query reads: the customer left, or the instant is before the first version. §2.5 gives two outcomes. `STRICT` rejects the query and `LAX` drops the tuple. §5.1 says that neither is a default.

`join_dim` did something else. It kept the fact with NULL attributes and said nothing, so a report by region had revenue under no region. The only place to state a policy, `TemporalContext`, is refused by the planner.

## Decision

- **`join_dim` takes `node_resolution`**, `"STRICT"` or `"LAX"`, next to `mode`, which is also stated per join.
- **A query that states none is answered while no version is missing.** The two policies then agree. When it reaches a missing version it raises `MissingVersion`, and the message asks for the choice.
- **A tuple is reached when the conditions that do not read the dimension accept it.** Filtering the customer out by a column of the fact avoids the error. Filtering by region does not, because that region is not known.
- **When the code cannot tell whether a condition reads the dimension, it assumes that it does.** This can refuse a query that could be answered. It cannot hide a missing version.
- **A fact with a NULL reference is kept**, with the dimension bound to NULL. It refers to no entity.
- **The check is part of one `CASE`** in the Where condition. A separate condition would not be safe: a filter on the dimension lets the optimizer turn the outer join into an inner one, and the tuple would be gone before the check.

## Alternatives rejected

- **Make LAX the default.** Revenue would disappear from a total without a word.
- **Refuse every query that states no policy.** Every existing query would need a change, although most have one answer under both policies.
- **Lower `TemporalContext`.** It also states the resolution of edges and τ for the whole query, which the planner does not emit yet.

## Consequences

- A query that used to return a row with a NULL region can now fail with `MissingVersion`. It must state a policy.
- The error comes when the query runs, not when it is planned, because it depends on the data. SQL taken from a plan and run elsewhere raises an error of the database whose text starts with `sqldim-missing-version`.
- A query with a dimension join has a new plan hash, because its answer can be different. Its question spec is written in the format `dgm-question/4`.
- A question spec stored before this decision keeps its hash and its old answer, as in ADR 0023. If it reaches a missing version it still returns NULL attributes. Ask the question again to get the check.
- An edge without a valid instance is not covered. It is the subject of `edge_resolution`, which is still refused.
