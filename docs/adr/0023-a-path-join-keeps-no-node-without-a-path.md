# ADR 0023 — A path join keeps no node without a path

- **Status:** Accepted
- **Date:** 2026-12-24
- **Issue:** #246
- **Spec sections:** §3.5, §4.2, §5.2.1, §10.4 (D57)

## Context

§4.2 says that a PathJoin puts one tuple in the context per path instance. It did not say what happens to a node that no instance starts from.

The implementation gave two answers to "how many purchases does each customer have?". `DGMPlanner` and `to_sql()` used `LEFT JOIN`, so a customer without purchases appeared with 0. `dgm_query` and the natural-language pipeline left that customer out.

## Decision

- **A node with no path instance is not in the context.** This is what §4.2 says when read literally.
- **Keeping it is written in the query**: `PathJoin(…, optional: true)`, in Python `path_join(hop, optional=True)`. The end alias is then NULL: `COUNT` over it is 0 and every other aggregate is NULL.
- **A path that starts at an optional alias must be optional too.** Otherwise it would drop the nodes that the first one keeps, and construction fails.
- **Drill-across does not change.** Each branch follows this rule, and DA4 fills a branch that is absent for a key.
- **A dimension join does not change.** A missing version is decided by `node_resolution` (§2.5), not by this rule.

## Alternatives rejected

- **Keep the node by default** and change the spec and `dgm_query`. An aggregate without a condition on the path would then count nodes that the question does not reach, and a chain of joins would add rows with NULL keys.
- **Refuse a query that does not say which one it wants.** Every existing query would need a change, although the spec already has a reading.

## Consequences

- Queries built with `path_join` can return fewer rows than before. A query that needs the rows with 0 must add `optional=True`.
- A plan or a question spec stored before this decision keeps its hash and its answer. A path join that drops nodes has its own mark in the plan, and is written in the question format `dgm-question/3`.
- `dgm_query` has no way to ask for the optional form yet. A question such as "including customers with no purchases" cannot be answered by it.
