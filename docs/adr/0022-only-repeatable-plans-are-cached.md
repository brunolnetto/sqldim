# ADR 0022 — Only a repeatable plan is cached

- **Status:** Accepted
- **Date:** 2026-12-24
- **Issue:** #136
- **Spec sections:** §5.1, §8.14, §10.4 (D56)

## Context

§8.14 puts the reference instant τ in the `result_key` of a τ-dependent query. The plan IR has no `Now` construct yet, so no key contains τ. A filter or an aggregate can still be SQL text, and that text can read the clock.

Before this decision, a question filtered by `CURRENT_DATE`, `now()`, `random()` or `uuid()` was cached. Every later request received the first answer, with no sign that it was old, although all watermarks were correct.

## Decision

- **A plan is cached only if the data alone decides its rows.** Otherwise it runs on every request, nothing is stored, and the result says `NOT_REPEATABLE`, both as the reason for the miss and as the reason it was not stored.
- **`accept_stale` does not change this.** That option accepts data of a certain age. It says nothing about a changed clock.
- **The rule lists what is known to be repeatable.** A function that is not on the list, a user's macro for example, is not cached.
- **Function names come from DuckDB's parser**, so a text literal such as `'now()'` does not count as a call.

## Alternatives rejected

- **Refuse such queries.** They are valid and their answers are correct. Only reusing the answers is wrong.
- **List the functions that are not repeatable.** A function missing from that list would be cached and give a wrong answer. A function missing from the chosen list only costs one more run.
- **Use DuckDB's own classification.** DuckDB marks `age(timestamp)` as consistent, and that function reads the clock. It also does not classify macros.
- **Add τ to the key now.** The SQL reads the engine's clock, not τ, so the key would not describe what was read.

## Consequences

- When the IR gains `Now` (§5.1), a question that uses it can be cached under τ. SQL text that reads the clock stays outside the cache.
- Functions of `TIMESTAMP WITH TIME ZONE` depend on the time zone of the session, which is not in the key. The runtime does not change that setting, so a store shared by sessions with different time zones is not covered.
- `sum` and `avg` over floating-point columns, and `first`, `any_value` or `list` without an order, can vary between runs of the same data. They are still cached, because each of those answers is a valid answer to the question over that data.
- The catalog declares the base relations of a view, not its SQL. A view whose own definition reads the clock is not detected. Whoever declares the view must leave it out of the catalog, or declare one of its sources without a watermark.
