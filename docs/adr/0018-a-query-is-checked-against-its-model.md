# ADR 0018 — A query is checked against its declared model

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #236
- **Spec sections:** §2.1, §2.4 (AD1–AD4), §2.6, §5.2.2, §6.2 Rule 1b, §10.4 (D52)

## Context

The specification rejects a query that sums a rate, sums a balance over time, sums a dimension attribute, follows an undeclared edge, or aligns two facts on a dimension that is not conformed. `DGMPlanner.plan_query` answered all of them, with a model declared, and gave no warning.

Three points had to be fixed before the rules could be applied:

- AD2 speaks of "the period of the fact", and nothing said which column that is.
- §2.4 decides a SUM by the Additivity of a measure, but an aggregate argument may be an expression over several properties.
- §5.2.2 defines how a constellation is evaluated, but `DGMQuery` learns the fact branches only if the caller declares them.

## Decision

`plan_query` with `model=` checks the query. Two errors keep two situations apart:

| Error | Meaning |
|---|---|
| `InvalidQuery` | The specification rejects the query. The error names the rule. |
| `UnsupportedConstruct` | The model does not decide whether the query is valid. |

- **Period.** The period of a fact is the `event_time` column of its NodeTable. A fact that is not summable across TIME and declares no `event_time` is undecided.
- **Expressions.** The summand of a SUM is a property, possibly scaled by a constant, negated, cast, defaulted by `COALESCE`, chosen by `CASE`, or a sum of those. Every property in it must be summable. A product or a ratio of properties has no declared Additivity, so a SUM over one is undecided.
- **Constellations.** The planner reads the fact branches from the joins and the model. If the query does not declare them, it is evaluated by drill-across all the same. If it declares others, it is rejected.
- **Annotations.** An annotation kind that the check needs and the model does not declare makes the query undecided, as §2.6 requires.
- **No model.** Nothing is declared, so nothing is checked. `DGMQuery.to_sql()` reads no model and is unchanged.

SQL text is read with DuckDB's own parser. Text it cannot read as one expression is refused.

## Alternatives rejected

- **Treat what cannot be decided as allowed, with a warning.** A wrong total would still be returned.
- **Infer the Additivity of a product** (an additive measure times a rate is additive). This holds for `quantity * unit_price`, but Σ does not say which properties are rates of which measures.
- **Reject a constellation that does not declare its branches.** §5.2.2 already defines its result.

## Consequences

- `SUM(quantity * unit_price)` is refused under a model. The amount has to be declared as a property of the fact.
- Grouping a balance by the key of a date dimension does not confine its period: the model cannot say that the dimension is the period. Group by the `event_time` column.
- A periodic fact needs `event_time` in its NodeTable for its balances to be summed within a period.
- A `VerbHop` written from the fact to the dimension is rejected; `VerbHopInverse` is the hop for that direction.
- The `ON` clause of a hop is only required to relate its two aliases. It is not compared with the declared mapping.
