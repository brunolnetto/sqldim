# ADR 0027: An Anchor reads its version at τ

Status: accepted (2026-12-26, issue #294, D62)

## Context

§2.5 says that an Anchor on a dimension with history reads `version(T, key, τ)`, in both SCD modes. The planner applied `as_of` to joins and dimension joins only. A query that started at such a dimension read every version, with no warning: a customer who moved was listed in two regions, and one who had left was still there. The first run of DGM-AB found it (AB-SEM-033, AB-SEM-066).

Which tables hold versions, and in which columns, is declared in `M` (§2.6). A `DGMQuery` alone does not know it.

Reading one version has a second effect. A fact can store the key of the version it was loaded against. If the anchor is read at version 2, a refund loaded against version 1 no longer matches the join, and would disappear without a word.

## Decision

- **With `as_of` and a declared model, the anchor is read at τ.** The condition uses the columns that the model names, and applies to a dimension and to an edge table that is the anchor.
- **A hop on the version key goes through the version the fact stores.** The fact is related to that version, and that version to the anchor by the entity key. All facts of the entity are kept.
- **Forms that this cannot state are refused**: an optional path join, a strategy, a temporal mode or a `Repeat` over the version key, and an `ON` that reads the version key and another column of the anchor.
- **A dimension with versions and no declared window is refused** under `as_of`.
- **Without `as_of`, every version is read, as before.** This is a known difference from §5.1, where τ is then the clock captured at planning (D33).
- **Without a model, the anchor is read as it is.** ADR 0018 already says that nothing is checked without one.

## Alternatives rejected

- **Capture the clock when there is no `as_of`.** It is what §5.1 asks. It would change the result of every stored query on a dimension with history, and it needs the same change in joins, so it is a decision of its own.
- **Guess the window from the column names.** A table can have a column `valid_from` that means something else.
- **Filter the anchor and leave the hops as they were.** It replaces one silent error with another.
- **Refuse every hop on a version key under `as_of`.** Common queries would stop working.

## Consequences

- A query with `as_of` that starts at a dimension with history returns fewer rows, and the right ones. Its plan hash changes.
- `DGMQuery.to_sql()` reads no model, so it still reads every version of the anchor.
- A path join to a table without validity columns still failed under `as_of`. See the amendment.

## Amendment (2026-12-26, issue #300)

The same rule now covers every hop, of a path join and of a `PathPred`, also in a `Repeat` inside it:

- **Over a declared model, a hop follows only what is valid at τ**, by the window that the model declares for its table. A `PathPred` had no condition at all, so an edge that had ended still satisfied it, with no warning.
- **A table with no declared window is valid at every instant** (§2.6), so it gets no condition. The query failed in DuckDB before.
- **A node reached through a version key that the near end stores is read as it is** (§2.5, AS_WAS): the fact chose the version.
- **A dimension with versions and no declared window is refused** on a hop, as it is at the anchor.
- **Without a model**, a path join still takes `valid_from` and `valid_to` as the columns, and a `PathPred` has no condition.
