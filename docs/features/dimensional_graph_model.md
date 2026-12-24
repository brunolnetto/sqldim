# Feature: Dimensional Graph Model (DGM)

The **Dimensional Graph Model** is sqldim's formal query algebra for dimensional data. It extends the classical Kimball star schema with a typed directed graph layer and a three-band query model that maps directly onto the SQL evaluation pipeline: 

`WHERE → GROUP BY/HAVING → QUALIFY`.

---

## Status and evidence

The normative text is the specification,
[`dimensional_graph_modelling.md`](../motivation/dimensional_graph_modelling.md)
(v0.27, Draft). This page describes the part of it that sqldim implements.
Several parts are not implemented yet: some constructs are refused, and
some tools and the natural-language pipeline are missing. Where this page
and the evidence disagree, the evidence is right:

| What | Where it is stated | How it is kept current |
|---|---|---|
| What is implemented, per tool, target and sink | [Capabilities](../reference/capabilities.md) | generated from the registry and the planner profiles |
| Conformance of each construct to the specification | [DGM semantic conformance](../reference/dgm-conformance.md) | generated; strict `xfail` for each known divergence |
| Which backends and sinks were executed | [DGM backend matrix](../reference/dgm-backend-matrix.md) | generated from the conformance runs |
| Evidence behind each theorem or bound | [DGM claims register](../reference/dgm-claims.md) | generated; exhaustive checks on bounded domains |

What follows from those pages:

- **Execution is DuckDB SQL.** `DGMQuery.to_sql()` / `execute()` and the plan
  IR of `DGMPlanner.plan_query` emit DuckDB SQL, also run over PostgreSQL
  tables through DuckDB's postgres extension. Cypher, SPARQL, native
  PostgreSQL SQL, `DGM_JSON` and `DGM_YAML` have no emitter: planning for
  them raises `UnsupportedCapability`. MotherDuck shares the DuckDB emitter
  but has not been executed.
- **Fail-closed.** A construct outside the implemented part raises
  `UnsupportedConstruct` or `UnsupportedCapability`, never a SQL text that
  drops it. For example, `to_sql()` refuses a `Repeat`, temporal modes over
  several positions and strategies other than `ALL`. The backend matrix
  lists each refusal.
- **Theorems carry their evidence level.** "Holds on the checked domain"
  means an exhaustive check on a bounded domain, not a proof. Several claims
  of the specification are not independently evidenced, among them the
  canonical-form theorem behind query DAG minimisation (`CLM-8.14-CANON`)
  and question completeness (`CLM-8.11-QC`). The PTIME data-complexity
  result rests on a citation (`CLM-8.13-PTIME`).
- **The natural-language interface has not been run with a real language
  model.** Its tests script the model. `--demo` selects a separate heuristic
  path (D47, [ADR 0013](../adr/0013-explicit-demo-mode.md)). See
  [Supervisor and NL interface](#supervisor-and-nl-interface).

---

## Core Ideas

| Concept | One-liner |
|---|---|
| **Dimension node** | A domain entity (customer, product, date). Carries attributes. May be SCD2-versioned. |
| **Fact node** | A measurable event. Carries numeric measures. First-class graph citizen. |
| **Verb edge** | Directed `dim → fact` link, labeled with a business verb (`placed`, `occurred on`). |
| **Bridge edge** | Directed `dim → dim` link, optionally weighted. Encodes structural relationships. |
| **Three-band query** | `B1 (context) ∘ B2? (aggregation) ∘ B3? (ranking)` |

---

## The Three-Band Query Model

A `DGMQuery` is composed of up to three named bands, each with a distinct SQL role.

```
Q = B1  ∘  B2?  ∘  B3?
```

| Band | Clauses | SQL equivalent | Required |
|---|---|---|---|
| **B1 — Context** | `anchor`, `path_join`, `temporal_join`, `where` | `FROM … JOIN … WHERE` | Always |
| **B2 — Aggregation** | `group_by`, `agg`, `having` | `GROUP BY … HAVING` | Optional |
| **B3 — Ranking** | `window`, `qualify` | Window functions + `QUALIFY` | Optional |

This produces exactly four valid query shapes:

| Shape | When to use |
|---|---|
| `B1` | Filter and return the context subgraph |
| `B1 ∘ B2` | Aggregate and summarise groups |
| `B1 ∘ B3` | Rank rows without aggregation (top-N per partition, deduplication) |
| `B1 ∘ B2 ∘ B3` | Aggregate then rank (top-N per aggregated group) |

**Within-band co-dependency**: B2 clauses (`group_by`, `agg`, `having`) must all be
present or all absent. B3 clauses (`window`, `qualify`) must both be present or both absent.
`DGMQuery.to_sql()` raises `SemanticError` if this rule is violated.

---

## Quick Start

```python
from sqldim.core.query.dgm import (
    DGMQuery,
    PropRef, AggRef, WinRef,
    ScalarPred, AND, NOT,
    VerbHop, BridgeHop, PathPred, Compose,
)

# B1 only — filter on a joined dimension attribute
q = (
    DGMQuery()
    .anchor("sale_fact", "s")
    .path_join(VerbHop("s", "placed", "c",
                       table="customer_dim", on="c.customer_id = s.customer_id"))
    .where(ScalarPred(PropRef("c", "segment"), "=", "retail"))
)
print(q.to_sql())
```

### B1 ∘ B2 — Aggregation with HAVING

```python
q = (
    DGMQuery()
    .anchor("sale_fact", "s")
    .path_join(VerbHop("s", "placed", "c",
                       table="customer_dim", on="c.customer_id = s.customer_id"))
    .where(ScalarPred(PropRef("s", "year"), "=", 2024))
    .group_by("c.region")
    .agg(total_rev="SUM(s.revenue)", order_count="COUNT(*)")
    .having(ScalarPred(AggRef("order_count"), ">=", 3))
)
```

### B1 ∘ B3 — Row deduplication without aggregation

```python
q = (
    DGMQuery()
    .anchor("sale_fact", "s")
    .path_join(VerbHop("s", "placed", "c",
                       table="customer_dim", on="c.customer_id = s.customer_id"))
    .where(ScalarPred(PropRef("s", "year"), "=", 2024))
    .window(latest="ROW_NUMBER() OVER (PARTITION BY c.customer_id ORDER BY s.occurred_on DESC)")
    .qualify(ScalarPred(WinRef("latest"), "=", 1))
)
```

### B1 ∘ B2 ∘ B3 — Top-N per aggregated group

```python
q = (
    DGMQuery()
    .anchor("sale_fact", "s")
    .path_join(VerbHop("s", "placed", "c",
                       table="customer_dim", on="c.customer_id = s.customer_id"))
    .path_join(BridgeHop("c", "promoted_in", "st",
                          table="store_dim", on="st.store_id = s.store_id"))
    .where(AND(
        ScalarPred(PropRef("c", "segment"), "=", "retail"),
        ScalarPred(PropRef("s", "year"), "=", 2024),
    ))
    .group_by("c.customer_id", "c.region")
    # an allocation weight is per path instance: ask for PATHS explicitly
    .agg(weighted_rev="SUM(s.revenue * st.weight)", order_count="COUNT(*)",
         over="PATHS")
    .having(ScalarPred(AggRef("weighted_rev"), ">", 5000))
    .window(rnk="RANK() OVER (PARTITION BY c.region ORDER BY weighted_rev DESC)")
    .qualify(ScalarPred(WinRef("rnk"), "<=", 2))
)
```

### Nodes with no path (`optional`)

A `path_join` drops a node that has no path instance: a customer with no sales
is not in the result. Pass `optional=True` to keep it, with the joined alias
NULL, so `COUNT` is 0 and the other aggregates are NULL (§5.2.1, ADR 0023):

```python
placed = VerbHop("c", "placed", "s", table="sale", on="s.customer_id = c.id")
DGMQuery().anchor("customer", "c").path_join(placed, optional=True)
```

A path that starts at an optional alias must be optional as well. A condition on
the alias in `where` drops the kept nodes again.

### What an aggregate counts (`over`)

A `path_join` puts one tuple in the context per path instance, so a sale
reached through two campaigns appears twice. `agg(..., over=...)` fixes the unit
of aggregation (§4.2):

| `over` | Meaning |
|---|---|
| `"ENTITIES"` (default) | each distinct instance of the aliases an argument references contributes once per group: `SUM(s.revenue)` counts each sale once, `COUNT(s.id)` counts distinct sales |
| `"PATHS"` | every tuple contributes, once per path instance; must be written explicitly |

With a `path_join`, `to_sql()` rewrites each `SUM`, `AVG` and `COUNT` whose
argument references an alias so that every instance is read once. The instance
of a `join_dim` alias is its entity (its `dim_pk`), so the SCD versions of one
customer are one instance; any other alias is identified by its whole row. A
`join_dim` alias is rewritten the same way without a `path_join`, since one
customer is reached by many facts: `AVG(d_customer.age)` reads each customer once.
If two versions of one entity give the argument different values in a group,
execution raises `EntityValueConflict` (a `SemanticError`) rather than pick one. `MIN`/`MAX`, `COUNT(*)`, a `DISTINCT`
argument and an argument that references no alias are left as written; an
aggregate with `FILTER` or `OVER` raises `UnsupportedConstruct` unless
`over="PATHS"`. A query with neither a `path_join` nor a `join_dim` is unchanged.

---

## Reference Types

DGM enforces cross-band reference rules through three typed `Ref` classes.

| Class | Constructed from | Valid in |
|---|---|---|
| `PropRef(alias, prop)` | Raw context column | B1 `where` |
| `AggRef(name)` | Named `agg()` attribute | B2 `having` |
| `WinRef(name)` | Named `window()` attribute | B3 `qualify` |

No band may reference the output of a later band.

---

## Predicate Language

All three bands share an identical boolean tree grammar. The only variation is which
`Ref` kind is permitted inside `ScalarPred` leaves. The block below is a
grammar sketch, not a runnable program:

```text
# Scalar comparison
ScalarPred(ref, op, value)    # ref.to_sql() op value
ScalarPred(ref, "IS", None)   # the NULL test: NULL is not a literal, so
                              # ScalarPred(ref, "=", None) is rejected (§4.1)

# Boolean tree
AND(*preds)                    # preds joined with AND (auto short-circuits single pred)
OR(*preds)                     # preds joined with OR
NOT(pred)                      # negation; NOT(NOT(T)) ≡ T (folded at construction time)
```

### PathPred (B1 only)

`PathPred` turns a path traversal into an `EXISTS` subquery — useful for "has at least one X that satisfies Y" without adding a join alias to the main context.

```python
# "Customers who have at least one sale of a premium product"
PathPred(
    anchor="c",
    path=Compose(
        VerbHop("c", "placed", "s", table="sale_fact", on="s.customer_id = c.customer_id"),
        VerbHop("s", "included_in", "p", table="product_dim", on="p.product_id = s.product_id"),
    ),
    sub_filter=ScalarPred(PropRef("p", "category"), "=", "premium"),
)
```

`to_sql()` renders `EXISTS` and `FORALL` under strategy `ALL` only. It is
fail-closed, like the plan IR: a `temporal_mode`, a strategy other than `ALL`
and a `TemporalContext` raise `UnsupportedConstruct` instead of a SQL text that
would drop them. The construction rules of the specification are checked when
the `PathPred` is built: `promote=True` needs `SHORTEST` or `MIN_WEIGHT`,
`FORALL` with `ONCE` or `SINCE` is rejected, and `ONCE`, `PREVIOUSLY` and `SINCE`
are rejected over a verb hop (never time-ordered). A path alias equal to an
alias of the join context is rejected by `to_sql()` (C ∩ L ≠ ∅).

---

## Temporal Joins (SCD2)

`temporal_join(as_of)` (alias `as_of`) states the reference instant τ of the
query. Every `path_join` edge is read valid at τ; windows are half-open and a
NULL bound is open (§2.6). The generated SQL appends:

```sql
AND (alias.valid_from IS NULL OR alias.valid_from <= '<as_of>')
AND (alias.valid_to IS NULL OR alias.valid_to > '<as_of>')
```

The instant is compared as it is, never cast to a date, so a version that
starts later on the same day is not read.

`join_dim(dim_table, fact_fk, dim_pk="id", *, mode="AS_WAS", event_time=None,
version_key=None, node_resolution=None)` joins the anchor fact to a versioned dimension and reads the
version that the SCD resolution mode selects (§2.5):

| Fact stores | `mode="AS_WAS"` (default) | `mode="AS_IS"` |
|---|---|---|
| the durable key (`fact_fk` = `dim_pk`) | the version valid at the fact's `event_time` column, which is then required | the version valid at τ, or the current one without τ |
| a version surrogate (`version_key=`) | the stored version | the version of the same entity (`dim_pk`) valid at τ, or the current one |

```python
q = (
    DGMQuery("fact_sale")
    .join_dim("dim_customer", "customer_key", event_time="occurred_on")  # AS_WAS
    .by("d_dim_customer.region")
    .sum("f.revenue")
)
```

A customer may have no version at that instant, for example after leaving.
`node_resolution` says what happens to their facts: `"LAX"` leaves them out and
`"STRICT"` rejects the query. Neither is a default. Without it the query is
answered while no version is missing, and otherwise raises `MissingVersion` (a
`SemanticError`) ([ADR 0025](../adr/0025-a-missing-version-is-never-null.md)). A
fact whose foreign key is NULL has no customer to look up and is kept, with NULL
attributes.

```python
q = (
    DGMQuery()
    .anchor("sale_fact", "s")
    .temporal_join("2024-06-30")        # applied to all subsequent path_joins
    .path_join(VerbHop("s", "placed", "c",
                       table="customer_dim", on="c.customer_id = s.customer_id"))
    .where(ScalarPred(PropRef("s", "year"), "=", 2024))
)
```

---

## Drill-across (constellations)

Two facts reached through a conformed dimension, such as sales and returns per
customer, are not joined row to row: each fact branch is aggregated on its own
and the results are aligned on the GroupBy keys (§5.2.2). `DGMQuery` reads no
model, so it cannot find the fact branches itself. Declare them with
`drill_across`, one set of aliases per branch. Every other alias is a conformed
dimension shared by all branches.

```python
q = (
    DGMQuery()
    .anchor("customer", "c")
    .path_join(VerbHop("c", "placed", "s", table="sale", on="s.customer_id = c.id"))
    .path_join(VerbHop("c", "returned", "r", table="return_ev", on="r.customer_id = c.id"))
    .drill_across(["s"], ["r"])
    .group_by("c.id")
    .agg(n_sales="COUNT(s.id)", n_returns="COUNT(r.id)",
         rate="COUNT(r.id) / COUNT(s.id)")
)
```

Each branch is grouped and aggregated in its own subquery, and the subqueries
are aligned by `FULL OUTER JOIN` on the keys. The named expressions are then
evaluated on the aligned rows, followed by `having`. The rules:

- DA1: each aggregate call references one branch.
- DA2: a GroupBy key references shared aliases only.
- DA3: a Where conjunct references at most one branch.

`to_sql()` raises `SemanticError` for a violation. A COUNT of a branch absent
for a key is 0 and every other aggregate is NULL (DA4). A division by zero in a
named expression is NULL. The plan IR (`DGMPlanner.plan_query`) checks DA1–DA3
and then raises `UnsupportedConstruct`, because it has no node for the aligned
aggregation.

---

## Executing a Query

Illustrative: it needs the tables the query names.

```python
import duckdb

con = duckdb.connect()
# ... create/populate tables ...

results = q.execute(con)          # returns list of tuples
# or
sql = q.to_sql()                   # inspect the generated SQL
df  = con.execute(sql).fetchdf()   # Pandas DataFrame
```

---

## Predicate Summary Table

| Predicate | Band | Purpose |
|---|---|---|
| `ScalarPred(PropRef, op, v)` | B1 | Attribute filter on joined context |
| `PathPred(anchor, path, sub_filter)` | B1 | Existence check via path traversal |
| `ScalarPred(AggRef, op, v)` | B2 | Post-aggregation group filter |
| `ScalarPred(WinRef, op, v)` | B3 | Post-window tuple filter |
| `AND`, `OR`, `NOT` | All | Boolean composition |

---

## Alignment with sqldim Models

| DGM Concept | sqldim class |
|---|---|
| Dimension node | `DimensionModel` |
| Fact node | `FactModel` |
| Verb edge | `FactModel` FK to two `DimensionModel`s |
| Bridge edge | `BridgeModel` with optional `weight` |
| SCD2 temporal join | `SCD2Mixin` (`valid_from`, `valid_to`, `is_current`) |
| Path traversal | `TraversalEngine` (recursive CTE, multi-hop) |

---

## Planning for a backend

`DGMPlanner.plan_query` lowers a `DGMQuery` or a `QuestionAlgebra` to the
physical plan IR and emits SQL for the planner's `query_target`. The target's
declared profile decides what is accepted. Only the DuckDB SQL targets have an
emitter; any other target raises `UnsupportedCapability`, and a query is never
routed to another target:

```python
from sqldim.core.query.dgm import DGMPlanner, DGMQuery, PropRef, QueryTarget, ScalarPred

q = DGMQuery().anchor("sale_fact", "s").where(ScalarPred(PropRef("s", "year"), "=", 2024))
planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB)
print(planner.plan_query(q).query_text)

# No emitter for Cypher: UnsupportedCapability, never a DuckDB plan relabelled
# DGMPlanner(None, None, None, None, QueryTarget.CYPHER).plan_query(q)
```

### Checking a query against its model

With `model=`, the planner also checks the query against the declared
`DGMModel` before it emits SQL. Without a model nothing is checked.

| The query | Result |
|---|---|
| sums a `NON_ADDITIVE` measure | `InvalidQuery`, rule `AD3` |
| sums a `SEMI_ADDITIVE` measure across one of its axes | `InvalidQuery`, rule `AD2` |
| sums an attribute of a dimension | `InvalidQuery`, `§2.4` |
| takes anything but `COUNT` over a `FactlessFact` | `InvalidQuery`, `Rule 1b` |
| follows an edge the model does not declare | `InvalidQuery`, `§2.1` |
| joins two facts through a dimension that is not `Conformed` for both | `InvalidQuery`, `§3.2` |
| joins two facts through a conformed dimension | evaluated by drill-across, even without `drill_across()` |
| averages a `NON_ADDITIVE` measure | planned, with a message in `plan.warnings` |

`InvalidQuery.rule` holds the rule. When the model does not say enough to
decide, the planner raises `UnsupportedConstruct` instead: a relation it does
not map, an annotation kind it does not declare, a periodic fact without
`event_time`, or a `SUM` over a product such as `quantity * unit_price`
(declare the amount as a property of the fact).
[ADR 0018](../adr/0018-a-query-is-checked-against-its-model.md) gives the
reasons.

The plan IR and `to_sql()` do not accept the same constructs. For example,
the plan IR plans a WALK `Repeat` and `to_sql()` refuses it. The
[capability page](../reference/capabilities.md) and the
[backend matrix](../reference/dgm-backend-matrix.md) give the declaration and
the evidence for each.

---

## Question Algebra (Multi-CTE Composition)

A single `DGMQuery` produces one SQL CTE.  The **question algebra** is the formal
closure of that CTE space under five CTE composition operators:

```
Q_algebra(A, B) = closure of Q_valid(A, B)
                  under { JOIN, UNION, INTERSECT, EXCEPT, WITH }
```

`QuestionAlgebra` is an ordered registry that accumulates CTEs, tracks
compositions, and emits a single `WITH … SELECT` statement in topological order.

### Building an algebra

```python
from sqldim.core.query.dgm import (
    DGMQuery, QuestionAlgebra, ComposeOp,
    PropRef, ScalarPred, AND,
)

alg = QuestionAlgebra()

# Leaf CTEs — plain DGMQuery instances
alg.add("retail", DGMQuery().anchor("sale_fact", "s")
        .where(ScalarPred(PropRef("s", "channel"), "=", "retail")))
alg.add("premium", DGMQuery().anchor("sale_fact", "s")
        .where(ScalarPred(PropRef("s", "tier"), "=", "premium")))

# Compose with UNION — generates a new CTE that is the set UNION of both
alg.compose("retail", ComposeOp.UNION, "premium", name="combined")

print(alg.to_sql(final="combined"))
# WITH retail AS (...),
#      premium AS (...),
#      combined AS (SELECT * FROM retail  UNION  SELECT * FROM premium)
# SELECT * FROM combined
```

### ComposeOp reference

| Operator | SQL emitted | Use when |
|---|---|---|
| `UNION` | `UNION` (set) | Disjunctive queries — merge independent answer sets |
| `INTERSECT` | `INTERSECT` | Conjunctive queries — rows in both answer sets |
| `EXCEPT` | `EXCEPT` | Set difference — rows in left but not right |
| `WITH` | _right_ CTE uses left as its scope | Dependent chain — `right` references `left` |
| `JOIN` | `JOIN … ON …` | Cross-question correlation — requires `on=` clause |

### Semiring structure

For queries with the same result schema, read as *sets* of tuples,
`(Q_algebra, UNION, INTERSECT, ∅, Q_top)` is a semiring (§8.13):

- **`∅`** (`QuestionAlgebra.EMPTY_Q`) is the additive identity — a CTE that
  returns no rows.
- **`Q_top`** (`QuestionAlgebra.TOP_Q`) is the multiplicative identity — a CTE
  that returns all rows with no filter.

This algebraic structure underpins the Query DAG Minimisation optimiser. The
emitted set operations are SQL `UNION`, `INTERSECT` and `EXCEPT`, so the set
laws hold for the emitted SQL (see
[Query DAG Minimisation](#query-dag-minimisation-rule-11-extended)).

---

## Common Sub-expression Elimination (CSE)

When multiple CTEs share an **identical `WHERE` predicate** — detected via
canonical BDD node ID equality — `apply_cse` extracts the shared predicate into a
dedicated `__cse_<id>` CTE inserted before the group.  Each sharing CTE then
queries the pre-filtered result, avoiding repeated table scans.

```python
from sqldim.core.query.dgm import apply_cse, find_shared_predicates
from sqldim.core.query.dgm.bdd import BDDManager, DGMPredicateBDD

bdd = DGMPredicateBDD(BDDManager())

# Detect sharing (O(|CTEs|))
groups = find_shared_predicates(alg, bdd)
# → {bdd_id: ["retail", "premium"]} for identical predicates

# Apply CSE — returns new algebra, original untouched
optimised = apply_cse(alg, bdd)
```

The `__cse_*` CTE contains `SELECT * FROM <anchor_table> WHERE <pred_sql>`.
Downstream CTEs reference it without re-evaluating the predicate.  Both
`find_shared_predicates` and `apply_cse` are `O(|CTEs|)`.

---

## Query DAG Minimisation (Rule 11 Extended)

After composing an algebra, `apply_semiring_minimisation` (or
`QuestionAlgebra.minimize(bdd)`) eliminates redundant CTEs using the semiring
laws of the question algebra:

| Law | Condition | Result |
|---|---|---|
| Union idempotence | `Q ∪ Q` | `Q` |
| Union identity | `Q ∪ ∅` | `Q` |
| Containment absorption | `Q₁ ⊆ Q₂` → `Q₁ ∪ Q₂` | `Q₂` |
| Intersection idempotence | `Q ∩ Q` | `Q` |
| Intersection identity | `Q ∩ Q_top` | `Q` |
| Containment selection | `Q₁ ⊆ Q₂` → `Q₁ ∩ Q₂` | `Q₁` |

Containment (`Q₁ ⊆ Q₂`) is checked via `bdd.implies(id₁, id₂)` — the BDD
canonicalises predicates so that structurally equivalent filters share integer IDs.

```python
from sqldim.core.query.dgm import apply_semiring_minimisation
from sqldim.core.query.dgm.bdd import BDDManager, DGMPredicateBDD

bdd = DGMPredicateBDD(BDDManager())

# Idempotent union — Q ∪ Q = Q
alg = QuestionAlgebra()
alg.add("q", DGMQuery().anchor("orders"))
alg.compose("q", ComposeOp.UNION, "q", name="q_dup")
assert len(alg) == 2

minimal = alg.minimize(bdd)
assert len(minimal) == 1  # q_dup eliminated
```

The CTE count equals the number of nodes in the reduced DAG. That count is
minimal *within the canonical form*: no composition reachable by these rules
has fewer nodes. It is **not** a lower bound over every equivalent query: a
Band 2 composition can have a smaller equivalent that the rules do not find
(§8.14). The soundness of the rules (two compositions with one DAG node are
equivalent, `CLM-8.14-CANON`) is proved in the specification but not
independently evidenced ([claims register](../reference/dgm-claims.md)).

**Set semantics.** The elimination laws are set laws, and the algebra is a
Boolean algebra of sets (§8.13): `UNION`, `INTERSECT` and `EXCEPT` are emitted
as the SQL set operations, never `UNION ALL`. When an eliminated set operation
is replaced by a leaf, JOIN or WITH CTE, whose SQL can return a row twice, the
minimised algebra reads that CTE's distinct rows: `to_sql(final=...)` accepts
the eliminated name and selects `DISTINCT`, and a JOIN or WITH over it reads a
`SELECT DISTINCT` CTE. A minimised algebra returns the rows of the original.
Containment (`Q₁ ⊆ Q₂` by `bdd.implies`) is applied only between compositions
over one Band 1 skeleton (same anchor, joins and projection).

### QueryDAGManager — intern-table for the DAG

`QueryDAGManager` maps each unique `(op, left_id, right_id)` triple to a
single node ID — the same structural-sharing principle as BDD `make()`.
Idempotence and identity laws are applied inline at `make()` time without
requiring a BDD for the structural cases.

```python
from sqldim.core.query.dgm import QueryDAGManager, ComposeOp

mgr = QueryDAGManager()
q1 = mgr.leaf("q1")
q2 = mgr.leaf("q2")
union_id = mgr.make(ComposeOp.UNION, q1, q2)
same_id  = mgr.make(ComposeOp.UNION, q1, q2)   # shared — same node
assert union_id == same_id
```

---

## Optimisation Pipeline (Recommended Order)

For maximum SQL efficiency, apply the three optimisers in order:

```python
bdd = DGMPredicateBDD(BDDManager())

# Step 1 — eliminate duplicate CTEs (semiring laws, BDD containment)
step1 = alg.minimize(bdd)

# Step 2 — extract shared predicates into __cse_* CTEs
step2 = apply_cse(step1, bdd)

# Step 3 — emit final SQL ("my_final_cte": the name of your final CTE)
sql = step2.to_sql(final="my_final_cte")
```

---

## Supervisor and NL interface

The supervisor of §12 runs tool calls under the contract of §12.2:
authorization, budget reservation, bounded concurrency and typed failures.
The registry decides which tools run. A tool without an implementation is
registered `available = False` and returns `NOT_IMPLEMENTED` without running.
The [capability page](../reference/capabilities.md) lists, per deployment
configuration, which of the nine tools are available. With every component
configured, all nine are.

`dgm_query` needs a language model and a dataset that declares a DGM model.
Nobody is there to pick an option, so it runs the top-ranked one and its
explanation names the others.

`dgm_sensitivity_sweep` takes the result of a `dgm_query` and answers the same
question at other values of one of its filters. The filter is named by node
type, property and operator:

```json
{"source": "q1", "parameter": "Customer.country_code =", "values": ["US", "DE"]}
```

Each value is checked against the property's type, and the budget is checked
once for all of them, before anything runs. If a point fails, the call fails
and its error holds the points that were completed
([ADR 0019](../adr/0019-a-result-carries-its-question.md)).

`dgm_correlate` puts the answers of two `dgm_query` calls side by side:

```json
{"left": "sales", "right": "returns", "keys": ["Customer.region"]}
```

The keys must be exactly what both questions group by, and `Customer` must be
declared `Conformed` for the facts of both. Where one side has no row, its
count is 0 and its other measures are NULL. The call needs the `CORRELATE`
grant, which the command-line tools do not give
([ADR 0020](../adr/0020-correlate-aligns-delivered-answers.md)).

`dgm_explore_from` lists the valid questions one step from a `dgm_query`: change
the aggregate function, a grouping key or an edge, or add or remove a filter.

```json
{"source": "q1", "limit": 10}
```

The cheapest come first. A suggestion that adds a filter names it in `needs`
and leaves its value to you. `not_offered` counts valid questions this build
cannot run ([ADR 0021](../adr/0021-explore-suggests-only-structural-moves.md)).

`sqldim nl ask --dataset` answers a question through the fifteen-node graph of
§11.10 ([NL pipeline](../reference/nl-pipeline.md)) and runs only the option the
user picks. The heuristic demo path is separate: a keyword planner, template or
LLM-written SQL and nodes that confirm automatically. It runs only with
`--demo`, or always for `nl showtime` and `nl evals`, and every result carries
`demo = true` (D47, [ADR 0013](../adr/0013-explicit-demo-mode.md)).
Demo output is not a DGM result and is not conformance evidence.

---

## Related

- [Graph Analytics Roadmap](../architecture/graph-analytics-roadmap.md) — metadata-driven property graph tiers
- [Benchmark Suite ADR: Group O](../architecture/benchmark-suite.md#group-o-dgm-query-builder--throughput-semantics) — verified throughput and three-band measurement semantics
- [Semantic Layer Guide](../guides/semantic_layer.md) — higher-level query builder built on the same DuckDB backend
- [Full API Surface](../reference/api-surface.md#question-algebra-multi-cte-composition) — complete symbol reference
