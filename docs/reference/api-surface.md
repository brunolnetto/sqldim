# Reference: Public API Surface

All names below are importable directly from `sqldim`:

```python
from sqldim import DimensionModel, SCD2Mixin, DimensionalLoader, DuckDBSink
```

Sub-packages (`sqldim.core.*`, `sqldim.sinks`, etc.) are also importable
directly but the root module is the stable, versioned surface.

---

## Core Schema

| Name | Kind | Description |
|---|---|---|
| `Field` | class | SQLModel field factory with dimensional metadata |
| `DimensionModel` | class | Base class for dimension tables |
| `FactModel` | class | Base class for fact tables |
| `BridgeModel` | class | Base class for bridge (M:N resolution) tables |
| `TransactionFact` | class | Transaction-grain fact table |
| `PeriodicSnapshotFact` | class | Periodic-snapshot fact table |
| `AccumulatingFact` | class | Accumulating-snapshot fact table |
| `CumulativeFact` | class | Cumulative metrics fact table |
| `ActivityFact` | class | Activity-stream fact table |
| `SCD2Mixin` | mixin | Adds `valid_from`/`valid_to`/`is_current` SCD2 columns |
| `SCD3Mixin` | mixin | Adds previous-value SCD3 columns |
| `DatelistMixin` | mixin | Adds a date-list column for multi-date grain |
| `CumulativeMixin` | mixin | Adds cumulative aggregation bookkeeping columns |
| `SchemaGraph` | class | Kimball schema graph (FK traversal) |
| `backfill_scd2` | function | Backfill SCD2 effective dates from snapshot data |
| `DWSchema` | class | Orchestrates dimension + fact table creation |

---

## Graph Extension

| Name | Kind | Description |
|---|---|---|
| `VertexModel` | class | Base class for vertex (node) tables |
| `EdgeModel` | class | Base class for directed-edge tables |
| `Vertex` | class | Lightweight vertex reference |
| `GraphModel` | class | Combined vertex + edge schema |
| `TraversalEngine` | class | Recursive-CTE graph traversal |
| `GraphSchemaGraph` | class | Graph-specific schema topology |
| `GraphSchema` | class | Graph schema descriptor |

---

## Narwhals / Vectorised ETL

| Name | Kind | Description |
|---|---|---|
| `NarwhalsAdapter` | class | Adapts Polars / Pandas / DuckDB frames for SCD processing |
| `NarwhalsSCDProcessor` | class | Vectorised SCD2 processor via Narwhals |
| `NarwhalsHashStrategy` | class | Row-hash change-detection strategy |
| `col` | function | Column reference for `TransformPipeline` |
| `TransformPipeline` | class | Composable column-transform pipeline |
| `backfill_scd2_narwhals` | function | Narwhals SCD2 backfill variant |

---

## Lazy Loaders

| Name | Kind | Description |
|---|---|---|
| `LazyTransactionLoader` | class | Transaction-grain incremental loader |
| `LazySnapshotLoader` | class | Periodic-snapshot incremental loader |
| `LazyAccumulatingLoader` | class | Accumulating-snapshot loader |
| `LazyCumulativeLoader` | class | Cumulative-metrics loader |
| `LazyBitmaskLoader` | class | Bitmask-encoded metrics loader |
| `LazyArrayMetricLoader` | class | Array-metric loader |
| `LazyEdgeProjectionLoader` | class | Edge-projection loader |

---

## SCD Engine

| Name | Kind | Description |
|---|---|---|
| `SCDHandler` | class | Low-level SCD merge/upsert handler |
| `SCDResult` | class | Result of an SCD merge operation |
| `DimensionalLoader` | class | High-level dimension loader (wraps `SCDHandler`) |
| `SKResolver` | class | Surrogate-key resolution helper |

---

## Sinks

| Name | Kind | Description |
|---|---|---|
| `SinkAdapter` | class | Abstract base for all sinks |
| `DuckDBSink` | class | In-process DuckDB sink |
| `PostgreSQLSink` | class | PostgreSQL sink |
| `ParquetSink` | class | Parquet file sink |
| `DeltaLakeSink` | class | Delta Lake table sink |
| `MotherDuckSink` | class | MotherDuck (cloud DuckDB) sink |
| `IcebergSink` | class | Apache Iceberg sink |

---

## Sources

| Name | Kind | Description |
|---|---|---|
| `SourceAdapter` | class | Abstract base for all sources |
| `coerce_source` | function | Normalise a raw dataframe or path to a `SourceAdapter` |
| `ParquetSource` | class | Parquet file source |
| `CSVSource` | class | CSV file source |
| `DuckDBSource` | class | DuckDB table/query source |
| `PostgreSQLSource` | class | PostgreSQL table/query source |
| `DeltaSource` | class | Delta Lake table source |
| `SQLSource` | class | Arbitrary SQL string source |
| `StreamSourceAdapter` | class | Abstract streaming source |
| `StreamResult` | class | Result container for streaming reads |
| `CSVStreamSource` | class | CSV file streaming source |
| `ParquetStreamSource` | class | Parquet streaming source |

---

## Session

| Name | Kind | Description |
|---|---|---|
| `AsyncDimensionalSession` | class | Async context manager for batched dimensional writes |

---

## Config

| Name | Kind | Description |
|---|---|---|
| `SqldimConfig` | class | Runtime configuration (memory limits, spill thresholds, etc.) |

---

## Medallion

| Name | Kind | Description |
|---|---|---|
| `Layer` | enum | `BRONZE` / `SILVER` / `GOLD` medallion layers |
| `MedallionRegistry` | class | Registers models per layer and builds Silver in dependency order |
| `ModelKind` | enum | Dimension / Fact / Bridge |
| `SilverBuildOrder` | class | Resolved topological build order |

---

## DGM Query Algebra

### Single-Query Layer

| Name | Kind | Description |
|---|---|---|
| `DGMQuery` | class | Three-band query builder (`B1 ∘ B2? ∘ B3?`) |
| `PropRef` | class | Property reference — valid in B1 `where` |
| `AggRef` | class | Aggregation reference — valid in B2 `having` |
| `WinRef` | class | Window-function reference — valid in B3 `qualify` |
| `ScalarPred` | class | Scalar equality / comparison predicate |
| `PathPred` | class | Graph-path membership predicate (`EXISTS` subquery) |
| `AND` | class | Logical conjunction of predicates (variadic) |
| `OR` | class | Logical disjunction of predicates (variadic) |
| `NOT` | class | Logical negation; `NOT(NOT(T)) ≡ T` at construction time |
| `VerbHop` | class | Hop via a named verb (`dim → fact`) edge |
| `VerbHopInverse` | class | Reverse hop against the natural verb direction |
| `BridgeHop` | class | Hop via a bridge (`dim → dim`) structural edge |
| `Compose` | class | Sequential composition of two path segments |

### Question Algebra (Multi-CTE Composition)

The **question algebra** is the formal closure of valid DGM queries under the five
CTE composition operators (§8.13 of the DGM spec). It lets you build complex query
families as ordered CTE chains and emit a single `WITH … SELECT` statement.

| Name | Kind | Description |
|---|---|---|
| `ComposeOp` | enum | Five CTE operators: `UNION`, `INTERSECT`, `EXCEPT`, `WITH`, `JOIN` |
| `ComposedQuery` | class | Named CTE wrapper around a `DGMQuery` leaf or composed SQL fragment |
| `QuestionAlgebra` | class | Ordered registry of CTEs; emits `WITH … SELECT`; supports chained `.compose()` calls |

```python
from sqldim.core.query.dgm import QuestionAlgebra, ComposeOp, DGMQuery
from sqldim.core.query.dgm.bdd import BDDManager, DGMPredicateBDD

bdd = DGMPredicateBDD(BDDManager())
alg = QuestionAlgebra()
alg.add("retail_sales", DGMQuery().anchor("sale_fact", "s").where(...))
alg.add("premium_sales", DGMQuery().anchor("sale_fact", "s").where(...))
alg.compose("retail_sales", ComposeOp.UNION, "premium_sales", name="all_sales")

minimized = alg.minimize(bdd)   # apply semiring laws (see below)
sql = minimized.to_sql(final="all_sales")
```

### BDD — Canonical Predicate Representation

sqldim uses a Binary Decision Diagram (BDD) internally to canonicalise `WHERE`
predicates and drive containment-based query optimisation.  These symbols are part
of the public DGM API for users who build custom optimisation passes. Import
`BDDManager`, `DGMPredicateBDD` and `TRUE_NODE_ID` from `sqldim.core.query.dgm.bdd`;
`sqldim.core.query.dgm` does not re-export them.

| Name | Kind | Description |
|---|---|---|
| `BDDManager` | class | Raw BDD: `make()`, `apply()`, `negate()`, `restrict()` |
| `DGMPredicateBDD` | class | Higher-level BDD manager: `compile(pred)`, `implies(u, v)`, `equivalent(u, v)` |
| `TRUE_NODE_ID` | `int` | BDD ID for the tautology node (`1`) |
| `NotTrue` | predicate | `(φ) IS NOT TRUE`; two-valued; produced by FORALL elimination |

`DGMPredicateBDD` follows §6.1. A variable is an atom in canonical form, so two
separately built `x > 5` are one variable and `x ≥ 5` is `NOT (x < 5)`.
`compile(pred)` returns `T⁺(pred)`, the BDD of "pred is TRUE". Every Ref is nullable
unless it is passed in `DGMPredicateBDD(manager, non_nullable={"t.x", …})`. The
questions are decided relative to the axioms Δ of the atoms compiled so far:

- Δ_excl;
- Δ_null;
- the order theory over numbers, dates and timestamps;
- equality over strings (`s = 'a'` and `s = 'b'` exclude each other).

A string's order depends on its collation, so its order comparisons get the order
axioms only when the Ref declares one, in
`DGMPredicateBDD(manager, collations={"t.s": "binary"})` (`binary` compares by code
point; another collation raises `ValueError`). Without one they stay opaque atoms.
FORALL is eliminated by CTL duality with `NotTrue` and the REQUIRE_WITNESS guard,
PREVIOUSLY included (guarded by `PathPred(EXISTS, PREVIOUSLY, TRUE)`). A FORALL
with a non-ALL strategy stays an opaque atom.

### CSE — Common Sub-expression Elimination

When multiple CTEs share an identical `WHERE` predicate (same canonical BDD node),
`apply_cse` extracts it once into a shared `__cse_<id>` CTE before the group.

| Name | Kind | Description |
|---|---|---|
| `find_shared_predicates` | function | `O(|CTEs|)` scan → `{bdd_id: [cte_names]}`; detects sharing groups |
| `apply_cse` | function | Returns a *new* `QuestionAlgebra` with injected `__cse_*` CTEs |

### Query DAG Minimisation (Rule 11 Extended)

Applies the semiring elimination laws to a `QuestionAlgebra` before SQL
emission. The result is minimal within the canonical form, not over every
equivalent query (§8.14), and its soundness (`CLM-8.14-CANON`) is
checked on a small domain only. The laws are set laws, and `UNION`, `INTERSECT` and
`EXCEPT` emit the SQL set operations (§8.13), so a minimised algebra returns
the rows of the original; an eliminated name stays valid as `final=`:

| Law | Rule |
|---|---|
| `Q ∪ Q = Q` | Union idempotence |
| `Q ∪ ∅ = Q` | Union identity |
| `Q₁ ⊆ Q₂ → Q₁ ∪ Q₂ = Q₂` | Containment absorption |
| `Q ∩ Q = Q` | Intersection idempotence |
| `Q ∩ Q_top = Q` | Intersection identity |
| `Q₁ ⊆ Q₂ → Q₁ ∩ Q₂ = Q₁` | Containment selection |

| Name | Kind | Description |
|---|---|---|
| `QueryDAGNode` | dataclass | Immutable DAG node: `(node_id, op, left_id, right_id)` |
| `QueryDAGManager` | class | Unique-table DAG: `leaf(name)`, `make(op, l, r)`; structural elimination inline |
| `apply_semiring_minimisation` | function | Main entry point: `(algebra, bdd) → QuestionAlgebra`; `len(result) ≤ len(algebra)` |

`QuestionAlgebra.minimize(bdd)` is a convenience wrapper for
`apply_semiring_minimisation(algebra, bdd)`.

---

## Exceptions

| Name | Inherits | Raised when |
|---|---|---|
| `SqldimError` | `Exception` | Base class for all sqldim errors |
| `SchemaError` | `SqldimError` | Model definition is invalid |
| `GrainViolationError` | `SqldimError` | Fact rows violate declared grain |
| `NaturalKeyError` | `SqldimError` | Natural-key constraint violated |
| `SCDError` | `SqldimError` | SCD merge / handler failure |
| `DestructiveOperationError` | `SqldimError` | Prevented destructive DDL |
| `LoadError` | `SqldimError` | Loader failure |
| `SKResolutionError` | `SqldimError` | Surrogate-key lookup failed |
| `IdempotencyError` | `SqldimError` | Duplicate load detected |
| `MigrationError` | `SqldimError` | Schema migration failure |
| `DestructiveMigrationError` | `MigrationError` | Migration would drop data |
| `SemanticError` | `SqldimError` | Semantic-layer query construction error |
| `InvalidJoinError` | `SqldimError` | Join path is invalid |
| `GrainCompatibilityError` | `SqldimError` | Incompatible grains in join |
| `TransformTypeError` | `SqldimError` | Type mismatch in transform pipeline |

---

## Example Datasets (separate package)

`sqldim.examples.datasets` is **not** part of the core API but ships alongside
it for use in tests and tutorials.  Key public names:

| Name | Import path | Description |
|---|---|---|
| `Dataset` | `sqldim.examples.datasets` | FK-ordered multi-source dataset |
| `BaseSource` | `sqldim.examples.datasets.base` | Single-table OLTP adapter base class |
| `DatasetFactory` | `sqldim.examples.datasets.base` | Registry for sources and datasets |

See [reference/datasets.md](./datasets.md) for the full datasets reference.
