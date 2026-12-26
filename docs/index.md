# sqldim: Unified Dimensional & Graph Modeling

`sqldim` is a Python toolkit that bridges **Kimball Dimensional
Modeling** and **Graph Analytics** using the same `SQLModel` definitions to power
both BI star schemas and network traversal queries.

## Navigation

| Section | Contents |
|---|---|
| **[Getting Started](./getting-started.md)** | New-user tutorial — install, define models, load data |
| [Motivation](./motivation/dimensional_modelling.md) | Why dimensional modelling and DGM — conceptual foundations |
| [Architecture](./architecture/overview.md) | Design choices — Medallion, Kimball, graph projection, quality design |
| [Features](./features/data_contracts.md) | Per-feature reference: contracts, observability, DGM query algebra, graph, medallion, notifications |
| **[Guides](./guides/lazy_loaders.md)** | How-to guides: lazy loaders, vectorised ETL, semantic layer |
| **[Reference](./reference/api-surface.md)** | Full public API surface, fact types, sinks, CLI, exceptions, datasets |
| [Patterns](./patterns/dual_paradigm.md) | Good practices: hybrid SCD, dual-paradigm modelling |
| [Specification](./motivation/dimensional_graph_modelling.md) | The DGM specification (v0.27, Draft) and its ADRs in [`adr/`](./adr/) |
| **[Capabilities](./reference/capabilities.md)** | What the DGM layer implements today, generated from the code |

---

## The Pain Points We Solve

1. **The "Two-Schema" Tax** — `sqldim` gives you SQL reporting AND graph relationships
   from the same schema using recursive CTEs.
2. **SCD Hell** — vectorised, automated SCD engine handles Types 1, 2, 3, and 6.
3. **Rigid Star Schemas** — Hybrid SCD stores flexible versioned metadata in JSONB
   alongside typed columns.
4. **Point-in-Time Join Logic** — the Semantic Query Layer resolves `AS OF` joins
   automatically.

---

## Core Pillars

- **Dimensional Core** — SCD Types 1–6, surrogate-key resolution, grain validation.
- **Dimensional Graph Model (DGM)** — three-band query algebra (`B1 ∘ B2? ∘ B3?`) unifying dimensional analysis with graph modelling.
  The implementation covers part of the draft specification; see
  [features/dimensional_graph_model.md](./features/dimensional_graph_model.md) and the generated
  [capability page](./reference/capabilities.md). Its natural-language interface is a demonstration only (D47).
- **Graph Extension** — vertex/edge projection, recursive-CTE traversal, `SchemaGraph`.
- **Vectorised ETL** — Narwhals adapters for Polars, Pandas and DuckDB.
  See [guides/vectorized_etl.md](./guides/vectorized_etl.md).
- **Semantic Layer** — fluent query builder with automatic point-in-time resolution.
  See [guides/semantic_layer.md](./guides/semantic_layer.md).
- **Open Table Formats** — Apache Iceberg and Delta Lake sinks and sources. Their writes are
  executed against real storage in CI, and neither has a merge ([backend matrix](./reference/dgm-backend-matrix.md)).
  See [guides/big_data.md](./guides/big_data.md).

---

## Pattern Catalog

- [Hybrid SCD (Columns + JSONB)](./patterns/hybrid_scd.md)
- [The Dual-Paradigm Model (Dim + Vertex)](./patterns/dual_paradigm.md)

---

## Motivation

- [Dimensional Modelling](./motivation/dimensional_modelling.md) — Kimball foundations and why star schemas matter
- [Dimensional Graph Modelling](./motivation/dimensional_graph_modelling.md) — how DGM unifies analytics and graph traversal

---

## Reference Index

| Reference | Description |
|---|---|
| [Capabilities](./reference/capabilities.md) | What the DGM layer implements, generated from the code |
| [DGM Conformance](./reference/dgm-conformance.md) · [Backend Matrix](./reference/dgm-backend-matrix.md) · [Claims](./reference/dgm-claims.md) | Generated evidence: semantic cases, executed backends, theorem evidence levels |
| [NL Pipeline](./reference/nl-pipeline.md) | The §11.10 graph: each component, its contract and its test |
| [NL Interpretation Audit](./reference/nl-interpretation-audit.md) | What the NL layer does with an unclear or incomplete question, with the test that shows it, and the gaps to fill |
| [NL Interpretation Contract](./reference/nl-interpretation-contract.md) | When a question in words may run, what is asked when it may not, and which types hold it today |
| [DGM Benchmark Protocol](./reference/dgm-benchmark.md) | DGM-AB: which capabilities it evaluates, on what evidence, and how a run is recorded |
| [DGM Benchmark Reference Model](./reference/dgm-benchmark-model.md) | The shop model DGM-AB asks about: types, relationships, annotations and tables |
| [DGM Benchmark Data Contract](./reference/dgm-benchmark-data.md) | What the rows of DGM-AB must satisfy, a small shop with the difficult situations, and data that must be refused |
| [DGM Benchmark Results](./reference/dgm-benchmark-results.md) | The recorded run of the SEM track on the hand-written shop: rates, and every case that did not end as declared |
| [API Surface](./reference/api-surface.md) | Every public name exported from `sqldim` |
| [Fact Types](./reference/fact_types.md) | Transaction, snapshot, accumulating, cumulative, activity |
| [SCD Processors](./reference/scd_processors.md) | SCD engine internals and configuration |
| [Sinks](./reference/sinks.md) | DuckDB, PostgreSQL, Parquet, Delta, MotherDuck, Iceberg |
| [Sources](./reference/sources.md) | SourceAdapter and built-in adapters |
| [Loader](./reference/loader.md) | DimensionalLoader and lazy loader variants |
| [Dimensions](./reference/dimensions.md) | DateDimension, TimeDimension, prebuilt helpers |
| [Schema Graph](./reference/schema_graph.md) | FK-graph introspection |
| [Lineage](./reference/lineage.md) | Column-level lineage tracking |
| [Session](./reference/session.md) | AsyncDimensionalSession |
| [Config](./reference/config.md) | SqldimConfig and environment variables |
| [Exceptions](./reference/exceptions.md) | Full exception hierarchy |
| [CLI](./reference/cli.md) | Command-line interface |
| [Example Datasets](./reference/datasets.md) | BaseSource, Dataset, domain catalogue |
