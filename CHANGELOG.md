# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `IcebergWriteIdSink` runs a `PipelineArtifact` write into an Iceberg table: an
  append, or a merge that replaces the rows of one window. The rows and the
  `write_id` are one commit, so a failed run changes nothing and a repeated one
  writes nothing twice. A merge needs a merge-on-read table (#265).
- `turn_trace` and `NLSession.trace` say what each stage of a natural-language
  question did, which query ran, and which stage stopped it. `dgm_query` returns
  the same in `ToolCallResult.trace`. A model that could not be reached is told
  apart from a stage that broke and from a question that cannot be run (D61,
  ADR 0026).

### Changed
- `K_SHORTEST(k)` with a `k` that is not a whole number of at least 1 raises
  `InvalidQuery`, which names §3.3. It raised `UnsupportedConstruct`, as if another
  backend could answer it (#297).
- **Behaviour change:** in Having, Window and Qualify, a bare name that the query
  defines is its output, whatever columns the tables have. DuckDB preferred a column of
  the same name: `RANK() OVER (ORDER BY revenue)` over `revenue = SUM(o.revenue)`
  failed, and read a GroupBy key called `revenue` with no error. The SQL now repeats
  the expression in place of the name. Over a declared model, a property read after an
  aggregation that consumed its alias is refused with `InvalidQuery` (§5.2.3, #296).
- **Behaviour change:** with `DGMPlanner(model=…)`, `as_of(τ)` applies to every hop, by
  the validity window that the model declares for its table. It was ignored inside a
  `PathPred`, so an edge that had ended still satisfied the condition. A path join to
  a table with no window failed in DuckDB, and now has no condition. A version that a
  fact stores is read as it is. An `OR` in the `on` of a join no longer escapes the
  condition, also without a model (#300).
- **Behaviour change:** `COUNT(x)` of an alias counts the instances of `x`, as
  `COUNT(x.key)` does. Over a path join it counted the joined rows. In an outer join, a
  row where `x` is bound to nothing counted as one, and now counts as zero, also with
  `over="PATHS"`. A drill-across accepts the form. Over a declared model, `COUNT` of a
  column with no alias is refused when the query has more than one alias (#295).
- **Behaviour change:** with `DGMPlanner(model=…)`, `as_of(τ)` chooses the version of an
  Anchor on a dimension with history. Every version was read, so an entity could
  appear once for each of its versions. Facts that store an earlier version key are
  still found. Without `as_of`, or without a model, nothing changes (D62, ADR 0027,
  #294).
- **Behaviour change:** `dgm_what_can_i_answer` lists each question once. It listed
  `x ≠ ?` also as `NOT(x = ?)`, and the same for `<` and `≥`, and `>` and `≤`. A
  negated comparison is written with the opposite operator. A filter that negates
  one of two opposite comparisons on one property, such as
  `x = ? AND NOT(x ≠ ?)`, is no longer listed: it needs two values for one
  operator, which the enumeration leaves out. A stored question of either form is
  no longer a point of the move graph (#283).
- The specification corrects eleven statements that a review of its 30 claims
  refuted or found too broad: the Datalog translation of paths with a minimum
  length (§8.13), containment between different joins (§8.14), the bounds that
  question completeness needs (§8.11), and §8.1, §8.2, §8.6, §8.9 and §8.15.
  No code changes: the queries checked already agreed with the corrected text
  (#282).
- The specification answers VIOLATED for `RECURRENCE(good, win)` on an open trace
  once a period of `win` is over without `good`. It answered UNDETERMINED until the
  trace closed. `sqldim` has no monitor, so no result changes (#282).
- **Behaviour change:** `update_milestones` keeps a milestone that is already set,
  as its documentation said. The DuckDB, PostgreSQL, MotherDuck and Parquet sinks
  replaced it with the new value, also through `LazyAccumulatingLoader`. To correct
  a recorded milestone, update the table itself (#268).
- **Behaviour change:** a batch that gives one key different values is refused by
  `update_attributes`, `rotate_attributes` and `update_milestones`, with
  `SinkUnsupported` and before anything is written. PostgreSQL kept the first value,
  a rotation in DuckDB and MotherDuck the last. Equal rows count as one; DuckDB
  used to refuse them (#271).
- **Behaviour change:** the lazy SCD processors (types 1 to 6, and the metadata
  variant of type 2) and `LazyAccumulatingLoader` insert one row per key. They gave
  a key that a batch brings twice two current versions, so its facts counted
  twice. Equal rows now count as one. Rows that differ in any column raise
  `SinkUnsupported` before anything is written; `process_stream()` counts that
  batch as failed. The loader joins the rows of a new key, as it does for a stored
  one. To keep the latest row of each key, select it in the source or pass
  `deduplicate_by` to `process_stream()` (#273).
- MotherDuck is declared *partial* for every query capability and for its sink,
  because nothing has run on it. No query or write is refused for that. The
  backend matrix counts apart what was checked only as SQL or as a plan (#264).
- **Behaviour change:** `DGMQuery.join_dim` no longer answers a missing SCD
  version with NULL attributes. The query raises `MissingVersion`, unless it
  states `node_resolution="LAX"`, which leaves those facts out (D60, ADR 0025).
  A query that meets no missing version is answered as before.
- **Behaviour change:** `DGMQuery.path_join` drops a node that has no path
  instance, as the specification says (§5.2.1, ADR 0023). It used to keep the
  node with NULLs, so a query can now return fewer rows. Pass `optional=True`
  to keep it. Plans and question specs stored before this keep their answers.
- **Behaviour change:** `sqldim nl ask --dataset` and `dgm_query` compute the
  aggregate function that the question states, and no other. “Total unit price”
  is refused with the rule it breaks; it used to be answered with another
  function. Without a user, an additive measure with no stated function is
  summed, and the answer says so. Words that changed nothing in the query are
  reported (D58, ADR 0024).
- A question that `dgm_query` cannot answer now has a `cause` and, when it is
  known, the `rule` it breaks. A valid question that this build cannot run is
  `UNSUPPORTED`; it used to be `INVALID_ARGUMENTS`.
- **Behaviour change:** `dgm_query` no longer answers with the first reading of a
  question that has several. It runs all of them within the budget of the call.
  If the answers are equal it returns that answer, and if not it is `REJECTED`
  with `NEEDS_CLARIFICATION` and the readings (D58, ADR 0024). It can now run
  more queries per question, and it asks more often.
- `sqldim nl ask --dataset` asks what an unknown word means and continues the
  same question with the answer. It used to end with an error (D59). A host that
  runs the graph itself must handle this new `term` question.
- The explanation of a result may not state a number that is not in the facts the
  language model was given. After two retries the result is shown without it (D61).

### Fixed
- **Wrong data:** `ParquetSink` stores each value with the type of the table, and
  finds its column by name. A batch that brought a column with another type, such
  as 1.5 for a column of integers, was read as 1.5 in some tables and as 2 in
  others, or made the table unreadable. The metadata variant did the latter to about
  one table in three. A column that the table lacks raises `SchemaError`. To repair
  a table, run `Compactor.compact`, which now unites the types of the files (#288).
- An SCD processor can load a Parquet table that does not exist yet, and creates it.
  It failed because the table had no file (#288).
- `LazySCDMetadataProcessor` takes an empty batch, and writes to MotherDuck, whose
  sink now has `write_named` (#288).
- `ParquetSink` refuses to append to a table written before #178, which could not be
  read afterwards. Run `migrate_legacy_parquet` first (#288).
- `Compactor` refuses, also without `partition_by`, a file that lacks a column which
  its directory names (#288).
- **Behaviour change:** `SCDHandler` with a type 1 model overwrites only the tracked
  columns. It stored the others too, but only when a tracked one changed (#288).
- `SCDHandler` with a type 3 model stores the change of a tracked column that has no
  previous one, as type 1 does. The change was lost and reported as made (#288).
- In types 2 and 6 of `SCDHandler`, a version starts exactly when the one before it
  ends. A query for a moment between them found no version (#288).
- **Lost changes:** `SCDHandler` with a type 3 model stored no change, and reported
  that it did, when the pair was declared as `docs/reference/dimensions.md` showed
  or only by the `prev_*` names of `SCD3Mixin`. Every form works now. A row
  that lost a change keeps the old value until its next one: to correct such a
  table, set its `checksum` to NULL and load the source again (#288).
- `SCDHandler` and `NarwhalsSCDProcessor` store a change that the checksum hides:
  one that only moves a `|` to the next column, and NULL to an empty text
  (`NarwhalsSCDProcessor`) or to the text `None` (`SCDHandler`). The `checksum`
  column keeps its formula (#288).
- **Behaviour change:** the lazy SCD processors and `NarwhalsSCDProcessor` refuse a
  batch that has a row without a natural key, with `SinkUnsupported`. Types 1 to 6
  inserted that row again at each load, and the metadata variant dropped it without
  notice. Filter these rows in the source (#288).
- `NarwhalsSCDProcessor` makes one version of a key that a batch brings twice with
  equal rows, and refuses rows that differ, as the lazy processors do (#288).
- **Wrong data:** a type 2 load into `ParquetSink` or `MotherDuckSink` closed the
  current version of every key when one key changed, and so did the metadata
  variant into `ParquetSink`. Only the keys that changed are closed now. The
  versions closed by mistake are still in the table: they end at a moment when no
  other version of their key starts (#288).
- **Wrong data:** `PostgreSQLSink.write` and `MotherDuckSink.write` stored the
  columns by position, so a table with its columns in another order got values in
  the wrong columns. They insert by name, as `DuckDBSink` does. A column that the
  table lacks raises `SchemaError` and nothing is written: rows with other names
  than the table, which were stored by position before, are now refused (#288).
- The lazy SCD processors store a change from NULL to an empty text or back, and
  one that only moves a `|` from a column to the next. The `checksum` is equal in
  both cases, so they reported the row as unchanged. The formula of the `checksum`
  column stays, and equal loads make no versions. The first load makes a version of
  each key whose change was missed (#279).
- `LazyType4Processor` and `LazyType5Processor` load a row with a NULL in a column
  of the mini-dimension. They left it out of the dimension without an error, and
  each load added the profile to the mini-dimension again. `upsert` of the DuckDB
  and MotherDuck sinks treats a NULL as equal to another NULL (#279).
- Type 3 with several pairs of columns rotates only the pairs that changed. A
  change in one pair replaced the previous values of all the others, in
  `rotate_attributes` of every sink and in `SCDHandler`. Previous values that were
  lost do not come back (#277).
- `LazyType6Processor` compares a batch in the types of the table. An integer in a
  `DECIMAL(10,2)` column made a new version at every load (#277).
- `LazyType3Processor` on `ParquetSink` no longer fails at random when the column
  is not text (#277).
- `LazyType1Processor` and `LazyType3Processor` compare a batch with the values
  stored now. They compared it with the ones inserted first, so a value that went
  back to the first one was reported as unchanged and not stored. An equal load
  counted as a change, and in type 3 it replaced the previous value. A wrong value
  is corrected by the next load of its key; a previous value that was lost is not
  (#275).
- `ParquetSink.update_attributes` stores a new value of NULL. It kept the old one
  (#275).
- `ParquetSink` no longer stores a row twice when a batch has two rows for its key
  (#271).
- The `Lazy` loaders and SCD processors can write to PostgreSQL. They failed with a
  `TypeError`, because `PostgreSQLSink.write()` did not take `batch_size` (#268).
- `IcebergSink` works against a real catalog, and CI runs it on one (#265).
  `current_state_sql()` can read the table that the sink wrote, `close_versions()`
  works on a `DATE` or `TIMESTAMP` column and on a composite key, and `write()`
  matches columns by name. `update_attributes()` and `rotate_attributes()` no
  longer change versions that are already closed.
- `OTLPSpanExporter` and `OTLPMetricExporter` work. They failed to start even with
  `sqldim[otel]` installed, asking the user to install it. Counters and gauges now
  use the methods OpenTelemetry has for them, and a span keeps its own start and end.

## [1.0.0] - 2026-03-17

### Added
- Core Kimball models: `DimensionModel`, `FactModel`, `BridgeModel`
- SCD Type 1, 2, 3, and 6 processors with vectorized change detection
- `SCD2Mixin`, `SCD3Mixin`, `DatelistMixin`, `CumulativeMixin` mixins
- Fact types: `TransactionFact`, `PeriodicSnapshotFact`, `AccumulatingFact`, `CumulativeFact`, `ActivityFact`
- `DimensionalLoader` with topological dependency resolution and `SKResolver`
- Specialized loaders: `CumulativeLoader`, `BitmaskerLoader`, `ArrayMetricLoader`, `EdgeProjectionLoader`
- Narwhals-backed vectorized processing: `NarwhalsAdapter`, `NarwhalsSCDProcessor`, `TransformPipeline`
- Dual-paradigm graph extension: `VertexModel`, `EdgeModel`, `GraphModel`, `TraversalEngine`
- Sinks: DuckDB, PostgreSQL, MotherDuck, Parquet, Apache Iceberg, Delta Lake
- Sources: CSV, Parquet, Kafka
- Medallion architecture: `Layer`, `MedallionRegistry`, `SilverBuildOrder`
- Data contracts: schema enforcement, SLA checks, freshness rules
- `AsyncDimensionalSession` for async workflow support
- `SqldimConfig` with environment variable support (`SQLDIM_` prefix)
- Alembic-based schema migrations via CLI
- CLI: `schema graph`, `migrations generate`, `example run`
