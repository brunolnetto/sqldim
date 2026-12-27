# DGM backend matrix

Which query targets, execution paths and sinks sqldim supports, and the
executed evidence for each claim. Built for issue #138 (AUD-10) on the
conformance suite of #137 (`docs/reference/dgm-conformance.md`): the same
cases and the same oracle run against every backend; nothing in the oracle
was changed to agree with an implementation.

## How it is built

- **Declarations** live in `sqldim/core/query/dgm/planner/_capabilities.py`.
  Each `QueryTarget` and `SinkTarget` has a `Profile`: per capability,
  *supported*, *partial* or *unsupported*, with a note, plus the emitter that
  produces its statements and the engine version the declaration was verified
  against. `DGMPlanner.plan_query` reads them: a target with no emitter raises
  `UnsupportedCapability` (a subclass of `UnsupportedConstruct`) and is never
  routed to another target. `CypherExporter` and `SPARQLExporter` raise the
  same error for a plan built for another target instead of relabelling its
  text. Two execution paths that are not planner targets have profiles of
  their own: `DGMQuery.to_sql()` and PG(DD).
- **Evidence** comes from the conformance backends (`tests/conformance/runners/`):
  - `pg-duckdb-plan-ir`: the plan IR's SQL executed by DuckDB over tables
    stored in PostgreSQL (DuckDB's postgres extension, the PG(DD) column of
    §6.4). Each case gets a fresh schema on a real server.
  - `planner-refusals`: each query planned for every target without an
    emitter. A case passes only if all of them raise `UnsupportedCapability`.
  - `dgm-write-plan`: planner Rules 8 and 10 per sink.
  - `sink-duckdb`, `sink-parquet`, `sink-postgresql`, `sink-delta`,
    `sink-iceberg`: each
    `SinkAdapter` writes the fixture, closes SCD2 versions and reads the rows
    back from real storage. A sink that refuses an operation with
    `SinkUnsupported` counts as a refusal.
  - `sink-*` `sink_sql` cases, which also run for MotherDuck: every
    statement a sink sends is captured by a recording connection and parsed by
    DuckDB's parser. That checks the statements, not their effect.
  - `artifact-duckdb`, `artifact-postgresql`: `ArtifactRuntime` executes a
    MERGE write plan, which replaces the rows of one window, and the table is
    read back. A sink adapter has no MERGE of its own. The runtime refuses
    every other sink (`UnsupportedOperation`).
- **Consistency** is checked by `tests/conformance/test_backend_matrix.py`:
  - a *supported* capability has only passing cases, and at least one of them
    ran on the backend. Captured SQL and a write plan are not enough;
  - a *partial* capability with no case that ran says *not executed* in its
    note;
  - an *unsupported* one has only refusals: a case passes there only when the
    specification itself rejects it;
  - every `QueryTarget` and `SinkTarget` has a row;
  - the committed matrix below is the generated one.

A capability with no case that ran is shown as *not executed* or *no case*,
never as passing. Cases of a backend that needs a PostgreSQL server are
skipped locally when `SQLDIM_PG_HOST` is unset, and are an error under CI
(`CI=true`), where the `postgres` service container provides the server.

Regenerate with `PYTHONPATH=. python -m tests.conformance.backend_matrix --write`.

## Matrix

<!-- BEGIN GENERATED: tests/conformance/backend_matrix.py -->

### Backends

| Backend | Declared by | Emitter | Version | Evidence | Executed in CI |
|---|---|---|---|---|---|
| DuckDB, plan IR | `SQL_DUCKDB` | plan IR → DuckDB SQL (#148) | DuckDB 2.0.1 | `duckdb-plan-ir` | yes |
| DuckDB, `DGMQuery.to_sql()` | `DGMQuery.to_sql()` | DGMQuery.to_sql() → DuckDB SQL | DuckDB 2.0.1 | `duckdb-dgmquery` | yes |
| PostgreSQL via DuckDB (PG(DD)) | `SQL_DUCKDB over PostgreSQL (PG(DD))` | plan IR → DuckDB SQL (#148), executed by DuckDB's postgres extension | DuckDB 2.0.1 postgres extension | `pg-duckdb-plan-ir` | yes, against the `postgres:19` service container (`SQLDIM_PG_HOST`); skipped locally without a server |
| MotherDuck | `SQL_MOTHERDUCK` | plan IR → DuckDB SQL (#148), the SQL_DUCKDB emitter | not verified | — | **not executed** — needs a MotherDuck account and `MOTHERDUCK_TOKEN`; running its SQL on local DuckDB would be DuckDB evidence, not MotherDuck |
| PostgreSQL, native SQL | `SQL_POSTGRESQL` | **none** | — | `planner-refusals` | yes — the refusal of every query is executed |
| Cypher | `CYPHER` | **none** | — | `planner-refusals` | yes — the refusal of every query is executed |
| SPARQL | `SPARQL` | **none** | — | `planner-refusals` | yes — the refusal of every query is executed |
| DGM_JSON | `DGM_JSON` | **none** | — | `planner-refusals` | yes — the refusal of every query is executed |
| DGM_YAML | `DGM_YAML` | **none** | — | `planner-refusals` | yes — the refusal of every query is executed |
| DuckDB | `DUCKDB` | DuckDBSink; Rule 8: CREATE TABLE AS / INSERT INTO | DuckDB 2.0.1 | `sink-duckdb`, `artifact-duckdb`, `dgm-write-plan` | yes — temporary file |
| PostgreSQL | `POSTGRESQL` | PostgreSQLSink through DuckDB's postgres extension | DuckDB 2.0.1 postgres extension | `sink-postgresql`, `artifact-postgresql`, `dgm-write-plan` | yes, against the `postgres:19` service container (`SQLDIM_PG_HOST`); skipped locally without a server |
| Parquet | `PARQUET` | ParquetSink; Rule 8: COPY TO (FORMAT PARQUET) | DuckDB 2.0.1 | `sink-parquet`, `dgm-write-plan` | yes — temporary directory |
| MotherDuck | `MOTHERDUCK` | MotherDuckSink; Rule 8: CREATE TABLE AS / INSERT INTO | not verified | `sink-motherduck`, `dgm-write-plan` | captured SQL and write plan only; storage **not executed** (needs `MOTHERDUCK_TOKEN`) |
| Delta | `DELTA` | DeltaLakeSink; Rule 8 write plan | DuckDB 2.0.1 delta extension | `sink-delta`, `dgm-write-plan` | yes — an empty Delta table created by DuckDB in a temporary directory, appended to through the `delta` extension and read back with `delta_scan` after `DETACH` |
| Iceberg | `ICEBERG` | IcebergSink (PyIceberg); IcebergWriteIdSink (DuckDB) for MERGE | PyIceberg 0.12.0 for IcebergSink; DuckDB 2.0.1 iceberg extension for IcebergWriteIdSink | `sink-iceberg`, `artifact-iceberg`, `dgm-write-plan` | yes, against an `apache/iceberg-rest-fixture` catalog (`SQLDIM_ICEBERG_URI`): `IcebergSink` writes through `pyiceberg`, `IcebergWriteIdSink` through DuckDB on the attached catalog, and the rows are read back; skipped locally without a catalog |

### Query capabilities

Cells: declared support · cases by status (*pass*, **non-conf.** = strict xfail, *refused* = fail-closed rejection, *n/e* = no construct, *stated* = decided by the captured SQL or the write plan alone, with nothing written).

| Backend | join | null | temporal | aggregation | cte | window | window_aggregate | pathpred |
|---|---|---|---|---|---|---|---|---|
| DuckDB, plan IR | partial · 6 pass | supported · 10 pass | partial · 18 pass, 1 refused | supported · 6 pass | partial · 6 pass | supported · 13 pass | supported · 2 pass | partial · 98 pass, 22 n/e |
| DuckDB, `DGMQuery.to_sql()` | partial · 6 pass | supported · 10 pass | partial · 18 pass, 1 refused | supported · 6 pass | unsupported · 6 refused | supported · 13 pass | supported · 2 pass | partial · 52 pass, 46 refused, 22 n/e |
| PostgreSQL via DuckDB (PG(DD)) | partial · 6 pass | supported · 8 pass | partial · 18 pass, 1 refused | supported · 6 pass | partial · 6 pass | partial · 3 pass | partial · 2 pass | partial · 98 pass, 22 n/e |
| MotherDuck | partial · *not executed* | partial · *not executed* | partial · *not executed* | partial · *not executed* | partial · *not executed* | partial · *not executed* | partial · *not executed* | partial · *not executed* |
| PostgreSQL, native SQL | unsupported · 6 refused | unsupported · 8 refused | unsupported · 19 refused | unsupported · 6 refused | unsupported · 6 refused | unsupported · 3 refused | unsupported · 2 refused | unsupported · 93 refused, 27 n/e |
| Cypher | unsupported · 6 refused | unsupported · 8 refused | unsupported · 19 refused | unsupported · 6 refused | unsupported · 6 refused | unsupported · 3 refused | unsupported · 2 refused | unsupported · 93 refused, 27 n/e |
| SPARQL | unsupported · 6 refused | unsupported · 8 refused | unsupported · 19 refused | unsupported · 6 refused | unsupported · 6 refused | unsupported · 3 refused | unsupported · 2 refused | unsupported · 93 refused, 27 n/e |
| DGM_JSON | unsupported · 6 refused | unsupported · 8 refused | unsupported · 19 refused | unsupported · 6 refused | unsupported · 6 refused | unsupported · 3 refused | unsupported · 2 refused | unsupported · 93 refused, 27 n/e |
| DGM_YAML | unsupported · 6 refused | unsupported · 8 refused | unsupported · 19 refused | unsupported · 6 refused | unsupported · 6 refused | unsupported · 3 refused | unsupported · 2 refused | unsupported · 93 refused, 27 n/e |

### Export contracts (sinks)

| Backend | append | scd2_close | merge |
|---|---|---|---|
| DuckDB | supported · 3 pass, 3 stated | supported · 4 pass, 1 stated | supported · 4 pass |
| PostgreSQL | supported · 3 pass, 3 stated | supported · 4 pass, 1 stated | supported · 4 pass |
| Parquet | supported · 3 pass, 3 stated | partial · 4 pass, 1 stated | partial · *not executed* |
| MotherDuck | partial · *not executed*, 3 stated | partial · *not executed*, 1 stated | partial · *not executed* |
| Delta | supported · 3 pass, 4 stated | unsupported · 5 refused | unsupported · 1 stated |
| Iceberg | partial · 3 pass, 3 stated | partial · 4 pass | partial · 4 pass, 1 stated |

### Partial and unsupported declarations

| Declared | Where | Note |
|---|---|---|
| partial | `SQL_DUCKDB`: join; `DGMQuery.to_sql()`: join; `SQL_DUCKDB over PostgreSQL (PG(DD))`: join | PathJoin over verb and bridge hops; a constellation is evaluated by drill-across once its fact branches are declared (drill_across, §5.2.2): DGMQuery reads no model and cannot find them itself |
| partial | `SQL_DUCKDB`: temporal; `DGMQuery.to_sql()`: temporal; `SQL_DUCKDB over PostgreSQL (PG(DD))`: temporal | as_of with SCD resolution and half-open validity; over a declared model the Anchor and every hop are read at τ; TemporalContext raises UnsupportedConstruct |
| partial | `SQL_DUCKDB`: cte; `SQL_DUCKDB over PostgreSQL (PG(DD))`: cte | Repeat over a one-hop body: WALK with 1 ≤ min ≤ max ≤ 8 unrolled; SIMPLE, TRAIL, min = 0 and other bounds as WITH RECURSIVE over the node identities of a declared model (DGMPlanner(model=…)), with MAX_REPEAT_DEPTH reported; a multi-hop body and depth_alias are refused |
| partial | `SQL_DUCKDB`: pathpred; `SQL_DUCKDB over PostgreSQL (PG(DD))`: pathpred | EXISTS / FORALL; strategy ALL, and SHORTEST, K_SHORTEST and MIN_WEIGHT (unweighted hops) over the entity keys of a declared model; EVENTUALLY, GLOBALLY and UNTIL over every node after the anchor of a Repeat-free path whose hops scan one relation, or over the iterations of one Repeat with a declared model, after the strategy's selection; NEXT over the first hop; ONCE, PREVIOUSLY and SINCE as their mirrors on G^T over bridges the model declares time-ordered; on_empty, a mode over a composed pattern with a Repeat and a Repeat body of several hops are refused |
| unsupported | `DGMQuery.to_sql()`: cte | a Repeat raises UnsupportedConstruct; plan it with DGMPlanner |
| partial | `DGMQuery.to_sql()`: pathpred | EXISTS / FORALL, strategy ALL; a temporal mode is rendered by the plan IR without a model: EVENTUALLY, GLOBALLY and UNTIL over every node after the anchor of a Repeat-free path; NEXT over the first hop; it reads no model, so a mode over a Repeat's iterations, other strategies and the past-time modes (time-orderedness is declared by BridgeSemantics) are refused, as is on_empty |
| partial | `SQL_DUCKDB over PostgreSQL (PG(DD))`: window | ROW_NUMBER with QUALIFY is verified; RANK and DENSE_RANK are not |
| partial | `SQL_DUCKDB over PostgreSQL (PG(DD))`: window_aggregate | a SUM window with QUALIFY is verified (DuckDB 2.0.1; 1.5.0 raised NotImplementedException, PostgresScanSerialize); AVG, LAG and the other window functions are not |
| partial | `SQL_MOTHERDUCK`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred | the SQL and the limits of SQL_DUCKDB; not executed on MotherDuck (#264) |
| unsupported | `SQL_POSTGRESQL`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred | no emitter: DGMPlanner.plan_query raises UnsupportedCapability; PostgreSQL data is queried with SQL_DUCKDB over a database attached with DuckDB's postgres extension (PG(DD), §6.4) |
| unsupported | `CYPHER`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred; `SPARQL`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred | no emitter: DGMPlanner.plan_query raises UnsupportedCapability (§6.4 cells unbuilt) |
| unsupported | `DGM_JSON`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred | no emitter: DGMPlanner.plan_query raises UnsupportedCapability; DGMJSONExporter serialises a plan |
| unsupported | `DGM_YAML`: join, null, temporal, aggregation, cte, window, window_aggregate, pathpred | no emitter: DGMPlanner.plan_query raises UnsupportedCapability; DGMYAMLExporter serialises a plan |
| partial | `PARQUET`: scd2_close | the whole table is rewritten into a staging directory that replaces it, keeping every version; local filesystem only (a remote URI raises SinkUnsupported), and not atomic for a concurrent reader |
| partial | `PARQUET`: merge; `MOTHERDUCK`: merge | Rule 10 plans a MERGE WritePlan; not executed: sqldim has no WriteIdSink for this sink, and ArtifactRuntime raises UnsupportedOperation without one (D46) |
| partial | `MOTHERDUCK`: append | INSERT INTO the attached database; not executed on MotherDuck: checked as captured SQL only (#264) |
| partial | `MOTHERDUCK`: scd2_close | UPDATE in place; not executed on MotherDuck: checked as captured SQL only (#264) |
| unsupported | `DELTA`: scd2_close | §6.2: the delta extension rejects UPDATE (DuckDB 2.0.1: "Can only update base table"); DeltaLakeSink.close_versions raises SinkUnsupported |
| unsupported | `DELTA`: merge | §6.2 Delta writes: MERGE is rejected (Rule 10) |
| partial | `ICEBERG`: append | IcebergSink appends through PyIceberg, matching columns by name, not by the statement that Rule 8 plans (INSERT INTO catalog.schema.table on the attached REST catalog); IcebergWriteIdSink runs that one, for an ArtifactPlan. Without an IcebergCatalog the plan is rejected |
| partial | `ICEBERG`: scd2_close | the whole table is read into memory and overwritten in one commit through PyIceberg; refused above max_python_rows |
| partial | `ICEBERG`: merge | §6.2: only for a merge-on-read table, on a documented engine version (DuckDB 2.0, 2.0.1); Rule 10 refuses any other, and the sink checks the table again. IcebergWriteIdSink replaces the window's rows and records the write_id in one commit of the table |

### Divergences found by the matrix (strict xfail)

Those of the DuckDB paths are listed in `dgm-conformance.md`.

| Case | Backend | Observed vs. specified |
|---|---|---|

<!-- END GENERATED -->

## Reproducing the backends CI does not run

- **PostgreSQL** (run in CI). Set `SQLDIM_PG_HOST`, `SQLDIM_PG_PORT`,
  `SQLDIM_PG_USER`, `SQLDIM_PG_PASSWORD` and optionally `SQLDIM_PG_DBNAME`
  (default `postgres`), then run `PYTHONPATH=. pytest tests/conformance -k
  "pg-duckdb or sink-postgresql"`. The runner needs to create and drop
  schemas.
- **MotherDuck.** It needs an account and `MOTHERDUCK_TOKEN`. The query
  target uses the SQL_DUCKDB emitter, so the reproducer would be the
  `duckdb-plan-ir` backend with a session that attaches `md:<db>`. Running
  the same SQL on local DuckDB is DuckDB evidence and is not counted for
  MotherDuck.
- **Delta** (run in CI). The `sink-delta` harness creates the empty table
  through DuckDB 2.0.1 (`ATTACH '<dir>/dim' AS dim (TYPE delta)` and
  `CREATE TABLE dim.dim (…)`: the table takes the name of the alias), appends
  through `DeltaLakeSink.write()` and reads the rows back with `delta_scan`
  after `DETACH`, from what was committed to `_delta_log`. CI installs the
  extension with `INSTALL delta`. `UPDATE`, `DELETE` and `MERGE INTO` on an
  attached Delta table still fail on 2.0.1 ("Can only update base table"),
  so closing a version stays a refusal. A statement on an unqualified name
  that matches the alias, run before the table exists, creates a DuckDB
  in-memory table, not a Delta table: its effects look like Delta writes
  inside the session and leave nothing on disk.
- **Iceberg** (run in CI). `IcebergSink` writes and closes versions through
  `pyiceberg`, not through DuckDB, and reads with `iceberg_scan` on the metadata
  file that the catalog points to. The catalog writes the table metadata and the
  sink writes the data files, so both need the same directory, under the same
  path and with the same user. The catalog also needs a name for that user,
  hence `/etc/passwd`. `CATALOG_URI` lets several test processes use the
  catalog at once; its default fails with `SQLITE_BUSY`:

  ```bash
  W=/tmp/sqldim-iceberg; mkdir -p $W
  docker run -d --rm --user "$(id -u):$(id -g)" -p 8181:8181 -v $W:$W \
    -v /etc/passwd:/etc/passwd:ro \
    -e CATALOG_WAREHOUSE=file://$W \
    -e "CATALOG_URI=jdbc:sqlite:/dev/shm/catalog.db?journal_mode=WAL&busy_timeout=60000" \
    apache/iceberg-rest-fixture:1.10.1
  SQLDIM_ICEBERG_URI=http://localhost:8181 PYTHONPATH=. \
    pytest tests/conformance tests/sinks -k iceberg
  ```

  `IcebergWriteIdSink` executes the MERGE that Rule 10 plans, through DuckDB on
  a catalog attached with `ATTACH … (TYPE iceberg)`: the window's rows are
  deleted, the new ones inserted and the `write_id` recorded in the table's
  properties, in one commit. The warehouse is a local directory; no object store
  has been tested.
