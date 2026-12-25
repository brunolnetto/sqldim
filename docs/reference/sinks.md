# Sinks Reference

Sinks are the write boundary between sqldim's DuckDB execution engine and your storage backend. Every sink implements the `SinkAdapter` protocol — loaders don't know or care whether they're writing to a local file, PostgreSQL, or a cloud data lake.

## Protocol Overview

`SinkAdapter` defines seven methods, grouped by function:

### Core (SCD Type 2)

| Method | Purpose |
|--------|---------|
| `current_state_sql(table_name)` | Returns a SQL fragment DuckDB can use in a `FROM` clause to read existing data |
| `write(con, view_name, table_name, batch_size)` | Stream rows from a DuckDB view into the sink — **the only materialization point** |
| `write_named(con, view_name, table_name, columns, batch_size)` | Like `write` but inserts only the listed columns (for tables with auto-generated columns like `BIGSERIAL`) |
| `close_versions(con, table_name, nk_col, nk_view, valid_to)` | Mark current rows as historical (set `is_current=FALSE`, `valid_to`) |

### Extended (SCD Type 1 / 3 / Accumulating)

| Method | Purpose |
|--------|---------|
| `update_attributes(con, table_name, nk_col, updates_view, update_cols)` | Overwrite columns in place — SCD Type 1 |
| `rotate_attributes(con, table_name, nk_col, rotations_view, column_pairs)` | Shift current→previous columns — SCD Type 3. A pair that did not change is left as it is |
| `update_milestones(con, table_name, match_col, updates_view, milestone_cols)` | Fill NULL milestone columns — accumulating snapshots. A milestone that is set is kept, in every sink |

**A key that a batch brings twice.** In `update_attributes`, `rotate_attributes` and `update_milestones`, equal rows count as one. Different values for one key raise `SinkUnsupported`, in every sink, before anything is written. For milestones, NULL is not a value: one row may bring the approval of an order and another its shipping. To keep only the latest row of each key, select it in the source, or pass `deduplicate_by` to `process_stream()`. The lazy SCD processors and `LazyAccumulatingLoader` apply the same rule to the rows that they insert.

### Additional methods (not in protocol, available on some sinks)

| Method | Sinks | Purpose |
|--------|-------|---------|
| `prefetch_hashes(con, table_name, nk_cols, hash_col, where)` | DuckDB, PostgreSQL, MotherDuck | Pull NK+hash fingerprint into a local DuckDB TABLE for fast joins |
| `is_new(con, table_name)` | Parquet | Whether the table has no file yet |
| `upsert(con, view_name, table_name, conflict_cols, returning_col, output_view)` | DuckDB, MotherDuck | Insert distinct rows, auto-assign IDs, create a lookup view |

## Capabilities Matrix

| Capability | DuckDB | PostgreSQL | MotherDuck | Parquet | Iceberg | Delta |
|:-----------|:------:|:----------:|:----------:|:-------:|:-------:|:-----:|
| `write` | ✅ | ✅ | ✅ | ✅ append | ✅ | ✅ append |
| `write_named` | ✅ | ✅ | ✅ | ✅ | — | — |
| `close_versions` | ✅ UPDATE | ✅ UPDATE | ✅ UPDATE | ⚠️ rewrite | ✅ overwrite | ❌ refused |
| `update_attributes` | ✅ UPDATE | ✅ UPDATE | ✅ UPDATE | ⚠️ rewrite | ✅ overwrite | ❌ refused |
| `rotate_attributes` | ✅ UPDATE | ✅ UPDATE | ✅ UPDATE | ⚠️ rewrite | ✅ overwrite | ❌ refused |
| `update_milestones` | ✅ UPDATE | ✅ UPDATE | ✅ UPDATE | ⚠️ rewrite | ✅ overwrite | ❌ refused |
| `prefetch_hashes` | ✅ | ✅ | ✅ | — | — | — |
| `upsert` | ✅ | — | ✅ | — | — | — |
| Context manager | ✅ | ✅ | ✅ | — | ✅ | ✅ |
| S3/GCS/Azure | — | — | — | ✅ | ✅ | ✅ |
| Mutation strategy | In-place UPDATE | In-place UPDATE via pg extension | In-place UPDATE via ATTACH | Whole-table rewrite, local only | Read-modify-write (Arrow) | None: APPEND only |

**Legend**: ✅ = implemented, — = not implemented, ⚠️ = with a restriction (see notes below), ❌ refused = raises `SinkUnsupported` (`code = "UNSUPPORTED"`) and writes nothing

This table says what each sink implements. What was *executed* against real
storage is in the generated [backend matrix](dgm-backend-matrix.md): DuckDB,
PostgreSQL, Parquet, Delta and Iceberg are written and read back in CI.
MotherDuck is checked only as captured SQL. A sink never
degrades in silence: an operation it cannot execute exactly raises
`SinkUnsupported` before anything is written. The
[capability page](capabilities.md) gives the declared support per sink.

## Sink Details

### DuckDBSink

Local file-based DuckDB database. The default choice for development, testing, and single-node workloads.

```python
from sqldim.sinks import DuckDBSink

with DuckDBSink("warehouse.duckdb") as sink:
    con = sink.connection  # the connection the file is attached to
    sink.write(con, "new_rows", "dim_customer")
```

`sink.connection` is the sink's DuckDB connection, open only inside the `with` block; outside it raises `SinkNotOpen`. The other sinks that attach their storage to a connection (`PostgreSQLSink`, `MotherDuckSink`, `DeltaLakeSink`, `IcebergSink`) expose it the same way, and a lazy loader or processor given such a sink and no `con` writes through it. `write` inserts by name (`INSERT INTO … BY NAME`) into an existing table: a target column the rows lack takes its default, and a column the target lacks raises `SchemaError` before anything is written. `PostgreSQLSink` and `MotherDuckSink` do the same.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `path` | `str` | required | Path to the `.duckdb` file |
| `schema` | `str` | `"main"` | Target schema |

**Strengths**: Fastest option (no network), zero dependencies, all protocol methods implemented including `upsert`.

**Limitations**: Single-node only, not suitable for concurrent writes from multiple processes.

---

### PostgreSQLSink

PostgreSQL via DuckDB's `postgres` extension. All reads and writes are expressed as DuckDB SQL — no psycopg2 in the hot path. Uses `pg_use_binary_copy` for efficient streaming inserts.

```python
from sqldim.sinks import PostgreSQLSink

with PostgreSQLSink("postgresql://user:pass@host:5432/db", schema="dw") as sink:
    sink.write(con, "new_rows", "dim_customer")
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `dsn` | `str` | required | PostgreSQL connection string |
| `schema` | `str` | `"public"` | Target schema |

**Strengths**: Production-grade durability, supports concurrent readers/writers, `prefetch_hashes` avoids repeated cross-network scans.

**Limitations**: Requires DuckDB's postgres extension (auto-installed on `__enter__`). `upsert` not implemented — use `write_named` with pre-processed data instead.

**Tip**: Call `prefetch_hashes()` once before running SCD processors to pull the NK+checksum fingerprint into local DuckDB. This avoids repeated cross-network round-trips during change detection.

---

### MotherDuckSink

MotherDuck (cloud-hosted DuckDB) via the `ATTACH` pattern. The same SQL works whether targeting MotherDuck cloud or a local `.duckdb` file for testing.

```python
from sqldim.sinks import MotherDuckSink

# Cloud
with MotherDuckSink(db="my_warehouse") as sink:
    sink.write(con, "new_rows", "dim_customer")

# Local stand-in (for testing / CI)
with MotherDuckSink(db="/tmp/local.duckdb") as sink:
    sink.write(con, "new_rows", "dim_customer")
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `db` | `str` | required | Database name (cloud) or `.duckdb` file path (local) |
| `token` | `str` | `None` | API token; falls back to `MOTHERDUCK_TOKEN` env var |
| `schema` | `str` | `"main"` | Target schema |

**Strengths**: Fully-featured DuckDB in the cloud, supports `upsert` and `prefetch_hashes`, drop-in replacement for `DuckDBSink`.

**Limitations**: Requires MotherDuck account. Network latency for large cross-network scans (mitigated by `prefetch_hashes`).

---

### ParquetSink

Immutable file-based storage. Supports local disk and cloud object storage (S3, GCS, Azure) via URIs. `write()` appends new files (`COPY … APPEND`) and never replaces a written file. Because Parquet is immutable, every mutation **rewrites the whole table** inside DuckDB into a staging directory that then replaces the table's directory, so every version is kept.

```python
from sqldim.sinks import ParquetSink

# Local
sink = ParquetSink("/data/warehouse")

# S3
sink = ParquetSink("s3://my-bucket/warehouse/")

sink.write(con, "new_rows", "dim_customer")  # no context manager needed
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `base_path` | `str` | required | Root directory or URI (supports `s3://`, `gs://`, `az://`) |

**Strengths**: Cloud-native, works with any downstream engine (Spark, Trino, DuckDB, etc.), no database process to manage.

**Limitations**: No context manager. Rewrites are expensive for large datasets — every `close_versions` or `update_attributes` rewrites the whole table — and are not atomic for a concurrent reader. They need a local filesystem: on a remote URI they raise `SinkUnsupported` (appending works everywhere). No `prefetch_hashes` or `upsert`. Not suitable for high-frequency incremental updates.

**Columns and types**: The first write creates the table, with the columns and types of its rows, so an SCD processor can load a table that does not exist yet. Check the table name: a wrong one makes a new table. Each later write stores every value in the column of its name, with the type of the table, as an SQL `INSERT` does: 1.5 written to a `BIGINT` column is stored as 2. A column that the table lacks raises `SchemaError`. Cast the first batch to the types that you want to keep. A table whose directory is missing because a rewrite was interrupted raises `SinkUnsupported` and names the directory that holds the rows.

**Partitioning**: Data is partitioned by `is_current` by default (`.../table_name/is_current=true/` and `.../is_current=false/`). Partition columns are also written into the files and read back from them (`hive_partitioning=false`), so `is_current` reads back as a BOOLEAN. Files written before #178 lack those columns and must be rewritten once; see [Migrating files written before #178](#migrating-files-written-before-178).

**Compaction**: `sqldim.io.Compactor` merges the small files that repeated appends leave. It reads and writes the sink's layout (partition columns inside the files, types kept). It writes the new files into a staging directory and replaces the table's directory only after checking the row count and that no file was appended meanwhile, so it never overwrites a written file. Like the sink's rewrites it needs a local filesystem; a remote URI raises `SinkUnsupported`. `target_file_size_mb` rotates files with DuckDB's `FILE_SIZE_BYTES`, which DuckDB cannot combine with `PARTITION_BY`: passing both raises `SinkUnsupported`. A file without the partition columns raises `ParquetLayoutError`. Files that disagree on a type, as those written before #288 may, are read with a type that holds the values of both, so a compaction also repairs a table that cannot be read for that reason.

```python
from sqldim.io import Compactor

Compactor.compact(con, "/data/warehouse/dim_customer",
                  partition_by=["is_current"], zorder_by=["customer_id"])
```

#### Migrating files written before #178

Before #178 the sink stored partition columns only in the directory names (`is_current=true/`). Reading such a file now fails explicitly, and `Compactor` refuses it. Rewrite each table once with `migrate_legacy_parquet`, declaring its partition columns and their types; the default is the sink's default layout, `{"is_current": "BOOLEAN"}`:

```python
from sqldim.io import migrate_legacy_parquet

migrate_legacy_parquet(con, "/data/warehouse/dim_customer")
migrate_legacy_parquet(con, "/data/warehouse/fact_sales",
                       partitions={"ingest_date": "DATE"})
```

A file without the partition columns takes their values from its `key=value` directories, cast to the declared type. A file that already holds them (appended after #178) is read as it is. The rows are staged and then replace the table's directory, as in compaction. The function returns the number of rows rewritten, or `0` without writing when no file is in the old layout. It raises `ParquetLayoutError`, with the table untouched, for a file that holds only some of the partition columns, a file outside any `key=value` directory, or a directory value that does not cast. On a remote URI it raises `SinkUnsupported`: copy the table to local disk, migrate it there, and copy it back.

---

### IcebergSink

Apache Iceberg via PyIceberg for writes and DuckDB's `iceberg_scan()` for reads. `write()` appends to a table that already exists in the catalog. Columns are matched by name and take the table's types: a column that the table lacks raises `SchemaError`, one that the rows lack is `NULL`.

`current_state_sql()` names the metadata file that the catalog points to, so it reads one committed snapshot. Ask for it again after a write.

```python
from sqldim.sinks import IcebergSink

with IcebergSink(
    catalog_name="rest",
    namespace="warehouse",
    catalog_config={"uri": "http://localhost:8181"},
) as sink:
    sink.write(con, "new_rows", "dim_customer")
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `catalog_name` | `str` | required | PyIceberg catalog name |
| `namespace` | `str` | required | Iceberg namespace (database) |
| `catalog_config` | `dict` | `{}` | Catalog properties (URI, S3 creds, etc.) |
| `table_location_base` | `str` | `None` | Read `<base>/<table>` instead of the catalog's metadata file. DuckDB accepts it only when the directory holds a `version-hint.text`, which a REST catalog does not write |
| `max_python_rows` | `int` | `500,000` | Safety limit for mutation operations |

**Strengths**: Full ACID transactions via Iceberg, time-travel queries, compatible with Spark/Trino/Flink.

**Limitations**: Mutation operations (`close_versions`, `update_attributes`, `rotate_attributes`, `update_milestones`) use a **read-modify-write pattern** — the full table is loaded into Arrow, changed by DuckDB, and overwritten in one commit. This is gated by `max_python_rows` (raises `MemoryError` if exceeded). If another writer commits in between, the change fails and nothing is lost. An update that gives one key different values raises `SinkUnsupported`. Like the other sinks, `close_versions`, `update_attributes` and `rotate_attributes` change only the current versions. No `write_named`, `prefetch_hashes`, or `upsert`.

**Dependencies**: `pip install "pyiceberg[hive,s3]" pyarrow`

#### IcebergWriteIdSink

Writes a `PipelineArtifact` run into an Iceberg table, for `ArtifactRuntime(write_id_sinks={SinkTarget.ICEBERG: sink})`. It is not a `SinkAdapter` and needs no `pyiceberg`: DuckDB writes on the attached REST catalog.

```python
from sqldim.sinks.file.iceberg_write_id import IcebergWriteIdSink

sink = IcebergWriteIdSink("https://catalog.example.com", warehouse="wh", alias="ice", secret="ice_secret")
sink.attach(con)                                          # the runtime's connection
catalog = sink.iceberg_catalog(con, "ice.sales.daily")    # what Rule 10 needs to plan
```

- An append adds the run's rows. A merge replaces the rows of one window. The rows and the `write_id` are one commit: a failed run changes nothing, and a run that was already committed is not repeated.
- A merge needs a table with `write.update.mode`, `write.delete.mode` and `write.merge.mode` set to `merge-on-read`. Any other table is refused, also one where a mode is not set.
- If another writer changes the table during the run, the catalog refuses the commit and the run fails. Plan it again.
- Each run leaves a small table property, `sqldim.write_id.<id>`. The sink never removes one; you can, once the run's `succeeded` transition is stored.
- `committed()` opens a connection of its own. If the secret is not persistent, pass `connect=` with a function that creates it.

**Important**: For SCD-heavy workloads on large tables, prefer DuckDB or PostgreSQL sinks, where mutations are SQL-native (Delta is APPEND only). Use Iceberg when you need its catalog/time-travel features and your dimension tables fit within the `max_python_rows` limit.

---

### DeltaLakeSink

Delta Lake via DuckDB's `delta` extension, APPEND only (§6.2 *Delta writes*). `write()` attaches the table (`ATTACH … (TYPE delta)`) and appends with `INSERT INTO … BY NAME`, one Delta commit per call: a table column the rows lack is written as `NULL`, and a column the table lacks raises `SchemaError` before anything is written. When the path holds no Delta table, the first `write()` creates it with `CREATE TABLE <alias> AS` (DuckDB 2.0.1 names the table after the attached alias). `delta_scan` is used for reads only.

```python
from sqldim.sinks import DeltaLakeSink

with DeltaLakeSink("/data/delta_warehouse", natural_key="email") as sink:
    sink.write(con, "classified", "dim_customer")
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `path` | `str` | required | Base directory for Delta tables |
| `natural_key` | `str` | `"id"` | Kept for compatibility; an append does not use it |

**Limitations**: DuckDB's delta extension rejects `UPDATE`, `DELETE` and `MERGE INTO` (checked on DuckDB 2.0.1: "Can only update base table"), so `close_versions()`, `update_attributes()`, `rotate_attributes()` and `update_milestones()` raise `SinkUnsupported` and send nothing. An SCD2 load that closes versions needs another sink. No `write_named`, `prefetch_hashes`, or `upsert`.

## Choosing a Sink

```
What's your target?
│
├── Local development / testing
│   └── DuckDBSink
│
├── Production relational database
│   └── PostgreSQLSink
│
├── Cloud DuckDB
│   └── MotherDuckSink
│
├── Data lake (immutable, any downstream engine)
│   └── ParquetSink
│
├── Data lake (ACID + time-travel needed)
│   ├── Small-to-medium dimensions (< 500K rows)
│   │   └── IcebergSink
│   └── Large dimensions / SCD-heavy workloads
│       └── DeltaLakeSink
```

## All Sinks Follow One Pattern

Every sink operation follows the same three-step flow inside the DuckDB execution engine:

```
1. CREATE VIEW ... AS (transform/source data)
2. sink.method(con, view_name, table_name, ...)
3. Data flows: DuckDB → Sink → Storage
```

The loader/processor creates a DuckDB VIEW representing the result of its transformation. The sink's method consumes that view and writes to storage. This means **the same processor code works with any sink** — swap `DuckDBSink` for `PostgreSQLSink` and everything just works.
