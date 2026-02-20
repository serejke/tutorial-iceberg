# What is Apache Spark and what role does it play with Iceberg?

**Question:** What is Spark, why is it needed in an Iceberg project, and could something else be used instead?

---

## What is Spark?

Apache Spark is a **distributed computation engine**. You give it data and operations (filter, aggregate, join, etc.), and it executes them — potentially across many machines in parallel. Think of it as a SQL engine + programmable data processing framework that can scale from a single laptop to thousands of nodes.

In this project, Spark runs in a single Docker container, so it's not distributed. But the same code would work unchanged on a 100-node cluster processing terabytes.

## What role does Spark play in this project?

Spark does two things here:

**1. It's the ingestion engine.** In `spark-jobs/ingest.py`:

```python
df = spark.read.parquet(staging_path)    # read raw Parquet from MinIO
df.writeTo(table_name).append()          # write into Iceberg table
```

Spark reads the raw Parquet files the Python generator created and writes them into Iceberg tables. It handles the Iceberg protocol — creating snapshots, updating manifests, writing the metadata files to the catalog.

**2. It's the query engine.** In `spark-jobs/query.py` and all the demos, Spark runs SQL:

```sql
SELECT trader, SUM(inAmount) as total_in, COUNT(*) as trade_count
FROM warehouse.pump_fun_trades
GROUP BY trader
ORDER BY total_in DESC
```

Spark reads the Iceberg metadata, figures out which data files to scan (using partition pruning), reads them, and executes the query.

## Why can't you just use Iceberg without Spark?

Iceberg itself is **not an engine** — it's a **table format specification**. It defines how metadata, manifests, and data files are organized. But it doesn't read or write anything on its own.

You need an engine to actually do the work. Spark is one option. Others include Trino, Flink, DuckDB, Snowflake, and BigQuery. They all speak the Iceberg format.

The relationship is similar to:

- **Parquet** is a file format — but you need pandas, Spark, or DuckDB to read it
- **Iceberg** is a table format — but you need Spark, Trino, or Flink to operate on it

## Why Spark specifically?

Spark is the most mature Iceberg integration. It supports all Iceberg features (time travel, schema evolution, partition evolution, etc.) and is the de facto standard for batch data processing. For a learning project like this, it's the natural choice because all the Iceberg documentation and examples assume Spark.

In production, you'd pick the engine based on your use case — Spark for batch ETL, Trino for interactive queries, Flink for streaming, etc. They all read and write the same Iceberg tables.
