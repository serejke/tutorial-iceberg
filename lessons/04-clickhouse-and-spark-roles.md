# Can ClickHouse replace Spark in an Iceberg pipeline?

**Question:** If the query engine is ClickHouse (which has Iceberg integration), is Spark still needed, or does ClickHouse handle everything — reading, writing, metadata management?

---

## ClickHouse as a reader — works great, no Spark needed for queries

ClickHouse can query Iceberg tables directly via its `iceberg()` table function or `IcebergS3` table engine. It reads the Iceberg metadata, does partition pruning, and scans the Parquet data files. For the **query side**, it fully replaces Spark.

## But who writes the Iceberg tables?

This is the key question. Something needs to:

- Write data files (Parquet)
- Create and update manifest files
- Create snapshots
- Register metadata with the catalog

As of early 2025, ClickHouse's Iceberg integration is **read-only** — it can query Iceberg tables but can't write them (no creating snapshots, no schema evolution operations, no appends via the Iceberg protocol).

So you still need a **writer**. Your options:

1. **Spark** — what this project uses. Heavy dependency (JVM, big Docker image), but full Iceberg write support.

2. **PyIceberg** — a pure Python library that can write Iceberg tables directly. No JVM, no Spark. Since the project already has a Python generator producing data, this could be the lightest path: Python code writes directly to Iceberg via PyIceberg, and ClickHouse reads it. No Spark at all.

3. **Flink** — if you're doing streaming ingestion.

## Choosing the right combination

If the pipeline is: Python generates data → something writes Iceberg → ClickHouse queries it, then **PyIceberg + ClickHouse** could eliminate Spark entirely. PyIceberg handles the write side (snapshots, manifests, schema evolution), ClickHouse handles the read side.

Spark would still make sense if you need heavy transformations between raw data and Iceberg (joins, aggregations, deduplication during ingestion). If ingestion is straightforward appends, PyIceberg is much simpler.
