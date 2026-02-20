# What data formats and libraries are used in the pipeline, and how does memory work with large files?

**Question:** What are PyArrow, pandas, and DataFrame? What role does each library play in the data pipeline, which are strictly necessary vs. swappable, and what happens with memory when Parquet files are very large (5-10 GB)?

---

## The data flow in this project

There are **three stages** with different libraries at each:

```
Stage 1: Generate          Stage 2: Ingest              Stage 3: Query
Python + PyArrow  →  S3  →  Spark reads Parquet  →  Spark writes Iceberg  →  Spark SQL
```

### Stage 1: Generator (Python + PyArrow + boto3)

**PyArrow** is a Python library for working with columnar data in the Apache Arrow format. Arrow is an in-memory columnar format designed for efficient analytics — data is stored column-by-column rather than row-by-row, which makes compression and vectorized operations fast.

In `generator/generate.py`, PyArrow does two things:

- **Builds data in memory** as a `pa.Table` — a columnar in-memory structure
- **Serializes it to Parquet** via `pq.write_table(table, buf)` — converts the in-memory Arrow table to the Parquet file format

Then **boto3** (the AWS SDK for Python) uploads the Parquet bytes to MinIO/S3.

PyArrow here is essentially: dict of lists → columnar in-memory table → Parquet bytes. That's it.

### Stage 2: Ingestion (Spark)

In `spark-jobs/ingest.py`, Spark reads the Parquet files directly:

```python
df = spark.read.parquet(staging_path)
df.writeTo(table_name).append()
```

No PyArrow, no pandas. Spark has its own native Parquet reader (Java-based). It reads the files, creates a **DataFrame** (Spark's distributed table abstraction), and writes it to Iceberg.

### Stage 3: Demos (PyArrow → pandas → Spark)

The demos do something different — they generate data inline and need to get it into Spark. The path is:

```python
batch_pa = make_batch(...)                               # PyArrow table (in-memory)
batch_df = spark.createDataFrame(batch_pa.to_pandas())   # → pandas → Spark DataFrame
batch_df.writeTo(TABLE).append()                         # → Iceberg
```

**Pandas** is a Python library for tabular data manipulation. A pandas DataFrame is an in-memory table (rows and columns). Here it's used purely as a bridge: PyArrow → `.to_pandas()` → pandas DataFrame → `spark.createDataFrame()` → Spark DataFrame. It's glue code, nothing more.

## What's necessary vs. swappable

| Component                 | Role                                          | Necessary?                                                                                              |
| ------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| **Parquet** (file format) | On-disk columnar storage                      | Yes — Iceberg uses Parquet (or ORC/Avro) as its data file format                                        |
| **PyArrow**               | Generate Parquet files in Python              | Swappable — you could use `pandas`, `polars`, `fastparquet`, or any tool that writes Parquet            |
| **boto3**                 | Upload files to S3/MinIO                      | Swappable — any S3 client works                                                                         |
| **pandas**                | Bridge between PyArrow and Spark in demos     | Not needed — the demos use it as glue. The real ingest pipeline (`ingest.py`) doesn't use pandas at all |
| **Spark**                 | Read Parquet, write Iceberg, run queries      | Swappable — could use PyIceberg for writes, ClickHouse/Trino/DuckDB for reads                           |
| **Iceberg**               | Table format (metadata, snapshots, manifests) | The whole point of the project                                                                          |

## Memory and large files

### PyArrow in the generator: fully in memory

`pa.table(rows, ...)` builds the entire batch in RAM. For this project that's fine (1000 rows per batch). If you were generating 5-10 GB Parquet files this way, you'd need that much RAM. The fix is to write in chunks — PyArrow supports `ParquetWriter` which lets you write row groups incrementally without holding everything at once.

### Spark reading Parquet: not fully in memory

This is a key Spark design principle. When Spark does `spark.read.parquet(path)`, it doesn't load the whole file. It:

1. Reads the Parquet **footer** (small metadata at end of file) to learn the schema and row group locations
2. Creates a logical plan — "I need to read these row groups from these files"
3. Only materializes data when an action is triggered (like `.count()` or `.writeTo()`)
4. Processes data in **partitions** — chunks that fit in memory, streamed through the pipeline

So Spark can handle a 10 GB Parquet file on a machine with 2 GB of RAM — it processes it in pieces. This lazy, partitioned execution is why Spark exists. A 10 GB file that would crash a pandas script runs fine in Spark.

### The `.to_pandas()` bridge in the demos: fully in memory

The line `spark.createDataFrame(batch_pa.to_pandas())` loads everything into a pandas DataFrame first (all in RAM). This is fine for the small demo batches, but it's why the real `ingest.py` doesn't use this pattern — it reads Parquet directly through Spark's native reader.

## Summary

In this project, PyArrow and boto3 are the **producer** (generate Parquet, upload to S3). Spark is the **consumer** (read Parquet, write Iceberg, run queries). Pandas is unnecessary glue in the demos. For large files, Spark handles them natively without loading everything into memory — that's its core value proposition. The PyArrow generator would need chunked writing for large outputs, but that's a straightforward change.
