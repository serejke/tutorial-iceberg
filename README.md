# Iceberg Learning Project

A fully Dockerized Apache Iceberg learning environment with simulated Solana DEX trade data.

## Prerequisites

- Docker and Docker Compose
- `make`

## Quick Start

```bash
make up                    # Start MinIO, Iceberg REST Catalog, Spark
make generate-and-ingest   # Generate fake trade data → ingest into Iceberg
make demo-all              # Run all three demos (time travel, schema evolution, partition evolution)
```

## Architecture

```
Python Generator → Parquet → Spark → Iceberg tables → MinIO (S3)
                                         ↕
                                   REST Catalog (:8181)
```

| Service      | Port | Description                     |
| ------------ | ---- | ------------------------------- |
| MinIO        | 9000 | S3 API                          |
| MinIO        | 9001 | Web console (admin/password)    |
| REST Catalog | 8181 | Iceberg metadata catalog        |
| Spark        | 4040 | Spark UI (during job execution) |

See [SPEC.md](./SPEC.md) for full specification.

## Available Commands

```
make help                     # Show all targets
```

**Infrastructure:**

```
make up                       # Start all services
make down                     # Stop services
make clean                    # Stop + remove volumes (full reset)
make status                   # Show service status
make spark-shell              # Interactive PySpark shell
```

**Data Pipeline:**

```
make generate                 # Generate Parquet batches → MinIO
make create-tables            # Create Iceberg tables
make ingest                   # Ingest staged Parquet → Iceberg
make generate-and-ingest      # All three above
make query                    # Run example analytical queries
```

**Demos:**

```
make demo-time-travel         # Query data at previous snapshots
make demo-schema-evolution    # Add/rename columns without rewriting
make demo-partition-evolution # Change partitioning without rewriting
make demo-all                 # Run all demos
```

## Data Model

Two protocols with different schemas:

- **pump_fun_trades** — 8 columns (blockSlot, txIndex, trader, inMint, outMint, inAmount, outAmount, timestamp)
- **pumpamm_trades** — 11 columns (adds poolAddress, fee, sqrtPrice)

Both partitioned by `truncate(blockSlot, 10000)`.

## Lessons

The [`lessons/`](./lessons/) directory contains notes explaining key concepts:

1. [Schema Evolution](./lessons/01-schema-evolution.md) — what Iceberg solves vs raw Parquet
2. [Time Travel](./lessons/02-time-travel.md) — snapshots vs raw file directories
3. [What is Spark?](./lessons/03-what-is-spark.md) — Spark's role with Iceberg
4. [ClickHouse vs Spark](./lessons/04-clickhouse-and-spark-roles.md) — when you need Spark and when you don't
5. [Data Formats & Libraries](./lessons/05-data-formats-and-libraries.md) — Parquet, Arrow, and memory handling

## Troubleshooting

**Services won't start:**

```bash
make clean    # Reset everything
make up       # Fresh start
```

**Spark job fails with connection error:**
Ensure all services are healthy: `make status`. The catalog and MinIO must be running before Spark jobs.

**"No files found" during ingestion:**
Run `make generate` first to create Parquet files in MinIO.

**Port conflicts:**
Check if ports 9000, 9001, 8181, or 4040 are in use. Stop conflicting services or modify ports in `docker-compose.yml`.

## See Also

- [Data Engineering Principles](https://github.com/serejke/book-data-engineering) — a comprehensive reference book for experienced software engineers transitioning into data engineering
