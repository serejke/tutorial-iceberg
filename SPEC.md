# Iceberg Learning Project — Specification

## Overview

A fully Dockerized, reproducible Apache Iceberg learning environment built around simulated Solana DEX trade data from two protocols: **PumpFun** (simple bonding curve AMM) and **PUMPAMM** (concentrated liquidity AMM). The project demonstrates core Iceberg features — time travel, schema evolution, and partition evolution — through a realistic incremental data pipeline.

**Primary goal:** Learn the Iceberg approach on a real example with a real processing pipeline, fully reproducible via Docker Compose.

---

## Architecture

```
┌──────────────┐      Parquet       ┌──────────────┐     Iceberg      ┌──────────────┐
│   Python      │  ──────────────▶  │   Apache      │  ────────────▶  │    MinIO      │
│   Generator   │   (staging/)      │   Spark       │   (warehouse/)  │   (S3)        │
└──────────────┘                    └──────┬───────┘                  └──────────────┘
                                           │                                  ▲
                                           │ catalog API                      │
                                           ▼                                  │
                                    ┌──────────────┐    metadata files        │
                                    │  Iceberg REST │  ───────────────────────┘
                                    │  Catalog      │
                                    └──────────────┘
```

### Components

| Service          | Image / Tool                        | Purpose                                        |
| ---------------- | ----------------------------------- | ---------------------------------------------- |
| **MinIO**        | `minio/minio`                       | S3-compatible object store for data + metadata |
| **REST Catalog** | `tabulario/iceberg-rest` (official) | Iceberg REST catalog backed by MinIO           |
| **Spark**        | `spark` (with Iceberg JARs)         | Query engine, ingestion, demos                 |
| **Generator**    | Custom Python container             | Produces fake trade Parquet files              |

All services run in Docker Compose. No local dependencies required beyond Docker.

---

## Data Model

### Protocol: PumpFun (simple bonding curve)

**Table:** `warehouse.pump_fun_trades`

| Column    | Type      | Description                       |
| --------- | --------- | --------------------------------- |
| blockSlot | long      | Solana slot number                |
| txIndex   | int       | Transaction index within the slot |
| trader    | string    | Wallet address of the trader      |
| inMint    | string    | Input token mint address          |
| outMint   | string    | Output token mint address         |
| inAmount  | long      | Input amount (raw, no decimals)   |
| outAmount | long      | Output amount (raw, no decimals)  |
| timestamp | timestamp | Block timestamp                   |

**Primary key (sort order):** `(blockSlot, txIndex)`

### Protocol: PUMPAMM (concentrated liquidity)

**Table:** `warehouse.pumpamm_trades`

| Column      | Type      | Description                       |
| ----------- | --------- | --------------------------------- |
| blockSlot   | long      | Solana slot number                |
| txIndex     | int       | Transaction index within the slot |
| trader      | string    | Wallet address of the trader      |
| inMint      | string    | Input token mint address          |
| outMint     | string    | Output token mint address         |
| inAmount    | long      | Input amount (raw, no decimals)   |
| outAmount   | long      | Output amount (raw, no decimals)  |
| timestamp   | timestamp | Block timestamp                   |
| poolAddress | string    | AMM pool address                  |
| fee         | long      | Fee amount charged by the pool    |
| sqrtPrice   | long      | Pool sqrt price after the swap    |

**Primary key (sort order):** `(blockSlot, txIndex)`

The schemas intentionally differ — PUMPAMM includes pool-specific fields (`poolAddress`, `fee`, `sqrtPrice`) that PumpFun does not have.

### Partitioning

Both tables partitioned using Iceberg's **truncate transform** on `blockSlot`:

```
PARTITIONED BY truncate(blockSlot, 10000)
```

This groups trades by 10K-slot ranges, demonstrating Iceberg's hidden partitioning (queries don't need to know the partition scheme).

---

## Data Pipeline

### 1. Generation (Python)

The generator produces Parquet files simulating incremental slot-range batches:

```
staging/
  pump_fun/
    batch_000000_009999.parquet
    batch_010000_019999.parquet
    ...
  pumpamm/
    batch_000000_009999.parquet
    batch_010000_019999.parquet
    ...
```

**Configuration (env vars):**

| Variable      | Default | Description                   |
| ------------- | ------- | ----------------------------- |
| `BATCH_SIZE`  | 1000    | Number of trades per batch    |
| `NUM_BATCHES` | 10      | Number of batches to generate |
| `START_SLOT`  | 0       | Starting blockSlot            |
| `SLOT_RANGE`  | 10000   | Slot range covered per batch  |

The generator writes Parquet files to MinIO under the `staging/` prefix.

### 2. Ingestion (Spark)

A PySpark script reads Parquet files from the staging area and appends them to the corresponding Iceberg tables. Each batch becomes a new Iceberg snapshot, enabling time travel across ingestion points.

### 3. Querying (Spark)

PySpark scripts run analytical queries against the Iceberg tables via the REST catalog.

---

## Demo Scripts

Each demo is a standalone PySpark script invoked via `make` targets:

### `make demo-time-travel`

- Ingest multiple batches sequentially
- Query the table as of different snapshots
- Show snapshot history and metadata
- Compare row counts across snapshots

### `make demo-schema-evolution`

- Start with the base schema
- Add a new column (e.g., `priceUsd` to pump_fun_trades)
- Show that old data returns `null` for the new column
- Show that new writes populate it
- Demonstrate rename and type promotion

### `make demo-partition-evolution`

- Start with `truncate(blockSlot, 10000)` partitioning
- Evolve to `truncate(blockSlot, 5000)` or add a secondary partition
- Show that old data files are NOT rewritten
- Query across the partition boundary transparently

---

## Project Structure

```
iceberg-example/
├── docker-compose.yml              # All services
├── Makefile                         # CLI entrypoint
├── .env                             # Default env vars (BATCH_SIZE, etc.)
├── SPEC.md                          # This file
├── README.md                        # Setup & usage guide (later)
│
├── services/
│   ├── minio/
│   │   └── (config if needed)
│   ├── spark/
│   │   └── Dockerfile               # Spark + Iceberg JARs
│   └── catalog/
│       └── (REST catalog config)
│
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── generate.py                  # Data generation script
│
├── spark-jobs/
│   ├── ingest.py                    # Batch ingestion: staging → Iceberg
│   └── query.py                     # Example analytical queries
│
└── demos/
    ├── time_travel.py               # Time travel demo
    ├── schema_evolution.py          # Schema evolution demo
    └── partition_evolution.py       # Partition evolution demo
```

---

## Makefile Targets

```makefile
# Infrastructure
make up                  # Start all services (MinIO, Spark, Catalog)
make down                # Stop and remove all services
make clean               # Down + remove volumes (full reset)
make status              # Show service status

# Data Pipeline
make generate            # Generate Parquet batches → MinIO staging/
make ingest              # Ingest all staged batches → Iceberg tables
make generate-and-ingest # Generate + ingest in one step

# Queries
make query               # Run example analytical queries

# Demos
make demo-time-travel
make demo-schema-evolution
make demo-partition-evolution
make demo-all            # Run all demos sequentially

# Utilities
make spark-shell         # Open interactive PySpark shell connected to catalog
make minio-ui            # Print MinIO console URL + credentials
make help                # List all targets with descriptions
```

---

## Docker Compose Services

```yaml
services:
  minio:
    # S3-compatible storage
    # Ports: 9000 (API), 9001 (Console UI)
    # Volumes: persistent data volume

  catalog:
    # Iceberg REST catalog
    # Depends on: minio
    # Port: 8181

  spark:
    # Spark master with Iceberg runtime
    # Depends on: minio, catalog
    # Ports: 4040 (Spark UI), 8080 (Master UI)
    # Mounts: spark-jobs/, demos/, generator output

  generator:
    # Python data generator
    # Depends on: minio
    # Runs on-demand (profiles or one-shot)
```

---

## Versions (Latest Stable)

- **Apache Spark:** 3.5.x
- **Apache Iceberg:** 1.7.x
- **MinIO:** latest
- **Python:** 3.11+
- **pyarrow:** for Parquet generation

Exact versions determined at implementation time from current releases. Not pinned — this is a learning project.

---

## Non-Goals (for v1)

- No streaming / Kafka integration
- No Jupyter notebooks
- No multi-user access control
- No production-grade monitoring
- No CI/CD pipeline
- No Trino / secondary query engine

These can be added incrementally as the project evolves.

---

## Future Extensions (planned)

- Aggregated tables (OHLCV, volume metrics) derived from trades
- Compaction and data maintenance demos
- Merge-on-read vs copy-on-write comparison
- Adding Trino for SQL access
- Branching and tagging (Iceberg table-level git-like operations)
- Expire snapshots and orphan file cleanup
