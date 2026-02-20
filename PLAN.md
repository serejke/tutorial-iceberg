# Implementation Plan

Reference: [SPEC.md](./SPEC.md)

Each phase is a self-contained unit of work. Complete one phase fully before moving to the next. Commit after every meaningful step within a phase.

---

## Phase 1: Project skeleton and Docker infrastructure

### 1.1 Create directory structure

- [x] Create `services/minio/`, `services/spark/`, `services/catalog/`
- [x] Create `generator/`, `spark-jobs/`, `demos/`
- [x] Create `.env` with default config vars
- [x] Create `.gitignore`

### 1.2 MinIO service

- [x] Add MinIO to `docker-compose.yml` with ports 9000/9001
- [x] Configure persistent volume
- [x] Add health check
- [ ] Verify: `make up` starts MinIO, console accessible at localhost:9001

### 1.3 Iceberg REST Catalog service

- [x] Add REST catalog to `docker-compose.yml` (apache/iceberg-rest-fixture)
- [x] Configure to use MinIO as storage backend
- [x] Set dependency on MinIO
- [ ] Verify: catalog responds on port 8181

### 1.4 Spark service

- [x] Create `services/spark/Dockerfile` with Spark + Iceberg JARs
- [x] Add Spark to `docker-compose.yml`
- [x] Configure Spark to use REST catalog and MinIO (S3A)
- [x] Mount `spark-jobs/` and `demos/` into container
- [ ] Verify: `spark-submit --version` works inside container

### 1.5 Makefile (infrastructure targets)

- [x] `make up` — start all services
- [x] `make down` — stop services
- [x] `make clean` — down + remove volumes
- [x] `make status` — show service status
- [x] `make spark-shell` — open PySpark shell
- [x] `make minio-ui` — print MinIO URL and credentials
- [x] `make help` — list all targets

### 1.6 End-to-end smoke test

- [ ] `make up` brings up all 3 services healthy
- [ ] Spark can connect to REST catalog and list (empty) namespaces
- [ ] MinIO console is browsable
- [ ] `make down` && `make clean` tears everything down cleanly

---

## Phase 2: Python data generator

### 2.1 Generator script

- [ ] Create `generator/generate.py`
- [ ] Implement PumpFun trade generation (schema: blockSlot, txIndex, trader, inMint, outMint, inAmount, outAmount, timestamp)
- [ ] Implement PUMPAMM trade generation (adds: poolAddress, fee, sqrtPrice)
- [ ] Generate realistic fake data (random wallets, mints, amounts, sequential slots)
- [ ] Output Parquet files per batch: `staging/pump_fun/batch_SSSSSS_EEEEEE.parquet`
- [ ] Read config from env vars: BATCH_SIZE, NUM_BATCHES, START_SLOT, SLOT_RANGE

### 2.2 Generator Dockerfile

- [ ] Create `generator/Dockerfile` (Python 3.11 + pyarrow)
- [ ] Create `generator/requirements.txt`
- [ ] Add generator service to `docker-compose.yml` (depends on MinIO)
- [ ] Generator writes to MinIO via boto3/s3fs

### 2.3 Makefile target

- [ ] `make generate` — runs generator container, outputs to MinIO staging/
- [ ] Verify: after `make generate`, Parquet files visible in MinIO console under staging/

---

## Phase 3: Spark ingestion job

### 3.1 Table creation script

- [ ] Create `spark-jobs/create_tables.py`
- [ ] Create `warehouse` namespace in REST catalog
- [ ] Create `warehouse.pump_fun_trades` with correct schema + truncate(blockSlot, 10000) partitioning
- [ ] Create `warehouse.pumpamm_trades` with correct schema + truncate(blockSlot, 10000) partitioning
- [ ] Make idempotent (skip if tables exist)

### 3.2 Ingestion script

- [ ] Create `spark-jobs/ingest.py`
- [ ] Read Parquet files from MinIO staging area
- [ ] Append to corresponding Iceberg tables (one snapshot per batch file)
- [ ] Print summary (rows ingested, snapshots created)

### 3.3 Makefile targets

- [ ] `make create-tables` — create Iceberg tables
- [ ] `make ingest` — ingest staged Parquet into Iceberg
- [ ] `make generate-and-ingest` — generate + create tables + ingest

### 3.4 End-to-end pipeline test

- [ ] `make clean && make up`
- [ ] `make generate-and-ingest`
- [ ] Open spark-shell, query both tables, confirm row counts match generated data
- [ ] Confirm partitions visible in MinIO under warehouse/

---

## Phase 4: Query examples

### 4.1 Query script

- [ ] Create `spark-jobs/query.py`
- [ ] Count trades per protocol
- [ ] Top traders by volume
- [ ] Trades in a specific slot range (partition pruning)
- [ ] Print results to stdout

### 4.2 Makefile target

- [ ] `make query` — runs query examples
- [ ] Verify output is readable and correct

---

## Phase 5: Demo — Time travel

### 5.1 Time travel demo script

- [ ] Create `demos/time_travel.py`
- [ ] Clean slate: drop and recreate tables
- [ ] Ingest batches one-by-one, recording snapshot IDs after each
- [ ] Query current state (all data)
- [ ] Query as-of previous snapshots (show fewer rows)
- [ ] List snapshot history with timestamps and summary
- [ ] Print clear explanations at each step

### 5.2 Makefile target

- [ ] `make demo-time-travel`
- [ ] Verify: output shows different row counts per snapshot

---

## Phase 6: Demo — Schema evolution

### 6.1 Schema evolution demo script

- [ ] Create `demos/schema_evolution.py`
- [ ] Start with base pump_fun_trades schema
- [ ] Ingest some data
- [ ] Add column `priceUsd` (double) via ALTER TABLE
- [ ] Query old data — show priceUsd is null
- [ ] Ingest new data with priceUsd populated
- [ ] Query all data — show mixed null/non-null
- [ ] Demonstrate column rename
- [ ] Print clear explanations at each step

### 6.2 Makefile target

- [ ] `make demo-schema-evolution`
- [ ] Verify: output demonstrates null backfill and new column

---

## Phase 7: Demo — Partition evolution

### 7.1 Partition evolution demo script

- [ ] Create `demos/partition_evolution.py`
- [ ] Start with truncate(blockSlot, 10000) partitioning
- [ ] Ingest some batches
- [ ] Show current partition spec and data files
- [ ] Evolve to truncate(blockSlot, 5000)
- [ ] Ingest more batches
- [ ] Show that old files were NOT rewritten
- [ ] Query across old + new partitions transparently
- [ ] Print clear explanations at each step

### 7.2 Makefile target

- [ ] `make demo-partition-evolution`
- [ ] Verify: output shows two partition specs, old files untouched

---

## Phase 8: Polish and documentation

### 8.1 Full run verification

- [ ] `make clean && make up && make generate-and-ingest && make demo-all`
- [ ] All demos run without errors
- [ ] Output is clear and educational

### 8.2 make demo-all

- [ ] `make demo-all` runs all three demos sequentially

### 8.3 README.md

- [ ] Prerequisites (Docker, Docker Compose, make)
- [ ] Quick start (3 commands to see it working)
- [ ] Architecture overview (reference SPEC.md)
- [ ] Available make targets
- [ ] Troubleshooting common issues
