"""
Demo: Iceberg Time Travel

Shows how Iceberg maintains snapshots of table state, allowing you to
query data as it existed at any previous point in time.

Steps:
  1. Create a fresh table
  2. Ingest batches one by one (each creates a new snapshot)
  3. Show the snapshot history
  4. Query the table as of different snapshots
"""
import os
import random
import datetime
import io

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "warehouse.time_travel_demo"
BATCH_SIZE = 500
NUM_BATCHES = 4
SLOT_RANGE = 10000

# --- Fake data generation (inline, self-contained demo) ---
WALLETS = [f"wallet_{i:04d}" for i in range(50)]
MINTS = [f"mint_{i:04d}" for i in range(10)]
BASE_TS = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)


def make_batch(start_slot, batch_size, slot_range):
    rows = {
        "blockSlot": [], "txIndex": [], "trader": [],
        "inMint": [], "outMint": [], "inAmount": [],
        "outAmount": [], "timestamp": [],
    }
    for i in range(batch_size):
        slot = random.randint(start_slot, start_slot + slot_range - 1)
        in_mint, out_mint = random.sample(MINTS, 2)
        rows["blockSlot"].append(slot)
        rows["txIndex"].append(i)
        rows["trader"].append(random.choice(WALLETS))
        rows["inMint"].append(in_mint)
        rows["outMint"].append(out_mint)
        rows["inAmount"].append(random.randint(1_000_000, 10_000_000_000))
        rows["outAmount"].append(random.randint(1_000_000, 10_000_000_000))
        rows["timestamp"].append(
            BASE_TS + datetime.timedelta(milliseconds=slot * 400)
        )
    schema = pa.schema([
        ("blockSlot", pa.int64()), ("txIndex", pa.int32()),
        ("trader", pa.string()), ("inMint", pa.string()),
        ("outMint", pa.string()), ("inAmount", pa.int64()),
        ("outAmount", pa.int64()), ("timestamp", pa.timestamp("us", tz="UTC")),
    ])
    return pa.table(rows, schema=schema)


# ============================================================
print("=" * 60)
print("DEMO: Iceberg Time Travel")
print("=" * 60)

# Step 1: Clean slate
print("\n--- Step 1: Create fresh table ---")
spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
spark.sql(f"""
    CREATE TABLE {TABLE} (
        blockSlot   BIGINT,
        txIndex     INT,
        trader      STRING,
        inMint      STRING,
        outMint     STRING,
        inAmount    BIGINT,
        outAmount   BIGINT,
        timestamp   TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (truncate(blockSlot, 10000))
""")
print(f"Created table: {TABLE}")

# Step 2: Ingest batches one by one
print(f"\n--- Step 2: Ingest {NUM_BATCHES} batches of {BATCH_SIZE} rows ---")
random.seed(100)
snapshot_ids = []

for batch_idx in range(NUM_BATCHES):
    start_slot = batch_idx * SLOT_RANGE
    batch_pa = make_batch(start_slot, BATCH_SIZE, SLOT_RANGE)
    batch_df = spark.createDataFrame(batch_pa.to_pandas())
    batch_df.writeTo(TABLE).append()

    # Get the latest snapshot ID
    latest = spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()[0].snapshot_id
    snapshot_ids.append(latest)

    total = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE}").collect()[0].cnt
    print(f"  Batch {batch_idx + 1}: +{BATCH_SIZE} rows → total={total}  (snapshot_id={latest})")

# Step 3: Show snapshot history
print(f"\n--- Step 3: Snapshot history ---")
print("Iceberg keeps a full history of every change made to the table.\n")
snapshots_df = spark.sql(f"""
    SELECT snapshot_id, committed_at, operation, summary
    FROM {TABLE}.snapshots
    ORDER BY committed_at
""")
for row in snapshots_df.collect():
    summary = row.summary
    added = summary.get("added-records", "?") if summary else "?"
    total = summary.get("total-records", "?") if summary else "?"
    print(f"  snapshot={row.snapshot_id}  time={row.committed_at}  op={row.operation}  added={added}  total={total}")

# Step 4: Time travel queries
print(f"\n--- Step 4: Time travel queries ---")
print("Query the table as it existed at each snapshot:\n")

for i, sid in enumerate(snapshot_ids):
    count = spark.sql(
        f"SELECT COUNT(*) as cnt FROM {TABLE} VERSION AS OF {sid}"
    ).collect()[0].cnt
    print(f"  After batch {i + 1} (snapshot {sid}): {count} rows")

print(f"\n  Current (latest): {spark.sql(f'SELECT COUNT(*) as cnt FROM {TABLE}').collect()[0].cnt} rows")

print(f"""
--- What you just saw ---
Each batch append created a new Iceberg snapshot. You can query any
historical state without maintaining separate copies of the data.
This is possible because Iceberg tracks metadata (manifest lists,
manifest files, data files) for each snapshot independently.

Key takeaway: Iceberg time travel is free — old snapshots point to
the same physical data files. No data duplication occurs.
""")

print("=" * 60)
spark.stop()
