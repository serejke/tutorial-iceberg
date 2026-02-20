"""
Demo: Iceberg Partition Evolution

Shows how Iceberg can change the partition scheme of a table without
rewriting any existing data files.

Steps:
  1. Create a table with truncate(blockSlot, 10000) partitioning
  2. Ingest data and inspect partition spec + data files
  3. Evolve to truncate(blockSlot, 5000)
  4. Ingest more data under the new partition scheme
  5. Show old files are untouched, new files use new partitioning
  6. Query across both partition layouts transparently
"""
import random
import datetime

import pyarrow as pa
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "warehouse.partition_evolution_demo"
BASE_TS = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)

WALLETS = [f"wallet_{i:04d}" for i in range(50)]
MINTS = [f"mint_{i:04d}" for i in range(10)]


def make_batch(start_slot, count, slot_range=10000):
    rows = {
        "blockSlot": [], "txIndex": [], "trader": [],
        "inMint": [], "outMint": [], "inAmount": [],
        "outAmount": [], "timestamp": [],
    }
    for i in range(count):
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
print("DEMO: Iceberg Partition Evolution")
print("=" * 60)

# Step 1: Create table with initial partitioning
print("\n--- Step 1: Create table with truncate(blockSlot, 10000) ---")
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
print(f"Created {TABLE}")
print("Partition spec: truncate(blockSlot, 10000)")

# Step 2: Ingest data under original partition scheme
print("\n--- Step 2: Ingest 1000 rows (slots 0–19999) ---")
random.seed(300)

batch1 = make_batch(0, 500)
spark.createDataFrame(batch1.to_pandas()).writeTo(TABLE).append()

batch2 = make_batch(10000, 500)
spark.createDataFrame(batch2.to_pandas()).writeTo(TABLE).append()

count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE}").collect()[0].cnt
print(f"Ingested {count} rows")

# Show data files and their partitions
print("\nData files (before evolution):")
files_before = spark.sql(f"""
    SELECT file_path, partition, record_count, file_size_in_bytes
    FROM {TABLE}.files
""").collect()
for f in files_before:
    print(f"  partition={f.partition}  records={f.record_count}  size={f.file_size_in_bytes}B")

file_count_before = len(files_before)
print(f"\nTotal data files: {file_count_before}")

# Step 3: Evolve partition scheme
print("\n--- Step 3: Evolve to truncate(blockSlot, 5000) ---")
spark.sql(f"""
    ALTER TABLE {TABLE}
    REPLACE PARTITION FIELD truncate(blockSlot, 10000)
    WITH truncate(blockSlot, 5000)
""")
print("Partition spec evolved! No data files were rewritten.")
print("New partition spec: truncate(blockSlot, 5000)")

# Step 4: Ingest data under new partition scheme
print("\n--- Step 4: Ingest 500 more rows (slots 20000–29999) ---")
batch3 = make_batch(20000, 500)
spark.createDataFrame(batch3.to_pandas()).writeTo(TABLE).append()

new_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE}").collect()[0].cnt
print(f"Total rows: {new_count}")

# Step 5: Show old files untouched + new files use new scheme
print("\n--- Step 5: Data files after evolution ---")
files_after = spark.sql(f"""
    SELECT file_path, partition, record_count, file_size_in_bytes
    FROM {TABLE}.files
""").collect()
for f in files_after:
    print(f"  partition={f.partition}  records={f.record_count}  size={f.file_size_in_bytes}B")

file_count_after = len(files_after)
print(f"\nData files before evolution: {file_count_before}")
print(f"Data files after evolution:  {file_count_after}")
print(f"New files added: {file_count_after - file_count_before}")
print("Old data files were NOT rewritten — they still use the old partition spec.")

# Step 6: Query across both partition layouts
print("\n--- Step 6: Query across old + new partitions ---")
print("Iceberg transparently reads from both partition layouts:\n")
spark.sql(f"""
    SELECT
        CASE
            WHEN blockSlot < 10000 THEN '0-9999 (old partition)'
            WHEN blockSlot < 20000 THEN '10000-19999 (old partition)'
            ELSE '20000-29999 (new partition)'
        END as slot_range,
        COUNT(*) as trade_count
    FROM {TABLE}
    GROUP BY 1
    ORDER BY 1
""").show(truncate=False)

print(f"""
--- What you just saw ---
1. Started with truncate(blockSlot, 10000) — buckets of 10K slots.
2. Evolved to truncate(blockSlot, 5000) — finer-grained buckets.
3. Existing data files were NOT rewritten. They still carry the old
   partition spec. Only new writes use the new spec.
4. Queries work transparently across both partition layouts.

Key takeaway: Partition evolution is a metadata-only operation.
In traditional data warehouses, changing partitioning requires a
full table rewrite. Iceberg does it instantly, regardless of size.
This lets you adapt your partition strategy as query patterns evolve.
""")

print("=" * 60)
spark.stop()
