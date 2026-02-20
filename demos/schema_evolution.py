"""
Demo: Iceberg Schema Evolution

Shows how Iceberg handles schema changes (add, rename columns) without
rewriting existing data files.

Steps:
  1. Create a table and ingest initial data
  2. Add a new column (priceUsd)
  3. Show old data returns null for new column
  4. Ingest new data with the new column populated
  5. Query all data — mixed null/non-null
  6. Rename a column
"""
import random
import datetime

import pyarrow as pa
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "warehouse.schema_evolution_demo"
BASE_TS = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)

WALLETS = [f"wallet_{i:04d}" for i in range(50)]
MINTS = [f"mint_{i:04d}" for i in range(10)]


def make_batch(start_slot, count, include_price=False):
    rows = {
        "blockSlot": [], "txIndex": [], "trader": [],
        "inMint": [], "outMint": [], "inAmount": [],
        "outAmount": [], "timestamp": [],
    }
    if include_price:
        rows["priceUsd"] = []

    for i in range(count):
        slot = random.randint(start_slot, start_slot + 9999)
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
        if include_price:
            rows["priceUsd"].append(round(random.uniform(0.001, 100.0), 6))

    fields = [
        ("blockSlot", pa.int64()), ("txIndex", pa.int32()),
        ("trader", pa.string()), ("inMint", pa.string()),
        ("outMint", pa.string()), ("inAmount", pa.int64()),
        ("outAmount", pa.int64()), ("timestamp", pa.timestamp("us", tz="UTC")),
    ]
    if include_price:
        fields.append(("priceUsd", pa.float64()))

    return pa.table(rows, schema=pa.schema(fields))


# ============================================================
print("=" * 60)
print("DEMO: Iceberg Schema Evolution")
print("=" * 60)

# Step 1: Create table and ingest initial data
print("\n--- Step 1: Create table with base schema ---")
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
print(f"Created {TABLE} with 8 columns")

random.seed(200)
batch1 = make_batch(0, 500)
spark.createDataFrame(batch1.to_pandas()).writeTo(TABLE).append()
print(f"Ingested 500 rows (without priceUsd)")

# Show current schema
print("\nCurrent schema:")
for field in spark.table(TABLE).schema.fields:
    print(f"  {field.name}: {field.dataType.simpleString()}")

# Step 2: Add a new column
print("\n--- Step 2: Add column 'priceUsd' (DOUBLE) ---")
spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN priceUsd DOUBLE")
print("Column added via ALTER TABLE. No data files were rewritten!")

print("\nUpdated schema:")
for field in spark.table(TABLE).schema.fields:
    print(f"  {field.name}: {field.dataType.simpleString()}")

# Step 3: Query old data — priceUsd is null
print("\n--- Step 3: Old data shows NULL for new column ---")
print("Old rows were NOT rewritten — Iceberg returns null at read time.\n")
spark.sql(f"""
    SELECT blockSlot, trader, inAmount, priceUsd
    FROM {TABLE}
    LIMIT 5
""").show(truncate=30)

null_count = spark.sql(
    f"SELECT COUNT(*) as cnt FROM {TABLE} WHERE priceUsd IS NULL"
).collect()[0].cnt
print(f"Rows with priceUsd = NULL: {null_count} (all 500 original rows)")

# Step 4: Ingest new data with priceUsd populated
print("\n--- Step 4: Ingest new data WITH priceUsd ---")
batch2 = make_batch(10000, 500, include_price=True)
spark.createDataFrame(batch2.to_pandas()).writeTo(TABLE).append()
print("Ingested 500 new rows with priceUsd values")

# Step 5: Query all data — mixed null/non-null
print("\n--- Step 5: Query all data (old + new) ---")
print("Old rows return null for priceUsd, new rows have values:\n")
spark.sql(f"""
    SELECT blockSlot, trader, priceUsd
    FROM {TABLE}
    ORDER BY blockSlot
    LIMIT 10
""").show(truncate=30)

stats = spark.sql(f"""
    SELECT
        COUNT(*) as total,
        COUNT(priceUsd) as with_price,
        (COUNT(*) - COUNT(priceUsd)) as without_price
    FROM {TABLE}
""").collect()[0]
print(f"Total rows: {stats.total}")
print(f"  With priceUsd: {stats.with_price}")
print(f"  Without priceUsd (null): {stats.without_price}")

# Step 6: Rename a column
print("\n--- Step 6: Rename column 'inAmount' → 'inputAmount' ---")
spark.sql(f"ALTER TABLE {TABLE} RENAME COLUMN inAmount TO inputAmount")
print("Column renamed. Again, no data files were rewritten!\n")

print("Final schema:")
for field in spark.table(TABLE).schema.fields:
    print(f"  {field.name}: {field.dataType.simpleString()}")

print(f"""\nSample with renamed column:""")
spark.sql(f"""
    SELECT blockSlot, trader, inputAmount, priceUsd
    FROM {TABLE}
    LIMIT 5
""").show(truncate=30)

print(f"""
--- What you just saw ---
1. ADD COLUMN: Added priceUsd without touching existing data files.
   Old rows return NULL for the new column at read time.
2. New writes include the new column alongside old data seamlessly.
3. RENAME COLUMN: Iceberg tracks columns by ID (not name), so
   renaming is a metadata-only operation — zero data rewriting.

Key takeaway: Iceberg decouples schema from physical storage.
Schema changes are metadata-only operations, making them instant
and safe regardless of table size.
""")

print("=" * 60)
spark.stop()
