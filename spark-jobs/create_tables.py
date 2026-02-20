"""Create Iceberg tables for PumpFun and PUMPAMM trades.

Idempotent: skips tables that already exist.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

print("=" * 60)
print("Creating Iceberg tables")
print("=" * 60)

# Create namespace
spark.sql("CREATE NAMESPACE IF NOT EXISTS warehouse")
print("Namespace 'warehouse' ready")

# --- pump_fun_trades ---
# USING iceberg: declares this as an Iceberg-managed table (not a plain Hive table).
# PARTITIONED BY truncate(blockSlot, 10000): groups data into 10K-slot ranges.
# This is Iceberg's "hidden partitioning" — queries filter on blockSlot directly
# and Iceberg automatically prunes partitions. No need for explicit partition columns.
spark.sql("""
    CREATE TABLE IF NOT EXISTS warehouse.pump_fun_trades (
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
print("Table 'warehouse.pump_fun_trades' ready")

# --- pumpamm_trades ---
spark.sql("""
    CREATE TABLE IF NOT EXISTS warehouse.pumpamm_trades (
        blockSlot   BIGINT,
        txIndex     INT,
        trader      STRING,
        inMint      STRING,
        outMint     STRING,
        inAmount    BIGINT,
        outAmount   BIGINT,
        timestamp   TIMESTAMP,
        poolAddress STRING,
        fee         BIGINT,
        sqrtPrice   BIGINT
    )
    USING iceberg
    PARTITIONED BY (truncate(blockSlot, 10000))
""")
print("Table 'warehouse.pumpamm_trades' ready")

print()
print("All tables created. Listing:")
tables = spark.sql("SHOW TABLES IN warehouse").collect()
for t in tables:
    print(f"  - {t.namespace}.{t.tableName}")

print("=" * 60)
spark.stop()
