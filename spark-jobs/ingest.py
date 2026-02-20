"""Ingest Parquet batches from MinIO staging into Iceberg tables.

Reads all Parquet files from s3a://staging/pump_fun/ and s3a://staging/pumpamm/,
and appends each protocol's data as a single Iceberg snapshot.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

STAGING_BASE = "s3a://staging"

TABLES = {
    "pump_fun": "warehouse.pump_fun_trades",
    "pumpamm": "warehouse.pumpamm_trades",
}

print("=" * 60)
print("Ingesting staged Parquet files into Iceberg tables")
print("=" * 60)

for protocol, table_name in TABLES.items():
    staging_path = f"{STAGING_BASE}/{protocol}/"

    print(f"\nProtocol: {protocol}")
    print(f"  Source: {staging_path}")
    print(f"  Target: {table_name}")

    try:
        df = spark.read.parquet(staging_path)
    except Exception as e:
        print(f"  SKIP: no files found ({e})")
        continue

    row_count = df.count()
    if row_count == 0:
        print("  SKIP: no rows")
        continue

    df.writeTo(table_name).append()
    print(f"  Ingested {row_count} rows")

    # Show snapshot count
    snapshots = spark.sql(f"SELECT * FROM {table_name}.snapshots").collect()
    print(f"  Total snapshots: {len(snapshots)}")

print()
print("Ingestion complete.")
print("=" * 60)

spark.stop()
