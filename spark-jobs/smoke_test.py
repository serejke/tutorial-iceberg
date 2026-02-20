"""Smoke test: verify Spark can connect to the Iceberg REST catalog."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

print("=" * 60)
print("SMOKE TEST: Spark + Iceberg REST Catalog")
print("=" * 60)

namespaces = spark.sql("SHOW NAMESPACES").collect()
print(f"Namespaces found: {len(namespaces)}")
for ns in namespaces:
    print(f"  - {ns[0]}")

print("")
print("SUCCESS: Spark connected to Iceberg REST catalog")
print("=" * 60)

spark.stop()
