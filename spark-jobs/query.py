"""Example analytical queries against Iceberg tables."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

print("=" * 60)
print("Example Queries")
print("=" * 60)

# --- 1. Count trades per protocol ---
print("\n--- Trade counts per protocol ---")
for table in ["warehouse.pump_fun_trades", "warehouse.pumpamm_trades"]:
    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {table}").collect()[0].cnt
    print(f"  {table}: {count} trades")

# --- 2. Top traders by volume (inAmount) ---
print("\n--- Top 5 traders by inAmount (pump_fun_trades) ---")
spark.sql("""
    SELECT trader, SUM(inAmount) as total_in, COUNT(*) as trade_count
    FROM warehouse.pump_fun_trades
    GROUP BY trader
    ORDER BY total_in DESC
    LIMIT 5
""").show(truncate=40)

# --- 3. Trades in a specific slot range (demonstrates partition pruning) ---
print("--- Trades in slot range 20000-29999 (partition pruning) ---")
result = spark.sql("""
    SELECT COUNT(*) as cnt, MIN(blockSlot) as min_slot, MAX(blockSlot) as max_slot
    FROM warehouse.pump_fun_trades
    WHERE blockSlot >= 20000 AND blockSlot < 30000
""")
result.show()

# --- 4. PUMPAMM: average fee by pool ---
print("--- Average fee by pool (pumpamm_trades) ---")
spark.sql("""
    SELECT poolAddress, AVG(fee) as avg_fee, COUNT(*) as trades
    FROM warehouse.pumpamm_trades
    GROUP BY poolAddress
    ORDER BY trades DESC
    LIMIT 5
""").show(truncate=40)

print("=" * 60)
spark.stop()
