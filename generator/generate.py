"""
Generate fake Solana DEX trade data as Parquet files in MinIO.

Produces incremental batches for two protocols:
  - PumpFun (simple bonding curve): 8 columns
  - PUMPAMM (concentrated liquidity): 11 columns (adds poolAddress, fee, sqrtPrice)

Output goes to MinIO s3://staging/pump_fun/ and s3://staging/pumpamm/.
"""

import os
import random
import hashlib
import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import boto3

# --- Config from env vars ---
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "1000"))
NUM_BATCHES = int(os.environ.get("NUM_BATCHES", "10"))
START_SLOT = int(os.environ.get("START_SLOT", "0"))
SLOT_RANGE = int(os.environ.get("SLOT_RANGE", "10000"))

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "password")
STAGING_BUCKET = "staging"

# --- Fake data pools ---
# Generate deterministic but realistic-looking Solana addresses
def _make_addresses(prefix, count):
    return [
        hashlib.sha256(f"{prefix}_{i}".encode()).hexdigest()[:44]
        for i in range(count)
    ]

WALLETS = _make_addresses("wallet", 200)
TOKEN_MINTS = _make_addresses("mint", 20)
POOL_ADDRESSES = _make_addresses("pool", 10)

# Base timestamp: roughly slot 0 = 2024-01-01
BASE_TIMESTAMP = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)
SLOT_DURATION_MS = 400  # ~400ms per Solana slot


def generate_pump_fun_batch(start_slot, slot_range, batch_size):
    """Generate a batch of PumpFun trades."""
    rows = {
        "blockSlot": [],
        "txIndex": [],
        "trader": [],
        "inMint": [],
        "outMint": [],
        "inAmount": [],
        "outAmount": [],
        "timestamp": [],
    }

    for i in range(batch_size):
        slot = random.randint(start_slot, start_slot + slot_range - 1)
        in_mint, out_mint = random.sample(TOKEN_MINTS, 2)

        rows["blockSlot"].append(slot)
        rows["txIndex"].append(i)
        rows["trader"].append(random.choice(WALLETS))
        rows["inMint"].append(in_mint)
        rows["outMint"].append(out_mint)
        rows["inAmount"].append(random.randint(1_000_000, 10_000_000_000))
        rows["outAmount"].append(random.randint(1_000_000, 10_000_000_000))
        rows["timestamp"].append(
            BASE_TIMESTAMP
            + datetime.timedelta(milliseconds=slot * SLOT_DURATION_MS)
        )

    # Sort by (blockSlot, txIndex)
    indices = sorted(range(batch_size), key=lambda j: (rows["blockSlot"][j], rows["txIndex"][j]))
    for key in rows:
        rows[key] = [rows[key][j] for j in indices]

    schema = pa.schema([
        ("blockSlot", pa.int64()),
        ("txIndex", pa.int32()),
        ("trader", pa.string()),
        ("inMint", pa.string()),
        ("outMint", pa.string()),
        ("inAmount", pa.int64()),
        ("outAmount", pa.int64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
    ])

    return pa.table(rows, schema=schema)


def generate_pumpamm_batch(start_slot, slot_range, batch_size):
    """Generate a batch of PUMPAMM trades (with pool-specific fields)."""
    rows = {
        "blockSlot": [],
        "txIndex": [],
        "trader": [],
        "inMint": [],
        "outMint": [],
        "inAmount": [],
        "outAmount": [],
        "timestamp": [],
        "poolAddress": [],
        "fee": [],
        "sqrtPrice": [],
    }

    for i in range(batch_size):
        slot = random.randint(start_slot, start_slot + slot_range - 1)
        in_mint, out_mint = random.sample(TOKEN_MINTS, 2)
        in_amount = random.randint(1_000_000, 10_000_000_000)

        rows["blockSlot"].append(slot)
        rows["txIndex"].append(i)
        rows["trader"].append(random.choice(WALLETS))
        rows["inMint"].append(in_mint)
        rows["outMint"].append(out_mint)
        rows["inAmount"].append(in_amount)
        rows["outAmount"].append(random.randint(1_000_000, 10_000_000_000))
        rows["timestamp"].append(
            BASE_TIMESTAMP
            + datetime.timedelta(milliseconds=slot * SLOT_DURATION_MS)
        )
        rows["poolAddress"].append(random.choice(POOL_ADDRESSES))
        rows["fee"].append(int(in_amount * random.uniform(0.001, 0.01)))
        rows["sqrtPrice"].append(random.randint(1_000_000, 1_000_000_000_000))

    # Sort by (blockSlot, txIndex)
    indices = sorted(range(batch_size), key=lambda j: (rows["blockSlot"][j], rows["txIndex"][j]))
    for key in rows:
        rows[key] = [rows[key][j] for j in indices]

    schema = pa.schema([
        ("blockSlot", pa.int64()),
        ("txIndex", pa.int32()),
        ("trader", pa.string()),
        ("inMint", pa.string()),
        ("outMint", pa.string()),
        ("inAmount", pa.int64()),
        ("outAmount", pa.int64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
        ("poolAddress", pa.string()),
        ("fee", pa.int64()),
        ("sqrtPrice", pa.int64()),
    ])

    return pa.table(rows, schema=schema)


def upload_parquet(s3_client, table, bucket, key):
    """Write a PyArrow table as Parquet and upload to S3."""
    import io
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def main():
    random.seed(42)

    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
    )

    print(f"Generating {NUM_BATCHES} batches of {BATCH_SIZE} trades each")
    print(f"Slot range per batch: {SLOT_RANGE}, starting at slot {START_SLOT}")
    print()

    for batch_idx in range(NUM_BATCHES):
        batch_start = START_SLOT + batch_idx * SLOT_RANGE
        batch_end = batch_start + SLOT_RANGE - 1
        filename = f"batch_{batch_start:06d}_{batch_end:06d}.parquet"

        # PumpFun
        pump_fun_table = generate_pump_fun_batch(batch_start, SLOT_RANGE, BATCH_SIZE)
        pump_fun_key = f"pump_fun/{filename}"
        upload_parquet(s3, pump_fun_table, STAGING_BUCKET, pump_fun_key)
        print(f"  [{batch_idx + 1}/{NUM_BATCHES}] pump_fun/{filename} ({len(pump_fun_table)} rows)")

        # PUMPAMM
        pumpamm_table = generate_pumpamm_batch(batch_start, SLOT_RANGE, BATCH_SIZE)
        pumpamm_key = f"pumpamm/{filename}"
        upload_parquet(s3, pumpamm_table, STAGING_BUCKET, pumpamm_key)
        print(f"  [{batch_idx + 1}/{NUM_BATCHES}] pumpamm/{filename} ({len(pumpamm_table)} rows)")

    total = NUM_BATCHES * BATCH_SIZE
    print()
    print(f"Done. Generated {total} trades per protocol ({total * 2} total).")
    print(f"Files in s3://{STAGING_BUCKET}/pump_fun/ and s3://{STAGING_BUCKET}/pumpamm/")


if __name__ == "__main__":
    main()
