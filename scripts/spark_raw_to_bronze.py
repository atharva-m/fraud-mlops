import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql.window import Window
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    BooleanType,
)

# -----------------------
# Setup
# -----------------------
ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
BRONZE_DIR = ROOT / "data" / "bronze"

load_dotenv(ROOT / ".env")
PII_SALT = os.getenv("PII_SECRET_SALT")

spark = (
    SparkSession.builder.appName("raw_to_bronze_fraud")
    .master("local[*]")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -----------------------
# Schema (aligns with Avro contract)
# -----------------------
schema = StructType(
    [
        StructField("transaction_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("merchant_id", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("currency", StringType(), False),
        StructField("timestamp_ms", LongType(), False),
        StructField("channel", StringType(), False),  # enum validated below
        StructField("device_id", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("mcc", StringType(), False),
        StructField("is_authorized", BooleanType(), False),
        StructField("label_is_fraud", BooleanType(), True),
    ]
)

# -----------------------
# Read raw JSONL
# -----------------------
# raw_path = str(RAW_DIR / "*.jsonl")
raw_glob = RAW_DIR.as_posix() + "/*.jsonl"
print(f"Attempting to load data from path: {raw_glob}")

files = [p.as_posix() for p in RAW_DIR.glob("*.jsonl")]
if not files:
    raise FileNotFoundError(f"No .jsonl files found under {RAW_DIR}")

df_raw = spark.read.schema(schema).json(files)  # pass a list of files instead of a glob

# -----------------------
# Basic validation filters (fail-fast rows go to quarantine)
# -----------------------
valid_channel = F.col("channel").isin("POS", "WEB", "APP")
valid_amount = F.col("amount") > F.lit(0.0)
not_null_essential = (
    F.col("transaction_id").isNotNull()
    & F.col("user_id").isNotNull()
    & F.col("merchant_id").isNotNull()
    & F.col("timestamp_ms").isNotNull()
    & F.col("currency").isNotNull()
)

df_good = df_raw.where(valid_channel & valid_amount & not_null_essential)
df_bad = df_raw.where(~(valid_channel & valid_amount & not_null_essential))

# Optional: write quarantined records for inspection
quarantine_dir = str(BRONZE_DIR / "_quarantine")
(
    df_bad.withColumn("ingest_ts", F.current_timestamp())
    .coalesce(1)
    .write.mode("append")
    .json(quarantine_dir)
)

# -----------------------
# Derive event times & partitions
# -----------------------
df = df_good.withColumn(
    "event_ts", F.to_timestamp(F.col("timestamp_ms") / F.lit(1000.0))
).withColumn("p_eventdate", F.to_date(F.col("event_ts")))

# -----------------------
# PII-safe transforms
# - hash IP with salt
# - snap lat/lon to ~3 decimal places (≈100m)
# -----------------------
df = (
    df.withColumn(
        "ip_hashed",
        F.when(
            F.col("ip").isNotNull(),
            F.sha2(F.concat_ws(":", F.col("ip"), F.lit(PII_SALT)), 256),
        ).otherwise(F.lit(None).cast("string")),
    )
    .withColumn(
        "lat_q",
        F.when(F.col("lat").isNotNull(), F.bround(F.col("lat"), 3)).otherwise(
            F.lit(None).cast("double")
        ),
    )
    .withColumn(
        "lon_q",
        F.when(F.col("lon").isNotNull(), F.bround(F.col("lon"), 3)).otherwise(
            F.lit(None).cast("double")
        ),
    )
)

# -----------------------
# De-duplication (by transaction_id keeping latest event_ts)
# -----------------------
w = F.window(
    F.col("event_ts"), "36500 days"
)  # wide window; we just need a key-based dedup
df = (
    df.withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("transaction_id").orderBy(
                F.col("event_ts").desc_nulls_last()
            )
        ),
    )
    .where(F.col("rn") == 1)
    .drop("rn")
)

# -----------------------
# Select bronze columns (near-raw + safe)
# -----------------------
bronze_cols = [
    "transaction_id",
    "user_id",
    "merchant_id",
    "amount",
    "currency",
    "channel",
    "device_id",
    "ip_hashed",
    "lat_q",
    "lon_q",
    "mcc",
    "is_authorized",
    "timestamp_ms",
    "event_ts",
    "p_eventdate",
    "label_is_fraud",  # typically null in bronze
]

df_bronze = df.select(*bronze_cols)

# -----------------------
# Write to bronze (partitioned by date)
# -----------------------
out_path = str(BRONZE_DIR / "transactions")
(
    df_bronze.repartition(1, "p_eventdate")  # small local job: compact output per day
    .write.mode("append")
    .partitionBy("p_eventdate")
    .parquet(out_path)
)

print(f"Wrote bronze to: {out_path}")

spark.stop()
