# Databricks notebook source
# =============================================================
# NOTEBOOK: 05_ingestion_bets_cdc
# LAYER:    Bronze (CDC → Bronze)
# PATTERN:  Structured Streaming from Confluent Kafka
# SOURCE:   Neon Postgres bets table via Debezium → Confluent
# TARGET:   s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/
#
# WHAT THIS NOTEBOOK DOES:
#   Reads CDC messages from Confluent Kafka
#   topic: ecom_poc.public.bets
#   Stores complete row as after_data JSON
#   No hardcoded columns — schema evolution safe
#   Writes to Bronze Delta table
#
# WHY SEPARATE NOTEBOOK FROM USERS CDC:
#   Different Kafka topic
#   Different schema
#   Different schedule in production
#   Different team ownership possible
#   Failure of bets pipeline does not
#   affect users pipeline
# =============================================================

# Confluent Kafka credentials
CONFLUENT_BOOTSTRAP  = "pkc-oxqxx9.us-east-1.aws.confluent.cloud:9092"
CONFLUENT_API_KEY    = "7AXOMIJGBEUEJQ2Q"
CONFLUENT_API_SECRET = "cfltAJJ0H9+2YIX0xmwO4VS6eEWgJ6znvu34tDRfs31Pl9Bp0qxy1iNJgeB9xEnQ"

# Kafka topic for bets CDC
BETS_TOPIC      = "ecom_poc.public.bets"

# S3 paths
BETS_BRONZE_PATH = "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/"
BETS_CHECKPOINT  = "s3://ecom-poc-lakehouse/checkpoints/bets_cdc/"

print("=" * 60)
print("PIPELINE 2 — BETS CDC CONFIGURATION")
print("=" * 60)
print(f"  Bootstrap      : {CONFLUENT_BOOTSTRAP}")
print(f"  Topic          : {BETS_TOPIC}")
print(f"  Bronze (bets)  : {BETS_BRONZE_PATH}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — READ BETS CDC STREAM FROM CONFLUENT KAFKA
#
# SAME APPROACH AS USERS CDC:
#   Store complete row as after_data JSON
#   No hardcoded columns
#   Schema evolution safe
#
# BETS ARE FINANCIALLY CRITICAL:
#   Every bet change must be captured
#   op=c → new bet placed
#   op=u → bet status changed
#         (pending → won/lost/void)
#   op=d → bet cancelled (rare)
#
# WHY WE KEEP DELETES IN BETS:
#   Unlike users CDC where we filter deletes
#   Bets deletes are financially significant
#   A deleted bet = cancelled bet
#   Must be tracked for reconciliation
#   So we capture ALL operations
# =============================================================

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import time

def parse_debezium_message(value_bytes):
    """
    Parse Confluent Debezium CDC message.
    Returns complete JSON string.
    """
    if value_bytes is None:
        return None
    try:
        return value_bytes.decode("utf-8")
    except Exception:
        try:
            payload = value_bytes[5:]
            return payload.decode("utf-8")
        except Exception:
            return None

parse_udf = F.udf(
    lambda x: parse_debezium_message(x)
    if x else None,
    StringType()
)

# Read raw bytes from Confluent Kafka
df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers",      CONFLUENT_BOOTSTRAP)
    .option("kafka.security.protocol",      "SASL_SSL")
    .option("kafka.sasl.mechanism",         "PLAIN")
    .option("kafka.sasl.jaas.config",
        f'kafkashaded.org.apache.kafka.common.security'
        f'.plain.PlainLoginModule required '
        f'username="{CONFLUENT_API_KEY}" '
        f'password="{CONFLUENT_API_SECRET}";'
    )
    .option("subscribe",                    BETS_TOPIC)
    .option("startingOffsets",              "earliest")
    .option("failOnDataLoss",               "false")
    .load()
)

# Parse CDC messages
df_parsed = (
    df_raw
    # Parse raw bytes to JSON
    .withColumn("_raw_payload",
        parse_udf(F.col("value"))
    )
    # Extract CDC operation
    # c=create, u=update, d=delete, r=snapshot
    .withColumn("_cdc_op",
        F.get_json_object(F.col("_raw_payload"), "$.op")
    )
    # Store complete after state
    # ALL bet columns preserved as JSON
    .withColumn("after_data",
        F.get_json_object(F.col("_raw_payload"), "$.after")
    )
    # Store before state
    # Critical for bets: shows previous status
    # e.g. before=pending, after=won
    .withColumn("before_data",
        F.get_json_object(F.col("_raw_payload"), "$.before")
    )
    # CDC metadata
    .withColumn("_cdc_ts",          F.col("timestamp"))
    .withColumn("_ingested_at",     F.current_timestamp())
    .withColumn("_kafka_offset",    F.col("offset"))
    .withColumn("_kafka_partition", F.col("partition"))
    # NOTE: we keep ALL operations for bets
    # including deletes (cancelled bets)
    # unlike users where we filter deletes
    # NOTE: Filter rules for bets
    # Keep op=c → new bet placed
    # Keep op=u → bet status changed
    # Keep op=d → cancelled bet (financially important)
    # Skip op=r → old snapshots (may have Base64 encoding)
    # Skip op=NULL → tombstone/metadata messages
    .filter(
        F.col("_cdc_op").isin("c", "u", "d")
    )
    .select(
        "after_data",
        "before_data",
        "_cdc_op",
        "_cdc_ts",
        "_ingested_at",
        "_kafka_offset",
        "_kafka_partition",
        "_raw_payload"
    )
)

print("✅ Bets CDC stream defined")
print(f"   Columns : {df_parsed.columns}")
print()
print("   Capturing operations:")
print("   op=c → new bet placed")
print("   op=u → bet status changed (pending→won/lost)")
print("   op=d → bet cancelled")
print("   op=r → SKIPPED (old snapshot, Base64 encoded)")
print("   op=NULL → SKIPPED (tombstone messages)")

print("✅ Bets CDC stream defined")
print(f"   Columns : {df_parsed.columns}")
print()
print("   Capturing ALL operations:")
print("   op=c → new bet placed")
print("   op=u → bet status changed (pending→won/lost)")
print("   op=d → bet cancelled")

# COMMAND ----------

# =============================================================
# CELL 3 — WRITE BETS CDC STREAM TO BRONZE DELTA
#
# SAME PATTERN AS USERS CDC:
#   Append mode — Bronze keeps full bet history
#   Every status change = new row in Bronze
#   Example bet journey in Bronze:
#     Row 1: op=c, after={status:pending, stake:100}
#     Row 2: op=u, after={status:won,     stake:100}
#   Silver deduplicates to latest status
#
# WHY FULL HISTORY MATTERS FOR BETS:
#   Regulatory requirement:
#     UK Gambling Commission requires
#     full audit trail of every bet change
#   Financial reconciliation:
#     Every status change = potential payout
#     Must prove chain of events
#   Dispute resolution:
#     User claims bet was placed at different odds
#     Bronze proves exact odds at placement time
# =============================================================

import time

query = (
    df_parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", BETS_CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start(BETS_BRONZE_PATH)
)

# Serverless timeout workaround
timeout_seconds = 120
start_time      = time.time()

while query.isActive:
    elapsed = time.time() - start_time
    if elapsed > timeout_seconds:
        query.stop()
        print("⏱️  Timeout reached — stopping stream")
        break
    time.sleep(5)
    progress = query.lastProgress
    if progress and progress.get("numInputRows", 0) == 0:
        query.stop()
        break

print("✅ Bets CDC stream written to Bronze")

# COMMAND ----------

# =============================================================
# CELL 4 — VERIFY BETS CDC BRONZE
#
# CONFIRMS:
#   Correct row count (3 bets inserted in Neon)
#   All operations captured correctly
#   after_data contains complete bet record
#   before_data null for inserts (expected)
#   No null after_data rows
# =============================================================

df_bronze = spark.read.format("delta").load(BETS_BRONZE_PATH)

total_rows = df_bronze.count()

print("=" * 60)
print("PIPELINE 2 — BRONZE BETS CDC VERIFICATION")
print("=" * 60)
print(f"  Total rows     : {total_rows}")
print(f"  Total columns  : {len(df_bronze.columns)}")
print()
print("  Rows by CDC operation:")
df_bronze.groupBy("_cdc_op").count().show()

print("  Sample after_data (first 3 rows):")
df_bronze.select(
    "_cdc_op",
    "after_data",
    "before_data"
).show(3, truncate=False)

print("  Null check:")
null_count = df_bronze.filter(
    F.col("after_data").isNull()
).count()
print(f"  Null after_data : {null_count}")
print(f"  Clean rows      : {total_rows - null_count}")
print("=" * 60)

# COMMAND ----------

# paths = [
#     "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/",
#     "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/",
#     "s3://ecom-poc-lakehouse/checkpoints/users_cdc/",
#     "s3://ecom-poc-lakehouse/checkpoints/bets_cdc/",
#     "s3://ecom-poc-lakehouse/espn/silver/users/"
# ]

# for path in paths:
#     try:
#         dbutils.fs.rm(path, recurse=True)
#         print(f"✅ Deleted: {path}")
#     except:
#         print(f"⚠️  Not found: {path}")

# COMMAND ----------

# # Run in any notebook first
# paths = [
#     "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/",
#     "s3://ecom-poc-lakehouse/checkpoints/bets_cdc/"
# ]
# for path in paths:
#     try:
#         dbutils.fs.rm(path, recurse=True)
#         print(f"✅ Deleted: {path}")
#     except:
#         print(f"⚠️  Not found: {path}")

# COMMAND ----------


