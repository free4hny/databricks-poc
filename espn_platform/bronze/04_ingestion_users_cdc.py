# Databricks notebook source
# MAGIC %md
# MAGIC ##### =============================================================
# MAGIC ##### NOTEBOOK: 04_ingestion_users_cdc
# MAGIC ###### LAYER:    Bronze (CDC → Bronze)
# MAGIC ###### PATTERN:  Structured Streaming from Confluent Kafka
# MAGIC ###### SOURCE:   Neon Postgres users table via Debezium → Confluent
# MAGIC ###### TARGET:   s3://ecom-poc-lakehouse/espn/bronze/users_cdc/
# MAGIC ##### SCHEMA EVOLUTION:
# MAGIC #######   Uses Confluent Schema Registry
# MAGIC #######   When Postgres adds new column:
# MAGIC #######     Debezium registers new schema version
# MAGIC #######     Databricks reads it automatically
# MAGIC #######     New column appears in Bronze
# MAGIC #######     Zero manual code changes needed
# MAGIC ###### =============================================================

# COMMAND ----------

# =============================================================
# NOTEBOOK: 04_ingestion_users_cdc
# LAYER:    Bronze (CDC → Bronze)
# PATTERN:  Structured Streaming from Confluent Kafka
# SOURCE:   Neon Postgres users table via Debezium → Confluent
# TARGET:   s3://ecom-poc-lakehouse/espn/bronze/users_cdc/
#
# SCHEMA EVOLUTION:
#   Uses Confluent Schema Registry
#   When Postgres adds new column:
#     Debezium registers new schema version
#     Databricks reads it automatically
#     New column appears in Bronze
#     Zero manual code changes needed
# =============================================================

# Confluent Kafka credentials
CONFLUENT_BOOTSTRAP   = "pkc-oxqxx9.us-east-1.aws.confluent.cloud:9092"
CONFLUENT_API_KEY     = "7AXOMIJGBEUEJQ2Q"
CONFLUENT_API_SECRET  = "cfltAJJ0H9+2YIX0xmwO4VS6eEWgJ6znvu34tDRfs31Pl9Bp0qxy1iNJgeB9xEnQ"

# Confluent Schema Registry credentials
SR_ENDPOINT           = "https://psrc-40q7p6o.us-east-1.aws.confluent.cloud"
SR_API_KEY            = "6UYNLJ6MJU6ME7NU"
SR_API_SECRET         = "cfltCepRQyjJDO19CKylsPCml25ECRXtv+xZQO8flzN2Tb4ptRgeBj/tmQDjoe0A"

# Kafka topics
USERS_TOPIC           = "ecom_poc.public.users"
BETS_TOPIC            = "ecom_poc.public.bets"

# S3 paths
USERS_BRONZE_PATH     = "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/"
USERS_CHECKPOINT      = "s3://ecom-poc-lakehouse/checkpoints/users_cdc/"

print("=" * 60)
print("PIPELINE 2 — CDC CONFIGURATION")
print("=" * 60)
print(f"  Bootstrap      : {CONFLUENT_BOOTSTRAP}")
print(f"  SR Endpoint    : {SR_ENDPOINT}")
print(f"  Users topic    : {USERS_TOPIC}")
print(f"  Bets topic     : {BETS_TOPIC}")
print(f"  Bronze (users) : {USERS_BRONZE_PATH}")
print("=" * 60)

# COMMAND ----------

# # Confluent Cloud connection details
# # Replace with your actual values from downloaded API key file
# CONFLUENT_BOOTSTRAP = "pkc-oxqxx9.us-east-1.aws.confluent.cloud:9092"
# CONFLUENT_API_KEY   = "6UYNLJ6MJU6ME7NU"
# CONFLUENT_API_SECRET = "cfltCepRQyjJDO19CKylsPCml25ECRXtv+xZQO8flzN2Tb4ptRgeBj/tmQDjoe0A"

# # Kafka topic — Debezium writes users CDC here
# TOPIC = "ecom_poc.public.users"

# # Bronze target path
# BRONZE_PATH = "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/"
# CHECKPOINT  = "s3://ecom-poc-lakehouse/checkpoints/users_cdc/"

# print("=" * 60)
# print("CONFIGURATION")
# print("=" * 60)
# print(f"  Bootstrap : {CONFLUENT_BOOTSTRAP}")
# print(f"  Topic     : {TOPIC}")
# print(f"  Bronze    : {BRONZE_PATH}")
# print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — READ CDC STREAM (TRUE SCHEMA EVOLUTION)
#
# APPROACH:
#   Bronze stores complete row as JSON (after_data)
#   No hardcoded column extraction in Bronze
#   Silver extracts specific columns from after_data
#   New Postgres columns → automatically in after_data
#   Zero Bronze code changes for schema evolution
# =============================================================

import requests
import json
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import time

def parse_debezium_message(value_bytes):
    """
    Parse Confluent-encoded Debezium CDC message.
    Returns complete JSON string of the message.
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
    .option("subscribe",                    USERS_TOPIC)
    .option("startingOffsets",              "earliest")
    .option("failOnDataLoss",               "false")
    .load()
)

df_parsed = (
    df_raw
    # Parse raw bytes to JSON string
    .withColumn("_raw_payload",
        parse_udf(F.col("value"))
    )
    # Extract CDC operation type only
    # c=create, u=update, d=delete, r=read/snapshot
    .withColumn("_cdc_op",
        F.get_json_object(F.col("_raw_payload"), "$.op")
    )
    # Store complete after state as JSON
    # ALL columns preserved — no hardcoding
    # New Postgres columns automatically included
    .withColumn("after_data",
        F.get_json_object(F.col("_raw_payload"), "$.after")
    )
    # Store before state for update/delete tracking
    .withColumn("before_data",
        F.get_json_object(F.col("_raw_payload"), "$.before")
    )
    # CDC metadata
    .withColumn("_cdc_ts",          F.col("timestamp"))
    .withColumn("_ingested_at",     F.current_timestamp())
    .withColumn("_kafka_offset",    F.col("offset"))
    .withColumn("_kafka_partition", F.col("partition"))
    # Filter out deletes for Bronze
    .filter(F.col("_cdc_op").isin("c", "u", "r"))
    # Select final columns
    # after_data contains ALL business columns as JSON
    .select(
        "after_data",           # complete row — no hardcoding
        "before_data",          # previous state for updates
        "_cdc_op",
        "_cdc_ts",
        "_ingested_at",
        "_kafka_offset",
        "_kafka_partition",
        "_raw_payload"          # complete message for audit
    )
)

print("✅ Stream defined — true schema evolution")
print(f"   Columns : {df_parsed.columns}")
print()
print("   after_data contains ALL Postgres columns")
print("   New columns automatically preserved in Bronze")
print("   Silver extracts specific columns from after_data")

# COMMAND ----------

# # =============================================================
# # WHAT THIS CELL DOES:
# # Reads CDC messages from Confluent Kafka topic
# # Each message = one database change (insert/update/delete)
# # Debezium wraps each change in an envelope with:
# #   op     → operation type (c=create, u=update, d=delete)
# #   before → row state before change (null for inserts)
# #   after  → row state after change (null for deletes)
# # =============================================================

# from pyspark.sql import functions as F
# from pyspark.sql.types import (
#     StructType, StructField,
#     StringType, BooleanType, TimestampType
# )
# import time

# # Define the schema of the user record inside Debezium envelope
# # This matches exactly the columns in our Neon Postgres users table
# user_schema = StructType([
#     StructField("user_id",           StringType()),
#     StructField("email",             StringType()),
#     StructField("full_name",         StringType()),
#     StructField("country",           StringType()),
#     StructField("subscription_tier", StringType()),
#     StructField("kyc_verified",      BooleanType()),
#     StructField("created_at",        StringType()),
#     StructField("updated_at",        StringType())
# ])

# # Debezium envelope schema
# # Every CDC message has this outer structure
# debezium_schema = StructType([
#     StructField("op",     StringType()),              # c/u/d/r
#     StructField("before", user_schema),               # row before change
#     StructField("after",  user_schema),               # row after change
#     StructField("ts_ms",  StringType())               # timestamp of change
# ])

# # Read from Confluent Kafka using Structured Streaming
# df_raw = (
#     spark.readStream
#     .format("kafka")
#     .option("kafka.bootstrap.servers",       CONFLUENT_BOOTSTRAP)
#     .option("kafka.security.protocol",       "SASL_SSL")
#     .option("kafka.sasl.mechanism",          "PLAIN")
#     .option("kafka.sasl.jaas.config",
#         f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule '
#         f'required username="{CONFLUENT_API_KEY}" '
#         f'password="{CONFLUENT_API_SECRET}";'
#     )
#     .option("subscribe",                     TOPIC)
#     .option("startingOffsets",               "earliest")  # read from beginning
#     .option("failOnDataLoss",                "false")
#     .load()
# )

# # Kafka message value is binary — convert to string first
# # Then parse the JSON Debezium envelope
# df_parsed = (
#     df_raw
#     # Convert binary value to string
#     .withColumn("value_str",
#         F.col("value").cast("string")
#     )
#     # Parse JSON envelope using our schema
#     .withColumn("payload",
#         F.from_json(F.col("value_str"), debezium_schema)
#     )
#     # Extract fields from envelope
#     .withColumn("op",        F.col("payload.op"))       # operation type
#     .withColumn("before",    F.col("payload.before"))   # before state
#     .withColumn("after",     F.col("payload.after"))    # after state
#     .withColumn("ts_ms",     F.col("payload.ts_ms"))    # change timestamp

#     # Extract user fields from after (for inserts and updates)
#     .withColumn("user_id",           F.col("after.user_id"))
#     .withColumn("email",             F.col("after.email"))
#     .withColumn("full_name",         F.col("after.full_name"))
#     .withColumn("country",           F.col("after.country"))
#     .withColumn("subscription_tier", F.col("after.subscription_tier"))
#     .withColumn("kyc_verified",      F.col("after.kyc_verified"))
#     .withColumn("created_at",        F.col("after.created_at"))
#     .withColumn("updated_at",        F.col("after.updated_at"))

#     # Add CDC metadata columns
#     .withColumn("_cdc_op",        F.col("op"))          # c/u/d
#     .withColumn("_cdc_ts",        F.col("ts_ms"))       # when change happened
#     .withColumn("_ingested_at",   F.current_timestamp()) # when Databricks read it
#     .withColumn("_kafka_offset",  F.col("offset"))      # Kafka message offset
#     .withColumn("_kafka_partition", F.col("partition")) # Kafka partition

#     # Keep only business + metadata columns
#     .select(
#         "user_id", "email", "full_name", "country",
#         "subscription_tier", "kyc_verified",
#         "created_at", "updated_at",
#         "_cdc_op", "_cdc_ts", "_ingested_at",
#         "_kafka_offset", "_kafka_partition"
#     )
# )

# print("✅ Stream defined — ready to write to Bronze")
# print(f"   Schema: {[f.name for f in df_parsed.schema.fields]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Write CDC stream to Bronze Delta

# COMMAND ----------

# =============================================================
# CELL 3 — WRITE CDC STREAM TO BRONZE DELTA
#
# WHAT THIS CELL DOES:
#   Writes parsed CDC stream to Bronze Delta table
#   Append mode — Bronze keeps full change history
#   Every INSERT/UPDATE = new row in Bronze
#   Silver will deduplicate to latest version
#
# WHY APPEND AND NOT UPSERT IN BRONZE:
#   Bronze = complete audit trail
#   If user changes email 3 times:
#     Bronze has 3 rows (all 3 versions)
#     _cdc_op tells us which was insert vs update
#   Silver deduplicates to latest version only
#   This gives us both history and current state
# =============================================================

import time

query = (
    df_parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", USERS_CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start(USERS_BRONZE_PATH)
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

print("✅ CDC stream written to Bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Cell 4 — Verify Bronze CDC
# MAGIC

# COMMAND ----------

# =============================================================
# CELL 4 — VERIFY BRONZE CDC
#
# WHAT THIS CELL DOES:
#   Confirms CDC data landed correctly in Bronze
#   Shows row counts by CDC operation type
#   Previews after_data to confirm schema evolution works
#   Checks for any null after_data rows
# =============================================================

df_bronze = spark.read.format("delta").load(USERS_BRONZE_PATH)

total_rows = df_bronze.count()

print("=" * 60)
print("PIPELINE 2 — BRONZE CDC VERIFICATION (USERS)")
print("=" * 60)
print(f"  Total rows     : {total_rows}")
print(f"  Total columns  : {len(df_bronze.columns)}")
print(f"  Columns        : {df_bronze.columns}")
print()

print("  Rows by CDC operation:")
df_bronze.groupBy("_cdc_op").count().show()

print("  Sample after_data (first 3 rows):")
df_bronze.select(
    "_cdc_op",
    "_ingested_at",
    "after_data"
).show(3, truncate=False)

print("  Null check:")
null_count = df_bronze.filter(
    F.col("after_data").isNull()
).count()
print(f"  Null after_data rows : {null_count}")
print(f"  Clean rows           : {total_rows - null_count}")
print("=" * 60)

# COMMAND ----------


