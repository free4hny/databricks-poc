# Databricks notebook source
# =============================================================
# NOTEBOOK: 05_espn_silver_users_cdc
# LAYER:    Silver (Bronze CDC → Silver)
# SOURCE:   s3://ecom-poc-lakehouse/espn/bronze/users_cdc/
# TARGET:   s3://ecom-poc-lakehouse/espn/silver/users/
#
# WHAT THIS NOTEBOOK DOES:
#   1. Reads CDC Bronze records (after_data JSON)
#   2. Extracts individual columns from after_data
#   3. Validates each row against business rules
#   4. Masks PII (email) for GDPR compliance
#   5. Deduplicates to latest version per user
#   6. Writes clean data to Silver Delta table
#
# WHY DEDUPLICATE HERE NOT IN BRONZE:
#   Bronze has full history (all 3 email changes)
#   Silver has current state (latest email only)
#   Both are useful:
#     Bronze → audit trail, legal compliance
#     Silver → current state for ML + dashboards
#
# GDPR NOTE:
#   email is PII — masked in Silver
#   original email stays in Bronze _raw_payload
#   if GDPR deletion requested:
#     delete from Bronze _raw_payload
#     Silver already masked → no action needed
# =============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_PATH = "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/"
SILVER_PATH = "s3://ecom-poc-lakehouse/espn/silver/users/"

# Valid values for business rules
VALID_TIERS = ["free", "espn_plus", "espn_premium"]
VALID_COUNTRIES = ["US", "GB", "CA", "AU", "DE",
                   "FR", "IN", "BR", "JP", "MX"]

print("=" * 60)
print("PIPELINE 2 — SILVER USERS CDC CONFIGURATION")
print("=" * 60)
print(f"  Source (bronze) : {BRONZE_PATH}")
print(f"  Target (silver) : {SILVER_PATH}")
print(f"  Valid tiers     : {VALID_TIERS}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — READ BRONZE AND EXTRACT COLUMNS
#
# WHAT THIS CELL DOES:
#   Reads Bronze CDC records
#   Extracts individual columns from after_data JSON
#   This is where schema evolution is handled:
#     Known columns → extracted by name
#     Unknown new columns → stay in after_data
#     When new column needed → add one line here
#
# TIMESTAMP CONVERSION:
#   Debezium sends Postgres timestamps as microseconds
#   since epoch (not human readable)
#   We convert to proper timestamp here
#   Formula: microseconds / 1,000,000 = seconds
#            seconds → timestamp
# =============================================================

df_bronze = spark.read.format("delta").load(BRONZE_PATH)

print(f"Bronze rows : {df_bronze.count()}")
print(f"Sample after_data:")
df_bronze.select("after_data").show(2, truncate=False)

# Extract columns from after_data JSON
# Each line = one column from Postgres users table
# To add new column: copy one line, change field name
df_extracted = (
    df_bronze

    # Extract business columns from after_data JSON
    .withColumn("user_id",
        F.get_json_object(F.col("after_data"), "$.user_id")
    )
    .withColumn("email",
        F.get_json_object(F.col("after_data"), "$.email")
    )
    .withColumn("full_name",
        F.get_json_object(F.col("after_data"), "$.full_name")
    )
    .withColumn("country",
        F.get_json_object(F.col("after_data"), "$.country")
    )
    .withColumn("subscription_tier",
        F.get_json_object(F.col("after_data"), "$.subscription_tier")
    )
    .withColumn("kyc_verified",
        F.get_json_object(F.col("after_data"), "$.kyc_verified")
        .cast("boolean")
    )
    # Convert microseconds to proper timestamp
    .withColumn("created_at",
        F.to_timestamp(
            (F.get_json_object(
                F.col("after_data"), "$.created_at"
            ).cast("long") / 1000000).cast("timestamp")
        )
    )
    .withColumn("updated_at",
        F.to_timestamp(
            (F.get_json_object(
                F.col("after_data"), "$.updated_at"
            ).cast("long") / 1000000).cast("timestamp")
        )
    )
    # Keep CDC metadata
    .withColumn("_cdc_op",       F.col("_cdc_op"))
    .withColumn("_cdc_ts",       F.col("_cdc_ts"))
    .withColumn("_ingested_at",  F.col("_ingested_at"))
)

print(f"Extracted columns : {df_extracted.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ######Transform and write to Silver

# COMMAND ----------

# =============================================================
# CELL 3 — SILVER TRANSFORMATION
#
# STEPS:
# 1. Validate business rules → is_valid flag
# 2. Mask PII email → GDPR compliance
# 3. Deduplicate → keep latest version per user
# 4. Write to Silver Delta
#
# DEDUPLICATION LOGIC:
#   Bronze has 3 rows if user updated 3 times
#   We keep only the LATEST row per user_id
#   Using Window function:
#     partition by user_id
#     order by _cdc_ts descending
#     row_number = 1 = latest version
#
# EMAIL MASKING (GDPR):
#   alice@espn.com → ***@espn.com
#   Original email stays in Bronze _raw_payload
#   Silver never stores raw PII
# =============================================================

from pyspark.sql.window import Window

# STEP 1 — Validate business rules
df_validated = (
    df_extracted

    # Validate subscription tier
    .withColumn("is_valid_tier",
        F.col("subscription_tier").isin(VALID_TIERS)
    )

    # Validate country
    .withColumn("is_valid_country",
        F.col("country").isin(VALID_COUNTRIES)
    )

    # Validate required fields
    .withColumn("is_valid",
        F.col("user_id").isNotNull()        &
        F.col("email").isNotNull()          &
        F.col("is_valid_tier")              &
        F.col("is_valid_country")
    )
)

# STEP 2 — Mask PII email for GDPR
# alice@espn.com → ***@espn.com
df_masked = (
    df_validated
    .withColumn("email_masked",
        F.concat(
            F.lit("***@"),
            F.split(F.col("email"), "@")[1]
        )
    )
    .drop("email")
    .withColumnRenamed("email_masked", "email")
)

# STEP 3 — Deduplicate to latest version per user
# Keep only most recent CDC event per user_id
window_spec = Window \
    .partitionBy("user_id") \
    .orderBy(F.col("_cdc_ts").desc())

df_deduped = (
    df_masked
    .withColumn("row_num",
        F.row_number().over(window_spec)
    )
    .filter(F.col("row_num") == 1)  # keep latest only
    .drop("row_num")
)

# STEP 4 — Add Silver metadata
df_silver = (
    df_deduped
    .withColumn("_silver_ts", F.current_timestamp())
    # Drop Bronze-only columns not needed in Silver
    .drop("after_data", "before_data",
          "_raw_payload", "_kafka_offset",
          "_kafka_partition")
    # Select final column order
    .select(
        "user_id", "email", "full_name",
        "country", "subscription_tier",
        "kyc_verified", "created_at", "updated_at",
        "is_valid_tier", "is_valid_country", "is_valid",
        "_cdc_op", "_cdc_ts", "_ingested_at", "_silver_ts"
    )
)

# Write to Silver Delta
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(SILVER_PATH)

print("✅ Silver users CDC written")

# COMMAND ----------

# =============================================================
# CELL 4 — VERIFY SILVER USERS CDC
#
# CONFIRMS:
#   Correct row count
#   PII email masked correctly
#   Timestamps converted properly
#   All rows valid
#   Deduplication worked
# =============================================================

df_silver = spark.read.format("delta").load(SILVER_PATH)

total    = df_silver.count()
valid    = df_silver.filter(F.col("is_valid")).count()
invalid  = df_silver.filter(~F.col("is_valid")).count()

print("=" * 60)
print("PIPELINE 2 — SILVER USERS CDC VERIFICATION")
print("=" * 60)
print(f"  Total rows     : {total}")
print(f"  Valid rows     : {valid}")
print(f"  Invalid rows   : {invalid}")
print()
print("  Sample data (email masking + timestamp check):")
df_silver.select(
    "user_id",
    "email",           # should show ***@domain.com
    "subscription_tier",
    "kyc_verified",
    "created_at",      # should be human readable
    "is_valid"
).show(5, truncate=False)
print()
print("  Breakdown by subscription tier:")
df_silver.groupBy("subscription_tier").count().show()
print("=" * 60)

# Alert if invalid rows found
if invalid > 0:
    print(f"⚠️  WARNING: {invalid} invalid rows found")
    df_silver.filter(~F.col("is_valid")).show()
else:
    print("✅ All rows valid — Silver users is clean")

# COMMAND ----------

# import requests

# # Get Databricks token automatically
# token   = dbutils.notebook.entry_point \
#           .getDbutils().notebook().getContext() \
#           .apiToken().get()

# # Get workspace URL automatically  
# host    = dbutils.notebook.entry_point \
#           .getDbutils().notebook().getContext() \
#           .apiUrl().get()

# # Call Llama 3.3 70B directly
# url     = f"{host}/serving-endpoints/databricks-meta-llama-3-3-70b-instruct/invocations"

# payload = {
#     "messages": [
#         {
#             "role"   : "user",
#             "content": "Say hello and confirm you are Llama 3.3 70B on Databricks"
#         }
#     ],
#     "max_tokens": 100
# }

# response = requests.post(
#     url,
#     headers = {
#         "Authorization": f"Bearer {token}",
#         "Content-Type" : "application/json"
#     },
#     json = payload
# )

# print(f"Status : {response.status_code}")
# print(f"Response: {response.json()['choices'][0]['message']['content']}")
