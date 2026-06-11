# Databricks notebook source
# =============================================================
# NOTEBOOK: 06_espn_silver_bets_cdc
# LAYER:    Silver (Bronze CDC → Silver)
# SOURCE:   s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/
# TARGET:   s3://ecom-poc-lakehouse/espn/silver/bets/
#
# WHAT THIS NOTEBOOK DOES:
#   1. Reads CDC Bronze records (after_data JSON)
#   2. Separates active bets from cancelled bets
#   3. Extracts individual columns from after_data
#   4. Validates each row against business rules
#   5. Deduplicates to latest version per bet
#   6. Calculates derived business metrics
#   7. Writes clean data to Silver Delta table
#
# WHY BETS SILVER IS DIFFERENT FROM USERS SILVER:
#   Bets have financial implications
#   op=d (delete) = cancelled bet
#     → stored separately in cancelled_bets
#     → not just ignored like user deletes
#   Deduplication keeps latest STATUS per bet
#     → bet goes pending → won → payout calculated
#   Derived columns added:
#     → is_settled (won/lost/void)
#     → is_high_value (stake > $500)
#     → potential_profit (payout - stake)
# =============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_PATH          = "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/"
SILVER_PATH          = "s3://ecom-poc-lakehouse/espn/silver/bets/"
SILVER_CANCELLED_PATH = "s3://ecom-poc-lakehouse/espn/silver/bets_cancelled/"

# Valid business values
VALID_STATUSES  = ["pending", "won", "lost", "void", "cashed_out"]
VALID_MARKETS   = ["moneyline", "spread", "over_under",
                   "player_props", "live_betting"]

print("=" * 60)
print("PIPELINE 2 — SILVER BETS CDC CONFIGURATION")
print("=" * 60)
print(f"  Source (bronze)    : {BRONZE_PATH}")
print(f"  Target (silver)    : {SILVER_PATH}")
print(f"  Cancelled bets     : {SILVER_CANCELLED_PATH}")
print(f"  Valid statuses     : {VALID_STATUSES}")
print(f"  Valid markets      : {VALID_MARKETS}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — READ BRONZE AND EXTRACT COLUMNS
#
# WHAT THIS CELL DOES:
#   Reads all CDC records from Bronze
#   Separates into two groups:
#     active_bets  → op=c and op=u (placed/updated bets)
#     cancelled    → op=d (deleted = cancelled bets)
#   Extracts individual columns from after_data
#   and before_data JSON
#
# WHY SEPARATE ACTIVE FROM CANCELLED:
#   Active bets → go to Silver bets table
#     used for: exposure calculation, payouts
#   Cancelled bets → go to Silver bets_cancelled
#     used for: refund processing, audit trail
#     regulatory requirement to keep separately
#
# TIMESTAMP NOTE:
#   Debezium sends timestamps as microseconds
#   placed_at: 1780609244203742 → convert to timestamp
#   Formula: microseconds / 1,000,000 = seconds
# =============================================================

df_bronze = spark.read.format("delta").load(BRONZE_PATH)

print(f"Bronze total rows : {df_bronze.count()}")
df_bronze.groupBy("_cdc_op").count().show()

# ACTIVE BETS → op=c (new) and op=u (updated)
# Extract from after_data
df_active = (
    df_bronze
    .filter(F.col("_cdc_op").isin("c", "u"))

    # Extract bet columns from after_data JSON
    .withColumn("bet_id",
        F.get_json_object(F.col("after_data"), "$.bet_id")
    )
    .withColumn("user_id",
        F.get_json_object(F.col("after_data"), "$.user_id")
    )
    .withColumn("game_id",
        F.get_json_object(F.col("after_data"), "$.game_id")
    )
    .withColumn("market_type",
        F.get_json_object(F.col("after_data"), "$.market_type")
    )
    .withColumn("odds",
        F.get_json_object(
            F.col("after_data"), "$.odds"
        ).cast("double")
    )
    .withColumn("stake",
        F.get_json_object(
            F.col("after_data"), "$.stake"
        ).cast("double")
    )
    .withColumn("potential_payout",
        F.get_json_object(
            F.col("after_data"), "$.potential_payout"
        ).cast("double")
    )
    .withColumn("status",
        F.get_json_object(F.col("after_data"), "$.status")
    )
    # Convert microseconds to timestamp
    .withColumn("placed_at",
        F.to_timestamp(
            (F.get_json_object(
                F.col("after_data"), "$.placed_at"
            ).cast("long") / 1000000).cast("timestamp")
        )
    )
    .withColumn("settled_at",
        F.to_timestamp(
            (F.get_json_object(
                F.col("after_data"), "$.settled_at"
            ).cast("long") / 1000000).cast("timestamp")
        )
    )
    .withColumn("_cdc_op",      F.col("_cdc_op"))
    .withColumn("_cdc_ts",      F.col("_cdc_ts"))
    .withColumn("_ingested_at", F.col("_ingested_at"))
)

# CANCELLED BETS → op=d
# Extract from before_data (after_data is NULL for deletes)
df_cancelled = (
    df_bronze
    .filter(F.col("_cdc_op") == "d")

    # Extract from before_data for deletes
    .withColumn("bet_id",
        F.get_json_object(F.col("before_data"), "$.bet_id")
    )
    .withColumn("user_id",
        F.get_json_object(F.col("before_data"), "$.user_id")
    )
    .withColumn("odds",
        F.get_json_object(
            F.col("before_data"), "$.odds"
        ).cast("double")
    )
    .withColumn("stake",
        F.get_json_object(
            F.col("before_data"), "$.stake"
        ).cast("double")
    )
    .withColumn("status",
        F.get_json_object(F.col("before_data"), "$.status")
    )
    .withColumn("cancelled_at",  F.col("_cdc_ts"))
    .withColumn("_ingested_at",  F.col("_ingested_at"))
)

print(f"Active bets    : {df_active.count()}")
print(f"Cancelled bets : {df_cancelled.count()}")

# COMMAND ----------

# =============================================================
# CELL 3 — SILVER TRANSFORMATION FOR BETS
#
# STEPS FOR ACTIVE BETS:
# 1. Validate business rules → is_valid flag
# 2. Deduplicate → latest version per bet_id
# 3. Add derived business columns
# 4. Write to Silver bets table
#
# STEPS FOR CANCELLED BETS:
# 1. Add cancellation metadata
# 2. Write to Silver bets_cancelled table
#
# DERIVED COLUMNS EXPLAINED:
#   is_settled     → bet has final outcome (won/lost/void)
#   is_high_value  → stake > $500 (needs extra monitoring)
#   potential_profit → what user wins above their stake
#   exposure_amount → what ESPN owes if bet wins
#                     = potential_payout (not stake)
# =============================================================

from pyspark.sql.window import Window

# ── ACTIVE BETS TRANSFORMATION ───────────────────────────────

# STEP 1 — Validate business rules
df_validated = (
    df_active
    .withColumn("is_valid_status",
        F.col("status").isin(VALID_STATUSES)
    )
    .withColumn("is_valid_market",
        F.col("market_type").isin(VALID_MARKETS)
    )
    .withColumn("is_valid_odds",
        F.col("odds") > 1.0   # odds must be > 1 to make sense
    )
    .withColumn("is_valid_stake",
        F.col("stake") > 0    # stake must be positive
    )
    .withColumn("is_valid",
        F.col("bet_id").isNotNull()    &
        F.col("user_id").isNotNull()   &
        F.col("is_valid_status")       &
        F.col("is_valid_market")       &
        F.col("is_valid_odds")         &
        F.col("is_valid_stake")
    )
)

# STEP 2 — Deduplicate to latest version per bet
# A bet goes: pending → won/lost/void
# Keep only the latest status
window_spec = Window \
    .partitionBy("bet_id") \
    .orderBy(F.col("_cdc_ts").desc())

df_deduped = (
    df_validated
    .withColumn("row_num",
        F.row_number().over(window_spec)
    )
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# STEP 3 — Add derived business columns
df_silver_bets = (
    df_deduped
    # Is bet fully settled?
    .withColumn("is_settled",
        F.col("status").isin("won", "lost", "void")
    )
    # Is this a high value bet? (needs extra fraud monitoring)
    .withColumn("is_high_value",
        F.col("stake") > 500
    )
    # How much does user profit if they win?
    .withColumn("potential_profit",
        F.round(F.col("potential_payout") - F.col("stake"), 2)
    )
    # How much is ESPN exposed to if bet wins?
    .withColumn("exposure_amount",
        F.col("potential_payout")
    )
    # Add Silver metadata
    .withColumn("_silver_ts", F.current_timestamp())
    # Drop Bronze columns not needed in Silver
    .drop("after_data", "before_data",
          "_raw_payload", "_kafka_offset",
          "_kafka_partition")
    # Final column selection
    .select(
        "bet_id", "user_id", "game_id",
        "market_type", "odds", "stake",
        "potential_payout", "potential_profit",
        "exposure_amount", "status",
        "placed_at", "settled_at",
        "is_valid_status", "is_valid_market",
        "is_valid_odds", "is_valid_stake", "is_valid",
        "is_settled", "is_high_value",
        "_cdc_op", "_cdc_ts",
        "_ingested_at", "_silver_ts"
    )
)

# Write active bets to Silver
df_silver_bets.write \
    .format("delta") \
    .mode("overwrite") \
    .save(SILVER_PATH)

print("✅ Silver bets written")

# ── CANCELLED BETS TRANSFORMATION ────────────────────────────

df_silver_cancelled = (
    df_cancelled
    .withColumn("cancellation_reason", F.lit("deleted_from_source"))
    .withColumn("_silver_ts", F.current_timestamp())
    .select(
        "bet_id", "user_id", "odds",
        "stake", "status",
        "cancelled_at", "cancellation_reason",
        "_ingested_at", "_silver_ts"
    )
)

# Write cancelled bets separately
df_silver_cancelled.write \
    .format("delta") \
    .mode("overwrite") \
    .save(SILVER_CANCELLED_PATH)

print("✅ Silver cancelled bets written")

# COMMAND ----------

# =============================================================
# CELL 4 — VERIFY SILVER BETS CDC
#
# CONFIRMS:
#   Active bets table correct
#   Cancelled bets table correct
#   Business derived columns calculated correctly
#   All validations passed
# =============================================================

df_silver      = spark.read.format("delta").load(SILVER_PATH)
df_cancelled   = spark.read.format("delta").load(SILVER_CANCELLED_PATH)

total          = df_silver.count()
valid          = df_silver.filter(F.col("is_valid")).count()
invalid        = df_silver.filter(~F.col("is_valid")).count()
settled        = df_silver.filter(F.col("is_settled")).count()
high_value     = df_silver.filter(F.col("is_high_value")).count()

print("=" * 60)
print("PIPELINE 2 — SILVER BETS CDC VERIFICATION")
print("=" * 60)
print(f"  Active bets        : {total}")
print(f"  Valid bets         : {valid}")
print(f"  Invalid bets       : {invalid}")
print(f"  Settled bets       : {settled}")
print(f"  High value bets    : {high_value}")
print(f"  Cancelled bets     : {df_cancelled.count()}")
print()
print("  Active bets sample:")
df_silver.select(
    "bet_id", "user_id", "market_type",
    "odds", "stake", "potential_payout",
    "potential_profit", "status", "is_valid"
).show(5, truncate=False)
print()
print("  Cancelled bets sample:")
df_cancelled.select(
    "bet_id", "user_id", "odds",
    "stake", "cancelled_at"
).show(5, truncate=False)
print()
print("  Total exposure (what ESPN owes if all bets win):")
df_silver.filter(
    F.col("is_valid") &
    ~F.col("is_settled")
).agg(
    F.round(F.sum("exposure_amount"), 2)
     .alias("total_exposure_usd")
).show()
print("=" * 60)

if invalid > 0:
    print(f"⚠️  WARNING: {invalid} invalid bets found")
else:
    print("✅ All active bets valid — Silver bets is clean")
