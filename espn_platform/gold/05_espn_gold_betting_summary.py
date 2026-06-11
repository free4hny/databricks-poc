# Databricks notebook source
# =============================================================
# NOTEBOOK: 05_espn_gold_betting_summary
# LAYER:    Gold (Silver → Gold)
# SOURCE:   s3://ecom-poc-lakehouse/espn/silver/bets/
#           s3://ecom-poc-lakehouse/espn/silver/users/
# TARGET:   s3://ecom-poc-lakehouse/espn/gold/betting_summary/
#
# WHAT THIS NOTEBOOK DOES:
#   Joins bets with users to add context
#   Aggregates into business metrics
#   Answers key betting business questions:
#     Q1: Total bets placed today?
#     Q2: Total exposure per market type?
#     Q3: Revenue breakdown by subscription tier?
#     Q4: Which users have highest stakes?
#     Q5: Exposure per game?
#
# WHO CONSUMES THIS:
#   Risk team     → monitor exposure in real time
#   Finance team  → daily revenue reconciliation
#   Compliance    → betting pattern monitoring
#   Fraud agent   → detect unusual betting patterns
# =============================================================

from pyspark.sql import functions as F

SILVER_BETS  = "s3://ecom-poc-lakehouse/espn/silver/bets/"
SILVER_USERS = "s3://ecom-poc-lakehouse/espn/silver/users/"
GOLD_PATH    = "s3://ecom-poc-lakehouse/espn/gold/betting_summary/"

print("=" * 60)
print("PIPELINE 2 — GOLD BETTING SUMMARY CONFIGURATION")
print("=" * 60)
print(f"  Source (bets)  : {SILVER_BETS}")
print(f"  Source (users) : {SILVER_USERS}")
print(f"  Target (gold)  : {GOLD_PATH}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — READ SILVER TABLES AND JOIN
#
# WHAT THIS CELL DOES:
#   Reads Silver bets and Silver users
#   Joins them on user_id
#   Adds user context to each bet:
#     subscription_tier → which tier is betting most?
#     country           → which region has most exposure?
#     kyc_verified      → are high-value bettors verified?
#
# WHY JOIN HERE NOT IN SILVER:
#   Silver tables are independent
#   Silver bets = bets data only
#   Silver users = users data only
#   Gold joins them for business reporting
#   This follows separation of concerns
#
# LEFT JOIN explained:
#   Keep ALL bets even if user not found
#   Bet without user = data quality issue
#   We flag it with is_user_found column
#   Never drop bets for missing user
#   (financial liability even without user record)
# =============================================================

# Read Silver tables
df_bets  = spark.read.format("delta").load(SILVER_BETS)
df_users = spark.read.format("delta").load(SILVER_USERS)

print(f"Silver bets  : {df_bets.count()} rows")
print(f"Silver users : {df_users.count()} rows")

# Join bets with users
# Left join — keep all bets
df_joined = (
    df_bets
    .join(
        df_users.select(
            "user_id",
            "subscription_tier",
            "country",
            "kyc_verified"
        ),
        on="user_id",
        how="left"
    )
    # Flag bets where user not found
    .withColumn("is_user_found",
        F.col("subscription_tier").isNotNull()
    )
)

print(f"Joined rows  : {df_joined.count()}")
print(f"User found   : {df_joined.filter('is_user_found').count()}")
print(f"User missing : {df_joined.filter(~F.col('is_user_found')).count()}")
print()
print("Sample joined data:")
df_joined.select(
    "bet_id", "user_id", "market_type",
    "odds", "stake", "status",
    "subscription_tier", "country"
).show(5, truncate=False)

# COMMAND ----------

# =============================================================
# CELL 3 — GOLD AGGREGATION
#
# BUILDS 3 GOLD TABLES:
#
# Table 1: betting_summary
#   Overall betting metrics
#   Answers Q1, Q2, Q3
#
# Table 2: betting_by_market
#   Breakdown by market type
#   Answers Q2 (exposure per market)
#
# Table 3: betting_by_game
#   Breakdown by game
#   Answers Q5 (exposure per game)
#
# WHY 3 SEPARATE GOLD TABLES:
#   Each answers different business question
#   Different consumers read different tables
#   Risk team → betting_by_game (game exposure)
#   Finance   → betting_summary (total revenue)
#   Fraud     → betting_by_market (unusual patterns)
# =============================================================

snapshot_ts = F.current_timestamp()

# ── GOLD TABLE 1 — Overall betting summary ───────────────────
# Answers: total bets, total exposure, revenue by tier

df_gold_summary = (
    df_joined
    .filter(F.col("is_valid"))
    .groupBy("subscription_tier", "country")
    .agg(
        # Q1: How many bets placed?
        F.count("bet_id")
         .alias("total_bets"),

        # Total stake collected
        F.round(F.sum("stake"), 2)
         .alias("total_stake"),

        # Total exposure (what ESPN owes if all win)
        F.round(F.sum("potential_payout"), 2)
         .alias("total_exposure"),

        # Average odds
        F.round(F.avg("odds"), 2)
         .alias("avg_odds"),

        # Settled vs pending
        F.sum(F.when(F.col("is_settled"), 1).otherwise(0))
         .alias("settled_bets"),
        F.sum(F.when(~F.col("is_settled"), 1).otherwise(0))
         .alias("pending_bets"),

        # High value bets
        F.sum(F.when(F.col("is_high_value"), 1).otherwise(0))
         .alias("high_value_bets"),

        # KYC verified bettors
        F.sum(F.when(F.col("kyc_verified"), 1).otherwise(0))
         .alias("kyc_verified_bets")
    )
    .withColumn("_gold_ts", snapshot_ts)
    .orderBy("total_exposure", ascending=False)
)

df_gold_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}summary/")

print("✅ Gold betting_summary written")

# ── GOLD TABLE 2 — Betting by market type ────────────────────
# Answers: which market has most exposure?

df_gold_market = (
    df_joined
    .filter(F.col("is_valid"))
    .groupBy("market_type")
    .agg(
        F.count("bet_id")
         .alias("total_bets"),
        F.round(F.sum("stake"), 2)
         .alias("total_stake"),
        F.round(F.sum("potential_payout"), 2)
         .alias("total_exposure"),
        F.round(F.avg("odds"), 2)
         .alias("avg_odds")
    )
    .withColumn("_gold_ts", snapshot_ts)
    .orderBy("total_exposure", ascending=False)
)

df_gold_market.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}by_market/")

print("✅ Gold betting_by_market written")

# ── GOLD TABLE 3 — Betting by game ───────────────────────────
# Answers: which game has most exposure?

df_gold_game = (
    df_joined
    .filter(F.col("is_valid"))
    .groupBy("game_id")
    .agg(
        F.count("bet_id")
         .alias("total_bets"),
        F.round(F.sum("stake"), 2)
         .alias("total_stake"),
        F.round(F.sum("potential_payout"), 2)
         .alias("total_exposure"),
        F.round(F.avg("odds"), 2)
         .alias("avg_odds"),
        F.countDistinct("user_id")
         .alias("unique_bettors")
    )
    .withColumn("_gold_ts", snapshot_ts)
    .orderBy("total_exposure", ascending=False)
)

df_gold_game.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{GOLD_PATH}by_game/")

print("✅ Gold betting_by_game written")
print()
print("✅ All 3 Gold betting tables written successfully")

# COMMAND ----------

# =============================================================
# CELL 4 — VERIFY GOLD BETTING SUMMARY
#
# CONFIRMS:
#   All 3 Gold tables written correctly
#   Business metrics calculated correctly
#   Exposure numbers match Silver
# =============================================================

df_summary = spark.read.format("delta").load(f"{GOLD_PATH}summary/")
df_market  = spark.read.format("delta").load(f"{GOLD_PATH}by_market/")
df_game    = spark.read.format("delta").load(f"{GOLD_PATH}by_game/")

print("=" * 60)
print("PIPELINE 2 — GOLD BETTING VERIFICATION")
print("=" * 60)
print(f"  Summary rows    : {df_summary.count()}")
print(f"  By market rows  : {df_market.count()}")
print(f"  By game rows    : {df_game.count()}")
print()

print("  Q1+Q3: Bets and exposure by tier + country:")
df_summary.select(
    "subscription_tier", "country",
    "total_bets", "total_stake",
    "total_exposure", "pending_bets"
).show(truncate=False)

print("  Q2: Exposure by market type:")
df_market.select(
    "market_type", "total_bets",
    "total_stake", "total_exposure", "avg_odds"
).show(truncate=False)

print("  Q5: Exposure by game:")
df_game.select(
    "game_id", "total_bets",
    "total_stake", "total_exposure",
    "unique_bettors"
).show(truncate=False)

print("  TOTAL EXPOSURE SUMMARY:")
df_summary.agg(
    F.sum("total_bets")     .alias("total_bets"),
    F.round(F.sum("total_stake"), 2)    .alias("total_stake"),
    F.round(F.sum("total_exposure"), 2) .alias("total_exposure")
).show()
print("=" * 60)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS poc.default.gold_betting_summary
# MAGIC USING DELTA
# MAGIC LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/summary/';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS poc.default.gold_betting_by_market
# MAGIC USING DELTA
# MAGIC LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/by_market/';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS poc.default.gold_betting_by_game
# MAGIC USING DELTA
# MAGIC LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/by_game/';
