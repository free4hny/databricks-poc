# Databricks notebook source
print(f"Spark version: {spark.version}")
print(f"Python works!")

# Test S3 access
dbutils.fs.ls("s3://ecom-poc-raw/")
print("✅ S3 raw bucket accessible")

# COMMAND ----------

# Test Delta write to lakehouse bucket
df = spark.createDataFrame([
    (1, "Alice", "alice@test.com"),
    (2, "Bob",   "bob@test.com")
], ["id", "name", "email"])

df.write.format("delta").mode("overwrite").save(
    "s3://ecom-poc-lakehouse/test/customers/"
)
print("✅ Delta write successful")

# COMMAND ----------

# Read it back
df_back = spark.read.format("delta").load(
    "s3://ecom-poc-lakehouse/test/customers/"
)
display(df_back)
print("✅ Delta read successful")

# COMMAND ----------

# Register all Gold tables in new catalog
spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_schedules_summary
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/schedules_summary/'
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_betting_summary
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/summary/'
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_betting_by_market
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/by_market/'
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_betting_by_game
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/betting_summary/by_game/'
""")

print("✅ All Gold tables registered in poc.default")

# COMMAND ----------

from pyspark.sql import functions as F

tables = [
    ("poc.default.gold_schedules_summary", "schedules"),
    ("poc.default.gold_betting_summary",   "betting summary"),
    ("poc.default.gold_betting_by_market", "betting by market"),
    ("poc.default.gold_betting_by_game",   "betting by game")
]

print("=" * 50)
print("UNITY CATALOG TABLES VERIFICATION")
print("=" * 50)

for table, label in tables:
    df  = spark.read.table(table)
    cnt = df.count()
    print(f"  ✅ {label:25s} {cnt:>3} rows")

print("=" * 50)
print("✅ New account fully ready")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_live_scores
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/live_scores/'
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_player_performance
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/player_performance/'
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS poc.default.gold_game_summary
    USING DELTA
    LOCATION 's3://ecom-poc-lakehouse/espn/gold/game_summary/'
""")

print("✅ Pipeline 3 Gold tables registered")

# COMMAND ----------

from pyspark.sql import functions as F

tables = [
    # Pipeline 1
    ("poc.default.gold_schedules_summary",  "P1 schedules"),
    # Pipeline 2
    ("poc.default.gold_betting_summary",    "P2 betting"),
    ("poc.default.gold_betting_by_market",  "P2 by market"),
    ("poc.default.gold_betting_by_game",    "P2 by game"),
    # Pipeline 3
    ("poc.default.gold_live_scores",        "P3 live scores"),
    ("poc.default.gold_player_performance", "P3 players"),
    ("poc.default.gold_game_summary",       "P3 game summary"),
    # Pipeline 4
    ("poc.default.gold_live_odds",          "P4 live odds"),
    ("poc.default.gold_odds_comparison",    "P4 providers"),
]

print("=" * 55)
print("FULL PLATFORM INVENTORY")
print("=" * 55)
total = 0
for table, label in tables:
    df  = spark.read.table(table)
    cnt = df.count()
    total += cnt
    print(f"  ✅ {label:25s} {cnt:>4} rows")
print("=" * 55)
print(f"  {'TOTAL':25s} {total:>4} rows")
print("=" * 55)
