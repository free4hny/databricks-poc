# Databricks notebook source
# MAGIC %md
# MAGIC ##### =============================================================================
# MAGIC #### NOTEBOOK: 03_espn_gold_schedules
# MAGIC ##### LAYER:    Gold (Silver → Gold)
# MAGIC ##### PATTERN:  Batch aggregation
# MAGIC ##### SOURCE:   s3://ecom-poc-lakehouse/espn/silver/schedules/
# MAGIC ##### TARGET:   s3://ecom-poc-lakehouse/espn/gold/schedules_summary/
# MAGIC ##### SCHEDULE: Daily at 7am via Databricks Workflow (after Silver completes)
# MAGIC #####           Manual run in POC
# MAGIC ##### =============================================================================
# MAGIC #####
# MAGIC #### WHAT THIS NOTEBOOK DOES:
# MAGIC #####   1. Reads clean schedules from Silver Delta table
# MAGIC #####   2. Filters to valid rows only (is_valid = True)
# MAGIC #####   3. Aggregates into business-level summary metrics
# MAGIC #####   4. Writes to Gold Delta table for dashboard consumption
# MAGIC #####
# MAGIC #### BUSINESS QUESTIONS THIS GOLD TABLE ANSWERS:
# MAGIC #####   Q1: How many games are scheduled per league per day?
# MAGIC #####   Q2: How many unique venues are used per day?
# MAGIC #####   Q3: What time is the first and last game per league?
# MAGIC #####   Q4: How many primetime games (7pm-10pm) per league?
# MAGIC #####   Q5: What is the postponement rate per league?
# MAGIC #####   Q6: Which day of week has the most games?
# MAGIC #####
# MAGIC #### GOLD LAYER RULES:
# MAGIC #####   Rule 1: Only valid Silver rows feed Gold (filter is_valid = True)
# MAGIC #####   Rule 2: Gold is always aggregated — never row-level data
# MAGIC #####   Rule 3: Column names are business-friendly (not technical)
# MAGIC #####   Rule 4: Gold is optimized for dashboard reads (<1 second queries)
# MAGIC #####   Rule 5: Gold never re-validates data (Silver already did that)
# MAGIC #####
# MAGIC #### WHO CONSUMES THIS TABLE:
# MAGIC #####   - ESPN Ops team daily dashboard
# MAGIC #####   - Ad sales team (primetime game counts)
# MAGIC #####   - Broadcasting team (first/last game times)
# MAGIC #####   - Risk team (postponement rates)
# MAGIC #####
# MAGIC #### HOW groupBy AND agg WORK TOGETHER:
# MAGIC #####   groupBy("dt", "league") → "for each unique date + league combination"
# MAGIC #####   F.count("game_id")      → "count how many games exist"
# MAGIC #####   Together: "count games for each date + league combination"
# MAGIC ##### =============================================================================

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 1 — CONFIGURATION
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_PATH = "s3://ecom-poc-lakehouse/espn/silver/schedules/"
GOLD_PATH   = "s3://ecom-poc-lakehouse/espn/gold/schedules_summary/"

##### Primetime window — games between 7pm and 10pm local time
PRIMETIME_START = 19   ##### 7pm
PRIMETIME_END   = 22   ##### 10pm

print("=" * 60)
print("CONFIGURATION")
print("=" * 60)
print(f"  Source (silver) : {SILVER_PATH}")
print(f"  Target (gold)   : {GOLD_PATH}")
print(f"  Primetime window: {PRIMETIME_START}:00 - {PRIMETIME_END}:00")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 2 — READ SILVER
# MAGIC ##### Read clean schedules from Silver and confirm we have valid data
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

df_silver = spark.read.format("delta").load(SILVER_PATH)

total_rows = df_silver.count()
valid_rows = df_silver.filter(F.col("is_valid")).count()

print("=" * 60)
print("SILVER INPUT SUMMARY")
print("=" * 60)
print(f"  Total rows  : {total_rows}")
print(f"  Valid rows  : {valid_rows}  ← only these go to Gold")
print(f"  Invalid rows: {total_rows - valid_rows}  ← excluded from Gold")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC #### CELL 3 — GOLD AGGREGATION (Silver → Gold)
# MAGIC ##### Aggregate Silver rows into business metrics
# MAGIC #####
# MAGIC #### HOW THE AGGREGATION WORKS:
# MAGIC #####
# MAGIC #### Step 1: filter(is_valid)
# MAGIC #####   Only include rows where Silver marked is_valid = True
# MAGIC #####   Invalid rows (wrong status, wrong league etc) are excluded
# MAGIC #####
# MAGIC #### Step 2: groupBy("dt", "league", "status", "day_of_week")
# MAGIC #####   Group all rows that share the same date + league + status + day
# MAGIC #####   Example groups:
# MAGIC #####     Group A: 2026-05-27, NFL, scheduled, Wednesday → [row1, row2, row3]
# MAGIC #####     Group B: 2026-05-27, NBA, scheduled, Wednesday → [row4, row5]
# MAGIC #####     Group C: 2026-05-28, NFL, scheduled, Thursday  → [row6]
# MAGIC #####
# MAGIC #### Step 3: agg() — calculate metrics for each group
# MAGIC #####
# MAGIC #####   F.count("game_id")
# MAGIC #####     Count rows in each group = total games
# MAGIC #####     Group A has 3 rows → total_games = 3
# MAGIC #####
# MAGIC #####   F.countDistinct("venue")
# MAGIC #####     Count unique venues in each group
# MAGIC #####     If 2 games at same venue → unique_venues = 1
# MAGIC #####
# MAGIC #####   F.min("scheduled_at") / F.max("scheduled_at")
# MAGIC #####     Earliest and latest game time in each group
# MAGIC #####     Tells broadcast team first and last kickoff
# MAGIC #####
# MAGIC #####   F.sum(F.when(game_time_hour between 19-22, 1).otherwise(0))
# MAGIC #####     For each row: if game is at primetime → add 1, else add 0
# MAGIC #####     Sum them up = total primetime games in group
# MAGIC #####     Example: [1pm=0, 8pm=1, 9pm=1] → sum = 2 primetime games
# MAGIC #####
# MAGIC #####   F.sum(F.when(status == "postponed", 1).otherwise(0))
# MAGIC #####     Same logic — count postponed games in each group
# MAGIC #####
# MAGIC #### Step 4: Derived columns
# MAGIC #####   postponement_rate = postponed / total * 100
# MAGIC #####   has_primetime = primetime_games > 0
# MAGIC #####
# MAGIC #### Step 5: _gold_ts
# MAGIC #####   Timestamp of when Gold was last updated
# MAGIC #####   Dashboard shows "last updated at X" using this column
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

df_gold = (
    df_silver

    ##### STEP 1 — Only valid rows feed Gold (Silver already validated these)
    .filter(F.col("is_valid"))

    ##### STEP 2 — Group by business dimensions
    ##### Every unique combination of these 4 columns becomes one Gold row
    .groupBy(
        "dt",           ##### game date (2026-05-27)
        "league",       ##### sport league (NFL, NBA etc)
        "status",       ##### game status (scheduled, live, finished)
        "day_of_week"   ##### Monday, Tuesday etc (for day-of-week analysis)
    )

    ##### STEP 3 — Calculate metrics for each group
    .agg(

        ##### Q1: How many games per league per day?
        F.count("game_id")
         .alias("total_games"),

        ##### Q2: How many unique venues per league per day?
        F.countDistinct("venue")
         .alias("unique_venues"),

        ##### Q3: What time is the first and last game?
        F.min("scheduled_at")
         .alias("first_game_kickoff"),   ##### earliest game = first broadcast
        F.max("scheduled_at")
         .alias("last_game_kickoff"),    ##### latest game = last broadcast

        ##### Q4: How many primetime games? (7pm-10pm = highest ad revenue)
        ##### F.when checks each row: primetime? → 1 point, else → 0 points
        ##### F.sum adds all points = total primetime games
        F.sum(
            F.when(
                F.col("game_time_hour").between(PRIMETIME_START, PRIMETIME_END),
                1           ##### this game is primetime → add 1
            ).otherwise(0)  ##### this game is not primetime → add 0
        ).alias("primetime_games"),

        ##### Q5: How many games were postponed? (weather, COVID etc)
        F.sum(
            F.when(
                F.col("status") == "postponed",
                1           ##### this game is postponed → add 1
            ).otherwise(0)  ##### this game is not postponed → add 0
        ).alias("postponed_games")
    )

    ##### STEP 4 — Derive additional business metrics from aggregated values
    .withColumn("postponement_rate",
        ##### What percentage of games were postponed?
        ##### Formula: postponed / total * 100, rounded to 2 decimal places
        F.round(
            F.col("postponed_games") / F.col("total_games") * 100,
            2
        )
    )
    .withColumn("has_primetime",
        ##### Simple True/False: does this league have primetime games today?
        F.col("primetime_games") > 0
    )

    ##### STEP 5 — Add Gold processing timestamp
    .withColumn("_gold_ts", F.current_timestamp())

    ##### Order for readability in dashboard
    .orderBy("dt", "league")
)

##### Write to Gold Delta table
##### Overwrite: Gold is always rebuilt from Silver
##### Gold is a materialized view — not a source of truth
df_gold.write \
    .format("delta") \
    .mode("overwrite") \
    .save(GOLD_PATH)

print("✅ Gold aggregation complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 4 — VERIFICATION
# MAGIC ##### Display final Gold table and confirm business questions are answered
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

df_gold_verify = spark.read.format("delta").load(GOLD_PATH)

print("=" * 60)
print("GOLD LAYER VERIFICATION")
print("=" * 60)
print(f"  Total Gold rows : {df_gold_verify.count()}")
print(f"  Date range      : {df_gold_verify.agg(F.min('dt'), F.max('dt')).collect()[0]}")
print(f"  Leagues covered : {[r[0] for r in df_gold_verify.select('league').distinct().collect()]}")
print()

print("  SCHEDULES SUMMARY TABLE:")
display(df_gold_verify.orderBy("dt", "league"))

print()
print("  ANSWER TO Q1: Games per league per day")
df_gold_verify \
    .groupBy("dt", "league") \
    .agg(F.sum("total_games").alias("total_games")) \
    .orderBy("dt", "league") \
    .show()

print("  ANSWER TO Q4: Primetime games per league")
df_gold_verify \
    .groupBy("league") \
    .agg(F.sum("primetime_games").alias("total_primetime")) \
    .orderBy("total_primetime", ascending=False) \
    .show()
print("=" * 60)
