# Databricks notebook source
# MAGIC %md
# MAGIC ##### =============================================================================
# MAGIC #### NOTEBOOK: 02_espn_silver_layer
# MAGIC ##### LAYER:    Silver (Bronze → Silver)
# MAGIC ##### PATTERN:  Batch transformation
# MAGIC ##### SOURCE:   s3://ecom-poc-lakehouse/espn/bronze/schedules/
# MAGIC ##### TARGET:   s3://ecom-poc-lakehouse/espn/silver/schedules/
# MAGIC ##### SCHEDULE: Daily at 6:30am via Databricks Workflow (after Bronze completes)
# MAGIC #####           Manual run in POC
# MAGIC ##### =============================================================================
# MAGIC #####
# MAGIC #### WHAT THIS NOTEBOOK DOES:
# MAGIC #####   1. Reads raw schedules data from Bronze Delta table
# MAGIC #####   2. Removes duplicate rows by business key (game_id)
# MAGIC #####   3. Casts columns to correct data types
# MAGIC #####   4. Validates each row against business rules
# MAGIC #####   5. Enriches data with derived columns
# MAGIC #####   6. Flags rows with data quality issues
# MAGIC #####   7. Writes clean data to Silver Delta table
# MAGIC #####
# MAGIC #### SILVER LAYER RULES:
# MAGIC #####   Rule 1: No duplicates (deduplicate by game_id)
# MAGIC #####   Rule 2: Correct data types (timestamps, dates, strings)
# MAGIC #####   Rule 3: Every row has an is_valid flag
# MAGIC #####   Rule 4: Valid rows go to Silver, invalid rows stay flagged
# MAGIC #####   Rule 5: PII handling (mask sensitive columns if any)
# MAGIC #####   Rule 6: _silver_ts added to every row
# MAGIC #####
# MAGIC #### WHY SILVER IS SEPARATE FROM BRONZE:
# MAGIC #####   Bronze = raw, exactly as source delivered (never modified)
# MAGIC #####   Silver = cleaned version (can be rebuilt from Bronze anytime)
# MAGIC #####   If Silver has a bug → delete Silver, fix code, reprocess from Bronze
# MAGIC #####   Bronze is the safety net
# MAGIC #####
# MAGIC #### IS_VALID LOGIC:
# MAGIC #####   is_valid_status = status in [scheduled, live, finished, postponed]
# MAGIC #####   is_valid_league = league in [NFL, NBA, MLB, NHL, MLS, EPL]
# MAGIC #####   has_data_quality_issue = _rescued_data is not null
# MAGIC #####   is_valid = is_valid_status AND is_valid_league
# MAGIC #####              AND game_id is not null
# MAGIC #####              AND no data quality issue
# MAGIC ##### =============================================================================
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 1 — CONFIGURATION
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

BRONZE_PATH = "s3://ecom-poc-lakehouse/espn/bronze/schedules/"
SILVER_PATH = "s3://ecom-poc-lakehouse/espn/silver/schedules/"

##### Business rules — valid values for each field
##### Any value outside these lists = invalid row
VALID_STATUSES = ["scheduled", "live", "finished", "postponed"]
VALID_LEAGUES  = ["NFL", "NBA", "MLB", "NHL", "MLS", "EPL"]

print("=" * 60)
print("CONFIGURATION")
print("=" * 60)
print(f"  Source (bronze) : {BRONZE_PATH}")
print(f"  Target (silver) : {SILVER_PATH}")
print(f"  Valid statuses  : {VALID_STATUSES}")
print(f"  Valid leagues   : {VALID_LEAGUES}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 2 — READ BRONZE
# MAGIC ##### Read raw schedules from Bronze and show what we are working with
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC

# COMMAND ----------

df_bronze = spark.read.format("delta").load(BRONZE_PATH)

print("=" * 60)
print("BRONZE INPUT SUMMARY")
print("=" * 60)
print(f"  Total rows     : {df_bronze.count()}")
print(f"  Total columns  : {len(df_bronze.columns)}")
print(f"  Columns        : {df_bronze.columns}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC #### CELL 3 — SILVER TRANSFORMATION
# MAGIC ##### Apply all cleaning, validation and enrichment steps
# MAGIC #####
# MAGIC #### STEP 1: dropDuplicates(["game_id"])
# MAGIC #####   Remove rows with same game_id
# MAGIC #####   Keeps first occurrence, drops rest
# MAGIC #####   Protects against Auto Loader reprocessing same file
# MAGIC #####
# MAGIC #### STEP 2: Type casting
# MAGIC #####   scheduled_at → proper timestamp (not string)
# MAGIC #####   dt           → proper date (not string)
# MAGIC #####   Without casting: queries like "games after 7pm" would fail
# MAGIC #####
# MAGIC #### STEP 3: is_valid_status
# MAGIC #####   True  if status is in VALID_STATUSES
# MAGIC #####   False if status is anything else (e.g. "cancelled", "unknown")
# MAGIC #####
# MAGIC #### STEP 4: is_valid_league
# MAGIC #####   True  if league is in VALID_LEAGUES
# MAGIC #####   False if league is anything else (e.g. "XFL", "random text")
# MAGIC #####
# MAGIC #### STEP 5: has_data_quality_issue
# MAGIC #####   True  if Auto Loader put something in _rescued_data
# MAGIC #####   False if row was perfectly clean
# MAGIC #####
# MAGIC #### STEP 6: is_valid (master flag)
# MAGIC #####   True  only if ALL checks pass
# MAGIC #####   False if ANY check fails
# MAGIC #####   Gold layer only processes rows where is_valid = True
# MAGIC #####
# MAGIC #### STEP 7: Enrichment
# MAGIC #####   is_today       → is this game happening today?
# MAGIC #####   day_of_week    → Monday/Tuesday etc (for "Monday Night Football" analysis)
# MAGIC #####   game_time_hour → 13/19/20 etc (for primetime analysis)
# MAGIC #####
# MAGIC #### STEP 8: _silver_ts
# MAGIC #####   Timestamp of when Silver processed this row
# MAGIC #####   Useful for debugging — "when did Silver last run?"
# MAGIC #####
# MAGIC #### STEP 9: Drop Bronze metadata columns not needed in Silver
# MAGIC #####   _rescued_data and _source_file stay in Bronze for audit
# MAGIC #####   Silver keeps only business columns + validation flags
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

df_silver = (
    df_bronze

    ##### STEP 1 — Remove duplicate games (same game_id = same game)
    .dropDuplicates(["game_id"])

    ##### STEP 2 — Cast to correct data types
    .withColumn("scheduled_at", F.to_timestamp("scheduled_at"))
    .withColumn("dt",           F.to_date("dt"))

    ##### STEP 3 — Validate game status
    .withColumn("is_valid_status",
        F.col("status").isin(VALID_STATUSES)
    )

    ##### STEP 4 — Validate league name
    .withColumn("is_valid_league",
        F.col("league").isin(VALID_LEAGUES)
    )

    ##### STEP 5 — Flag rows where Auto Loader rescued bad data
    .withColumn("has_data_quality_issue",
        F.col("_rescued_data").isNotNull()
    )

    ##### STEP 6 — Master validity flag (ALL conditions must be true)
    .withColumn("is_valid",
        F.col("is_valid_status")           &  ##### status must be valid
        F.col("is_valid_league")           &  ##### league must be valid
        F.col("game_id").isNotNull()       &  ##### game must have an ID
        ~F.col("has_data_quality_issue")      ##### no rescued data issues
    )

    ##### STEP 7 — Enrich with derived business columns
    .withColumn("is_today",
        F.col("dt") == F.current_date()       ##### True if game is today
    )
    .withColumn("day_of_week",
        F.date_format("scheduled_at", "EEEE") ##### Monday, Tuesday etc
    )
    .withColumn("game_time_hour",
        F.hour("scheduled_at")                ##### 13 = 1pm, 19 = 7pm etc
    )

    ##### STEP 8 — Add Silver processing timestamp
    .withColumn("_silver_ts", F.current_timestamp())

    ##### STEP 9 — Drop Bronze-only columns not needed downstream
    .drop("_rescued_data", "_source_file")
)

##### Write to Silver Delta table (overwrite — Silver is rebuilt from Bronze each run)
df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(SILVER_PATH)

print("✅ Silver transformation complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 4 — VERIFICATION
# MAGIC ##### Confirm Silver has correct data quality
# MAGIC ##### Compare Bronze input vs Silver output
# MAGIC ##### Show breakdown of valid vs invalid rows
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

df_silver_verify = spark.read.format("delta").load(SILVER_PATH)

bronze_count  = df_bronze.count()
silver_count  = df_silver_verify.count()
valid_count   = df_silver_verify.filter(F.col("is_valid")).count()
invalid_count = df_silver_verify.filter(~F.col("is_valid")).count()
today_count   = df_silver_verify.filter(F.col("is_today")).count()

print("=" * 60)
print("SILVER LAYER VERIFICATION")
print("=" * 60)
print(f"  Bronze input rows  : {bronze_count}")
print(f"  Silver output rows : {silver_count}")
print(f"  Deduplication drop : {bronze_count - silver_count} rows removed")
print()
print(f"  Valid rows         : {valid_count}")
print(f"  Invalid rows       : {invalid_count}")
print(f"  Today's games      : {today_count}")
print(f"  Data quality       : {round(valid_count / silver_count * 100, 1)}%")
print()
print("  Breakdown by league and status:")
df_silver_verify \
    .groupBy("league", "status", "is_valid") \
    .count() \
    .orderBy("league", "status") \
    .show()
print("=" * 60)

##### Alert if invalid rows found
if invalid_count > 0:
    print(f"⚠️  WARNING: {invalid_count} invalid rows found in Silver")
    print("   These rows are flagged but not removed")
    print("   Gold layer will exclude them via is_valid filter")
    print("   Investigate using:")
    print(f"   df_silver_verify.filter(~F.col('is_valid')).display()")
else:
    print("✅ All rows are valid — Silver is clean")
