# Databricks notebook source
# MAGIC %md
# MAGIC ##### =============================================================================
# MAGIC #### NOTEBOOK: 03_ingestion_schedules_batch
# MAGIC ##### LAYER:    Bronze (Raw → Bronze)
# MAGIC ##### PATTERN:  Auto Loader (Batch file ingestion)
# MAGIC ##### SOURCE:   Stats provider API dumps JSON files to S3 daily
# MAGIC ##### TARGET:   s3://ecom-poc-lakehouse/espn/bronze/schedules/
# MAGIC ##### SCHEDULE: Daily at 6am via Databricks Workflow (production)
# MAGIC #####           Manual run in POC
# MAGIC ##### =============================================================================
# MAGIC #####
# MAGIC #### WHAT THIS NOTEBOOK DOES:
# MAGIC #####   1. Watches s3://ecom-poc-raw/espn/batch/schedules/ for new files
# MAGIC #####   2. When new file arrives, Auto Loader reads it automatically
# MAGIC #####   3. Adds metadata columns (_ingested_at, _source_file, _ingestion_dt)
# MAGIC #####   4. Writes raw data as-is to Bronze Delta table
# MAGIC #####   5. Verifies row counts after ingestion
# MAGIC #####
# MAGIC #### WHY AUTO LOADER:
# MAGIC #####   - Detects new files via S3 event notifications (not polling)
# MAGIC #####   - Exactly-once processing via checkpointing
# MAGIC #####   - Handles schema evolution automatically
# MAGIC #####   - Adds _rescued_data for any schema mismatches
# MAGIC #####   - Scales to billions of files without performance degradation
# MAGIC #####
# MAGIC #### NOTE ON SERVERLESS:
# MAGIC #####   trigger(availableNow=True) does not self-terminate on Serverless.
# MAGIC #####   We use a 60-second timeout workaround.
# MAGIC #####   In production: run as Databricks Job on job cluster.
# MAGIC ##### =============================================================================
# MAGIC  

# COMMAND ----------

# MAGIC %md
# MAGIC  
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC ##### CELL 1 — CONFIGURATION
# MAGIC ##### Define all paths in one place so nothing is hardcoded below
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

from pyspark.sql import functions as F
import time
 
#### S3 paths
RAW_PATH    = "s3://ecom-poc-raw/espn/batch/schedules/"
BRONZE_PATH = "s3://ecom-poc-lakehouse/espn/bronze/schedules/"
CHECKPOINT  = "s3://ecom-poc-lakehouse/checkpoints/schedules/"
 
print("=" * 60)
print("CONFIGURATION")
print("=" * 60)
print(f"  Source (raw)   : {RAW_PATH}")
print(f"  Target (bronze): {BRONZE_PATH}")
print(f"  Checkpoint     : {CHECKPOINT}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC #### CELL 2 — GENERATE SAMPLE BATCH FILE
# MAGIC ##### Simulates the daily JSON file that a stats provider API drops into S3
# MAGIC ##### In production this step does not exist — the provider writes directly to S3
# MAGIC ##### We generate fake data here because we don't have a real stats provider
# MAGIC ##### ----------------------------------------------------------------------------

# COMMAND ----------

import uuid
import random
from datetime import datetime, date, timedelta
from faker import Faker
 
fake = Faker()
random.seed(99)
 
def random_game_time(date_str):
    """
    Generate a realistic ESPN game start time.
    Games typically start at 1pm, 4pm, 7pm, 8pm, or 9pm.
    Returns ISO format datetime string.
    """
    game_hours  = [13, 16, 19, 20, 21]   # typical ESPN broadcast slots
    game_minute = random.choice([0, 30])  # games start on hour or half hour
    hour        = random.choice(game_hours)
    return f"{date_str}T{hour:02d}:{game_minute:02d}:00"
 
def generate_schedule_file(target_date, num_games, seed):
    """
    Generate a list of game schedule records for a given date.
    Each record represents one game scheduled by a league.
    
    Args:
        target_date : date string (YYYY-MM-DD) for the schedule
        num_games   : how many games to generate
        seed        : random seed for reproducibility
    
    Returns:
        list of dicts, each representing one scheduled game
    """
    random.seed(seed)
    Faker.seed(seed)
 
    leagues = ["NFL", "NBA", "MLB", "NHL"]
    statuses = ["scheduled", "scheduled", "scheduled", "postponed"]
    # weighted toward scheduled — most games are not postponed
 
    schedules = []
    for _ in range(num_games):
        schedules.append({
            "game_id":      str(uuid.uuid4()),          # unique game identifier
            "league":       random.choice(leagues),     # which sport
            "home_team":    fake.city() + " " + random.choice(
                            ["Eagles","Lions","Bears","Hawks","Bulls"]),
            "away_team":    fake.city() + " " + random.choice(
                            ["Wolves","Tigers","Knights","Giants","Kings"]),
            "venue":        fake.last_name() + " Stadium",
            "scheduled_at": random_game_time(target_date),  # realistic game time
            "status":       random.choice(statuses)     # mostly scheduled
        })
    return schedules
 
# Generate day 1 file (today)
today      = date.today().isoformat()
schedules1 = generate_schedule_file(today, num_games=20, seed=99)
 
# Write day 1 file to S3 raw bucket partitioned by date
path_day1 = f"{RAW_PATH}dt={today}/"
df_day1   = spark.createDataFrame(schedules1)
df_day1.coalesce(1).write.mode("overwrite").json(path_day1)
 
# Generate day 2 file (tomorrow)
tomorrow   = (date.today() + timedelta(days=1)).isoformat()
schedules2 = generate_schedule_file(tomorrow, num_games=15, seed=123)
 
# Write day 2 file to S3 raw bucket
path_day2 = f"{RAW_PATH}dt={tomorrow}/"
df_day2   = spark.createDataFrame(schedules2)
df_day2.coalesce(1).write.mode("overwrite").json(path_day2)
 
print("=" * 60)
print("SAMPLE FILES UPLOADED TO S3 RAW BUCKET")
print("=" * 60)
print(f"  Day 1 ({today})    : {len(schedules1)} games → {path_day1}")
print(f"  Day 2 ({tomorrow}) : {len(schedules2)} games → {path_day2}")
print(f"  Total              : {len(schedules1) + len(schedules2)} games")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### -----------------------------------------------------------------------------
# MAGIC #### CELL 3 — AUTO LOADER INGESTION (Raw → Bronze)
# MAGIC ##### Reads new JSON files from S3 raw bucket and writes to Bronze Delta table
# MAGIC #####
# MAGIC #### Key Auto Loader options explained:
# MAGIC #####   cloudFiles.format       → file format (json, csv, parquet)
# MAGIC #####   cloudFiles.inferColumnTypes → auto-detect int vs string vs timestamp
# MAGIC #####   cloudFiles.schemaLocation   → where Auto Loader saves inferred schema
# MAGIC #####
# MAGIC #### Key metadata columns added:
# MAGIC #####   _ingested_at  → exact timestamp Databricks processed this row
# MAGIC #####   _source_file  → full S3 path of the file this row came from
# MAGIC #####   _ingestion_dt → date of ingestion (for partitioning)
# MAGIC #####   _rescued_data → any columns that didn't match schema (Auto Loader adds this)
# MAGIC #####
# MAGIC #### Checkpoint explained:
# MAGIC #####   Auto Loader saves a record of every processed file in the checkpoint.
# MAGIC #####   If the same file arrives again → Auto Loader skips it (exactly-once).
# MAGIC #####   If checkpoint is deleted → Auto Loader reprocesses all files from scratch.
# MAGIC ##### -----------------------------------------------------------------------------

# COMMAND ----------

# Read new files from raw bucket using Auto Loader (streaming read)
df_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")      # auto-detect data types
    .option("cloudFiles.schemaLocation", CHECKPOINT + "schema/")  # save schema here
    .load(RAW_PATH)
)
 
# Add metadata columns so we know when and where each row came from
df_stream = (
    df_stream
    .withColumn("_ingested_at",  F.current_timestamp())       # when Databricks read it
    .withColumn("_source_file",  F.col("_metadata.file_path")) # which S3 file (Unity Catalog compatible)
    .withColumn("_ingestion_dt", F.current_date())            # date of ingestion
)
 
# Write stream to Bronze Delta table (append mode — never overwrite Bronze)
query = (
    df_stream.writeStream
    .format("delta")
    .outputMode("append")                              # always append, never overwrite
    .option("checkpointLocation", CHECKPOINT)          # track processed files here
    .option("mergeSchema", "true")                     # handle new columns gracefully
    .trigger(availableNow=True)                        # process all pending files then stop
    .start(BRONZE_PATH)
)
 
# Serverless workaround: availableNow=True doesn't self-terminate on Serverless
# Wait up to 60 seconds, stop when no new data is being processed
timeout_seconds = 60
start_time      = time.time()
 
while query.isActive:
    elapsed = time.time() - start_time
    if elapsed > timeout_seconds:
        query.stop()
        print("⏱️  Timeout reached — stream stopped")
        break
    time.sleep(5)
    progress = query.lastProgress
    if progress and progress.get("numInputRows", 0) == 0:
        query.stop()
        break
 
print("✅ Auto Loader ingestion complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ###### -----------------------------------------------------------------------------
# MAGIC ##### CELL 4 — VERIFICATION
# MAGIC ###### Confirm data landed correctly in Bronze Delta table
# MAGIC ###### Check row counts by date partition and source file
# MAGIC ###### This is our data reconciliation check
# MAGIC ###### -----------------------------------------------------------------------------

# COMMAND ----------

df_bronze = spark.read.format("delta").load(BRONZE_PATH)
 
total_rows = df_bronze.count()
 
print("=" * 60)
print("BRONZE LAYER VERIFICATION")
print("=" * 60)
print(f"  Total rows     : {total_rows}")
print(f"  Total columns  : {len(df_bronze.columns)}")
print()
print("  Rows by source date (dt partition):")
df_bronze.groupBy("dt").count().orderBy("dt").show()
 
print("  Rows by source file:")
df_bronze.groupBy("_source_file").count().show(truncate=False)
 
print("  Rescued data check (should be 0 for clean files):")
rescued = df_bronze.filter(F.col("_rescued_data").isNotNull()).count()
print(f"  Rescued rows   : {rescued}")
print(f"  Clean rows     : {total_rows - rescued}")
print(f"  Data quality   : {round((total_rows - rescued) / total_rows * 100, 1)}%")
print("=" * 60)
