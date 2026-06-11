# Databricks notebook source
# MAGIC %md
# MAGIC ## Delete all the data from S3 buckets but not delete the bucket itseld

# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1779922551796.png](./image_1779922551796.png "image_1779922551796.png")

# COMMAND ----------

# Clean old data
paths = [
    "s3://ecom-poc-lakehouse/espn/bronze/game_events/",
    "s3://ecom-poc-lakehouse/espn/bronze/player_stats/",
    "s3://ecom-poc-lakehouse/checkpoints/game_events/",
    "s3://ecom-poc-lakehouse/checkpoints/player_stats/",
    "s3://ecom-poc-raw/espn/streaming/"
]

for path in paths:
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"✅ Deleted: {path}")
    except:
        print(f"⚠️  Not found: {path}")

print("✅ Clean complete")

# COMMAND ----------

# ============================================
# CLEANUP — Delete all ESPN data from S3
# Run once then delete this cell
# ============================================

paths_to_delete = [
    # Raw landing zone
    "s3://ecom-poc-raw/espn/",

    # Bronze layer
    "s3://ecom-poc-lakehouse/espn/bronze/schedules/",

    # Silver layer
    "s3://ecom-poc-lakehouse/espn/silver/schedules/",

    # Gold layer
    "s3://ecom-poc-lakehouse/espn/gold/schedules_summary/",

    # Checkpoints
    "s3://ecom-poc-lakehouse/checkpoints/schedules/",

    # Old e-commerce test data
    "s3://ecom-poc-lakehouse/test/"
]

print("Deleting old data...")
for path in paths_to_delete:
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"  ✅ Deleted: {path}")
    except Exception as e:
        print(f"  ⚠️  Not found (ok): {path}")

print()
print("✅ Cleanup complete — ready for fresh start")

# COMMAND ----------

# Run this first
paths = [
    "s3://ecom-poc-lakehouse/espn/bronze/betting_odds/",
    "s3://ecom-poc-lakehouse/checkpoints/betting_odds/"
]
for path in paths:
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"✅ Deleted: {path}")
    except:
        print(f"⚠️  Not found: {path}")
print("✅ Clean complete")
