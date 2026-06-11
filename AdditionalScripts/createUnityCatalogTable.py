# Databricks notebook source
# MAGIC %md
# MAGIC #### Need to register Gold as a proper table in unity catalog, so SQL editor can query it by name instead of S3 path

# COMMAND ----------

# %sql
# drop table if exists default.gold_schedules_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS poc.default.gold_schedules_summary
# MAGIC USING DELTA
# MAGIC LOCATION 's3://ecom-poc-lakehouse/espn/gold/schedules_summary/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify
# MAGIC SELECT * FROM poc.default.gold_schedules_summary
# MAGIC ORDER BY dt, league;

# COMMAND ----------


