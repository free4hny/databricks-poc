# Databricks notebook source
# Check what langchain versions are pre-installed
import subprocess
result = subprocess.run(
    ["pip", "list"],
    capture_output=True,
    text=True
)

# Filter relevant packages
for line in result.stdout.split("\n"):
    if any(pkg in line.lower() for pkg in [
        "langchain", "mlflow", "databricks",
        "langgraph", "openai"
    ]):
        print(line)

# COMMAND ----------

# =============================================================
# CELL 0 — VERIFY ENVIRONMENT
# All packages pre-installed on Databricks Serverless
# No pip install needed
# =============================================================

import langchain
import mlflow
import langgraph
from databricks_langchain import ChatDatabricks

print("=" * 50)
print("ENVIRONMENT VERIFIED")
print("=" * 50)
print(f"  langchain          : {langchain.__version__}")
print(f"  mlflow             : {mlflow.__version__}")
print(f"  langgraph          : {langgraph.__version__}")
print("=" * 50)
print("✅ All packages ready — no install needed")

# COMMAND ----------

# dbutils.library.restartPython()

# COMMAND ----------

# =============================================================
# CELL 1 — CONFIGURATION
# Uses databricks-openai which is pre-installed
# and conflict-free on Databricks Serverless
# =============================================================

import mlflow
import json
import requests
from datetime import datetime, timezone
from pyspark.sql import functions as F

# Get Databricks credentials automatically
TOKEN = dbutils.notebook.entry_point \
        .getDbutils().notebook().getContext() \
        .apiToken().get()

HOST  = dbutils.notebook.entry_point \
        .getDbutils().notebook().getContext() \
        .apiUrl().get()

# Use Llama 3.3 via Databricks OpenAI-compatible endpoint
# databricks-openai wraps Databricks LLMs in OpenAI format
# No external API key needed — uses Databricks token
LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
LLM_URL      = f"{HOST}/serving-endpoints/{LLM_ENDPOINT}/invocations"

# Tables to monitor
TABLES = {
    "bronze_schedules": {
        "path"           : "s3://ecom-poc-lakehouse/espn/bronze/schedules/",
        "layer"          : "bronze",
        "pipeline"       : "Pipeline 1 — Batch Schedules",
        "key_column"     : "game_id",
        "freshness_hours": 200,
        "min_rows"       : 10
    },
    "silver_schedules": {
        "path"           : "s3://ecom-poc-lakehouse/espn/silver/schedules/",
        "layer"          : "silver",
        "pipeline"       : "Pipeline 1 — Batch Schedules",
        "key_column"     : "game_id",
        "freshness_hours": 200,
        "min_rows"       : 10
    },
    "bronze_users_cdc": {
        "path"           : "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/",
        "layer"          : "bronze",
        "pipeline"       : "Pipeline 2 — CDC Users",
        "key_column"     : "after_data",
        "freshness_hours": 24,
        "min_rows"       : 1
    },
    "bronze_bets_cdc": {
        "path"           : "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/",
        "layer"          : "bronze",
        "pipeline"       : "Pipeline 2 — CDC Bets",
        "key_column"     : "after_data",
        "freshness_hours": 24,
        "min_rows"       : 1
    },
    "silver_users": {
        "path"           : "s3://ecom-poc-lakehouse/espn/silver/users/",
        "layer"          : "silver",
        "pipeline"       : "Pipeline 2 — CDC Users",
        "key_column"     : "user_id",
        "freshness_hours": 24,
        "min_rows"       : 1
    },
    "silver_bets": {
        "path"           : "s3://ecom-poc-lakehouse/espn/silver/bets/",
        "layer"          : "silver",
        "pipeline"       : "Pipeline 2 — CDC Bets",
        "key_column"     : "bet_id",
        "freshness_hours": 24,
        "min_rows"       : 1
    }
}

# Enable MLflow tracing
mlflow.set_experiment("/agent_data_quality")
mlflow.langchain.autolog()

print("=" * 60)
print("AGENT 1 — DATA QUALITY MONITOR")
print("=" * 60)
print(f"  LLM          : {LLM_ENDPOINT}")
print(f"  Tables       : {len(TABLES)}")
print(f"  MLflow       : enabled")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — DEFINE AGENT TOOLS
#
# WHAT ARE TOOLS:
#   Tools are functions the agent can call
#   Agent decides WHICH tool to call and WHEN
#   Each tool does one specific job
#
# OUR 3 TOOLS:
#   Tool 1: check_table_health
#     → reads a Delta table
#     → returns row count, null rate, freshness
#
#   Tool 2: detect_anomalies
#     → compares metrics against thresholds
#     → returns list of issues found
#
#   Tool 3: get_pipeline_summary
#     → summarizes all pipelines status
#     → returns overall health score
#
# HOW AGENT USES TOOLS:
#   Agent reads task:
#     "Check all ESPN data pipelines"
#   Agent thinks:
#     "I should check each table first"
#   Agent calls: check_table_health("bronze_schedules")
#   Gets result → decides next step
#   Calls: detect_anomalies("bronze_schedules", metrics)
#   Gets result → calls next tool
#   Finally generates report
# =============================================================

def call_llm(messages):
    """
    Call Llama 3.3 70B on Databricks.
    Uses Databricks token — no external API needed.
    MLflow traces this call automatically.
    """
    response = requests.post(
        LLM_URL,
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type" : "application/json"
        },
        json={
            "messages"  : messages,
            "max_tokens": 500,
            "temperature": 0.2
        }
    )
    return response.json()["choices"][0]["message"]["content"]

def check_table_health(table_name):
    """
    Tool 1: Read a Delta table and collect metrics.
    Returns dict with row_count, null_rate, freshness_hrs.
    """
    config  = TABLES.get(table_name)
    if not config:
        return {"error": f"Table {table_name} not in config"}

    try:
        df = spark.read.format("delta").load(config["path"])

        # Row count
        row_count = df.count()

        # Null rate on key column
        null_count = df.filter(
            F.col(config["key_column"]).isNull()
        ).count() if config["key_column"] in df.columns else 0

        null_rate = round(
            null_count / row_count * 100, 2
        ) if row_count > 0 else 0.0

        # Freshness
        freshness_hrs = None
        ts_col = "_ingested_at" if "_ingested_at" in df.columns \
                 else "_silver_ts" if "_silver_ts" in df.columns \
                 else None

        if ts_col:
            last_ts = df.agg(
                F.max(ts_col)
            ).collect()[0][0]
            if last_ts:
                now = datetime.now(timezone.utc)
                diff = now - last_ts.replace(tzinfo=timezone.utc)
                freshness_hrs = round(diff.total_seconds() / 3600, 1)

        return {
            "table"        : table_name,
            "pipeline"     : config["pipeline"],
            "layer"        : config["layer"],
            "row_count"    : row_count,
            "null_rate"    : null_rate,
            "freshness_hrs": freshness_hrs,
            "min_rows"     : config["min_rows"],
            "max_freshness": config["freshness_hours"],
            "status"       : "readable"
        }

    except Exception as e:
        return {
            "table" : table_name,
            "status": "error",
            "error" : str(e)[:200]
        }

def detect_table_anomalies(metrics):
    """
    Tool 2: Check metrics against thresholds.
    Returns list of anomalies found.
    """
    anomalies = []
    table     = metrics.get("table", "unknown")
    pipeline  = metrics.get("pipeline", "unknown")

    if metrics.get("status") == "error":
        anomalies.append({
            "severity": "CRITICAL",
            "rule"    : "TABLE_ERROR",
            "table"   : table,
            "pipeline": pipeline,
            "message" : f"Cannot read {table}: {metrics.get('error')}"
        })
        return anomalies

    # Check row count
    if metrics["row_count"] < metrics["min_rows"]:
        anomalies.append({
            "severity": "CRITICAL",
            "rule"    : "LOW_ROW_COUNT",
            "table"   : table,
            "pipeline": pipeline,
            "message" : f"{table} has {metrics['row_count']} rows "
                       f"(min: {metrics['min_rows']})"
        })

    # Check freshness
    if metrics["freshness_hrs"] and \
       metrics["freshness_hrs"] > metrics["max_freshness"]:
        sev = "CRITICAL" if metrics["freshness_hrs"] > \
              metrics["max_freshness"] * 2 else "WARNING"
        anomalies.append({
            "severity": sev,
            "rule"    : "STALE_DATA",
            "table"   : table,
            "pipeline": pipeline,
            "message" : f"{table} not updated for "
                       f"{metrics['freshness_hrs']}hrs "
                       f"(max: {metrics['max_freshness']}hrs)"
        })

    # Check null rate (exception for bets deletes)
    threshold = 60.0 if "bets_cdc" in table else 10.0
    if metrics["null_rate"] > threshold:
        anomalies.append({
            "severity": "WARNING",
            "rule"    : "HIGH_NULL_RATE",
            "table"   : table,
            "pipeline": pipeline,
            "message" : f"{table} has {metrics['null_rate']}% nulls "
                       f"(threshold: {threshold}%)"
        })

    return anomalies

print("✅ Agent tools defined")
print("   Tool 1: check_table_health(table_name)")
print("   Tool 2: detect_table_anomalies(metrics)")
print("   Tool 3: call_llm(messages) — Llama 3.3 70B")

# COMMAND ----------

# =============================================================
# CELL 3 — AI AGENT EXECUTION
#
# THIS IS WHERE AI AGENT COMES ALIVE
#
# HOW IT WORKS:
#   1. Agent receives task in plain English
#   2. Agent decides which tool to call first
#   3. Agent calls tool → gets result
#   4. Agent decides next tool based on result
#   5. Repeats until all tables checked
#   6. Agent generates final plain English report
#
# AGENT LOOP:
#   think → act → observe → think → act → observe...
#
# MLflow traces every step automatically:
#   → which tool was called
#   → what input was given
#   → what result came back
#   → what LLM decided next
#   All visible in Experiments UI
# =============================================================

def run_data_quality_agent():
    """
    Main agent loop.
    Agent checks all tables and generates report.
    """

    with mlflow.start_run(run_name="data_quality_check"):

        # Log when agent started
        mlflow.log_param("tables_monitored", len(TABLES))
        mlflow.log_param("llm_endpoint",     LLM_ENDPOINT)
        mlflow.log_param("run_time",
            datetime.now().strftime("%Y-%m-%d %H:%M UTC")
        )

        # STEP 1 — Agent collects metrics from all tables
        # This is the "act" phase
        print("🤖 Agent starting data quality check...")
        print()

        all_metrics   = {}
        all_anomalies = []

        for table_name in TABLES.keys():
            print(f"   → Checking {table_name}...")

            # Agent calls Tool 1
            metrics = check_table_health(table_name)
            all_metrics[table_name] = metrics

            # Agent calls Tool 2
            anomalies = detect_table_anomalies(metrics)
            all_anomalies.extend(anomalies)

            # Log metrics to MLflow
            mlflow.log_metric(
                f"{table_name}_row_count",
                metrics.get("row_count", 0)
            )
            mlflow.log_metric(
                f"{table_name}_null_rate",
                metrics.get("null_rate", 0)
            )
            if metrics.get("freshness_hrs"):
                mlflow.log_metric(
                    f"{table_name}_freshness_hrs",
                    metrics.get("freshness_hrs", 0)
                )

        # Log anomaly counts
        critical = [a for a in all_anomalies
                    if a["severity"] == "CRITICAL"]
        warnings = [a for a in all_anomalies
                    if a["severity"] == "WARNING"]

        mlflow.log_metric("total_anomalies", len(all_anomalies))
        mlflow.log_metric("critical_count",  len(critical))
        mlflow.log_metric("warning_count",   len(warnings))

        print()
        print(f"   ✅ Metrics collected from {len(all_metrics)} tables")
        print(f"   🔴 Critical: {len(critical)}")
        print(f"   🟡 Warning : {len(warnings)}")
        print()

        # STEP 2 — Agent calls LLM to generate report
        # This is the "think" phase — LLM analyzes results

        # Build context for LLM
        metrics_text = "\n".join([
            f"Table: {name} | "
            f"Rows: {m.get('row_count', 0)} | "
            f"Nulls: {m.get('null_rate', 0)}% | "
            f"Fresh: {m.get('freshness_hrs', 'unknown')}hrs | "
            f"Pipeline: {m.get('pipeline', 'unknown')}"
            for name, m in all_metrics.items()
        ])

        anomalies_text = "\n".join([
            f"[{a['severity']}] {a['rule']}: {a['message']}"
            for a in all_anomalies
        ]) if all_anomalies else "No anomalies detected"

        # Agent sends context to Llama 3.3
        messages = [
            {
                "role"   : "system",
                "content": (
                    "You are a senior data engineer at ESPN. "
                    "You monitor data pipelines and write clear "
                    "actionable reports for the on-call team. "
                    "Be concise. Use plain English. "
                    "Focus on business impact and fix steps. "
                    "Known: bronze_bets_cdc has 50% nulls because "
                    "deleted bets have no after_data — this is normal."
                )
            },
            {
                "role"   : "user",
                "content": f"""
ESPN Data Pipeline Check — {datetime.now().strftime('%Y-%m-%d %H:%M UTC')}

TABLE METRICS:
{metrics_text}

ANOMALIES DETECTED:
{anomalies_text}

Write a data quality report with:
1. Overall health status (Healthy/Warning/Critical)
2. Summary of what you found (2-3 sentences)
3. For each anomaly: what caused it, business impact, exact fix
4. What the on-call engineer should do right now
                """
            }
        ]

        print("🤖 Agent calling Llama 3.3 to generate report...")
        llm_report = call_llm(messages)

        # Log LLM report to MLflow
        mlflow.log_text(llm_report, "agent_report.txt")
        mlflow.log_text(anomalies_text, "anomalies.txt")
        mlflow.log_text(metrics_text, "metrics.txt")

        # STEP 3 — Format final output
        now = datetime.now().strftime("%Y-%m-%d %H:%M UTC")

        final_report = f"""
{"=" * 60}
ESPN DATA QUALITY AGENT REPORT
Generated : {now}
Agent     : Llama 3.3 70B on Databricks
Traced by : MLflow Experiment /agent_data_quality
{"=" * 60}

RAW METRICS:
{"-" * 40}
{metrics_text}

ANOMALIES:
{"-" * 40}
{anomalies_text}

AI ANALYSIS (Llama 3.3 70B):
{"-" * 40}
{llm_report}

{"=" * 60}
        """

        print(final_report)

        # Log final status
        overall_status = "CRITICAL" if critical else \
                         "WARNING"  if warnings else "HEALTHY"
        mlflow.log_param("overall_status", overall_status)

        return {
            "status"      : overall_status,
            "anomalies"   : all_anomalies,
            "metrics"     : all_metrics,
            "report"      : llm_report
        }

# RUN THE AGENT
result = run_data_quality_agent()
print(f"✅ Agent complete — Status: {result['status']}")

# COMMAND ----------

# =============================================================
# CELL 4 — SIMULATE ANOMALY AND TEST AGENT RESPONSE
#
# Temporarily lowers freshness threshold
# so agent detects schedules as stale
# Tests full agent loop with real anomaly
# =============================================================

# Simulate stale data by lowering threshold
TABLES["bronze_schedules"]["freshness_hours"] = 10
TABLES["silver_schedules"]["freshness_hours"] = 10

print("🧪 Simulating stale data anomaly...")
print("   Lowered bronze_schedules threshold to 10 hours")
print("   Current freshness: 195.9 hours")
print("   Expected result: CRITICAL alert")
print()

# Run agent with simulated anomaly
result = run_data_quality_agent()

# Reset thresholds after test
TABLES["bronze_schedules"]["freshness_hours"] = 200
TABLES["silver_schedules"]["freshness_hours"] = 200

print()
print(f"✅ Simulation complete — Status: {result['status']}")
