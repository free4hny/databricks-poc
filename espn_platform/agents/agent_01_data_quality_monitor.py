# Databricks notebook source
# =============================================================
# NOTEBOOK: agent_01_data_quality_monitor
# TYPE:     AI Agent
# PURPOSE:  Automatically detect data quality issues
#           across all Bronze and Silver tables
#           before they affect dashboards or payouts
#
# HOW IT WORKS:
#   1. Collects metrics from all tables
#      (row counts, null rates, freshness)
#   2. Compares against expected baselines
#   3. Flags anomalies using statistical rules
#   4. Calls Anthropic Claude API to generate
#      plain English explanation + fix recommendation
#   5. Outputs structured alert report
#
# RUNS:
#   Every hour as Databricks Workflow job
#   Manual run for testing
#
# ALERT TRIGGERS:
#   → Row count dropped > 20% vs baseline
#   → Null rate increased > 10%
#   → Table not updated in expected window
#   → New unexpected columns detected
# =============================================================

# Anthropic API key for Claude
# Used to generate plain English alerts
# OpenAI API key
OPENAI_API_KEY = "*******"

# Model to use
# gpt-4o-mini → cheap, fast, good enough for alerts
# gpt-4o      → more capable but 10x more expensive
OPENAI_MODEL   = "gpt-4o-mini"

# All tables to monitor
TABLES = {
    "bronze_schedules": {
        "path"            : "s3://ecom-poc-lakehouse/espn/bronze/schedules/",
        "layer"           : "bronze",
        "pipeline"        : "Pipeline 1 — Batch Schedules",
        "key_column"      : "game_id",
        "freshness_hours" : 200,     # POC: runs manually
        "min_rows"        : 10
    },
    "silver_schedules": {
        "path"            : "s3://ecom-poc-lakehouse/espn/silver/schedules/",
        "layer"           : "silver",
        "pipeline"        : "Pipeline 1 — Batch Schedules",
        "key_column"      : "game_id",
        "freshness_hours" : 200,     # POC: runs manually
        "min_rows"        : 10
    },
    "bronze_users_cdc": {
        "path"            : "s3://ecom-poc-lakehouse/espn/bronze/users_cdc/",
        "layer"           : "bronze",
        "pipeline"        : "Pipeline 2 — CDC Users",
        "key_column"      : "after_data",
        "freshness_hours" : 24,      # POC: manual runs
        "min_rows"        : 1
    },
    "bronze_bets_cdc": {
        "path"            : "s3://ecom-poc-lakehouse/espn/bronze/bets_cdc/",
        "layer"           : "bronze",
        "pipeline"        : "Pipeline 2 — CDC Bets",
        "key_column"      : "after_data",
        "freshness_hours" : 24,      # POC: manual runs
        "min_rows"        : 1
    },
    "silver_users": {
        "path"            : "s3://ecom-poc-lakehouse/espn/silver/users/",
        "layer"           : "silver",
        "pipeline"        : "Pipeline 2 — CDC Users",
        "key_column"      : "user_id",
        "freshness_hours" : 24,      # POC: manual runs
        "min_rows"        : 1
    },
    "silver_bets": {
        "path"            : "s3://ecom-poc-lakehouse/espn/silver/bets/",
        "layer"           : "silver",
        "pipeline"        : "Pipeline 2 — CDC Bets",
        "key_column"      : "bet_id",
        "freshness_hours" : 24,      # POC: manual runs
        "min_rows"        : 1
    }
}

print("=" * 60)
print("AGENT 1 — DATA QUALITY MONITOR")
print("=" * 60)
print(f"  Tables monitored : {len(TABLES)}")
for name, config in TABLES.items():
    print(f"  {name:30s} → {config['layer']}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — COLLECT METRICS FROM ALL TABLES
#
# WHAT THIS CELL DOES:
#   Reads every monitored table
#   Collects key metrics per table:
#     → row count
#     → null rate on key column
#     → last updated timestamp
#     → hours since last update (freshness)
#   Stores results in metrics dictionary
#   Does NOT alert yet — just collects facts
#
# WHY COLLECT FIRST THEN ALERT:
#   Clean separation of concerns
#   Cell 2 = data collection (no decisions)
#   Cell 3 = anomaly detection (decisions)
#   Cell 4 = alert generation (communication)
#   Easier to debug each step independently
# =============================================================

from datetime import datetime, timezone
from pyspark.sql import functions as F

def collect_table_metrics(table_name, config):
    """
    Collect key quality metrics for one Delta table.

    Returns dict with:
      exists        → can we read the table?
      row_count     → total rows
      null_rate     → % of nulls in key column
      last_updated  → most recent _ingested_at
      freshness_hrs → hours since last update
      columns       → list of column names
      error         → error message if table unreadable
    """
    metrics = {
        "table_name"   : table_name,
        "pipeline"     : config["pipeline"],
        "layer"        : config["layer"],
        "path"         : config["path"],
        "exists"       : False,
        "row_count"    : 0,
        "null_rate"    : 0.0,
        "last_updated" : None,
        "freshness_hrs": None,
        "columns"      : [],
        "error"        : None
    }

    try:
        # Try reading the table
        df = spark.read.format("delta").load(config["path"])
        metrics["exists"]  = True
        metrics["columns"] = df.columns

        # Row count
        metrics["row_count"] = df.count()

        # Null rate on key column
        if config["key_column"] in df.columns:
            null_count = df.filter(
                F.col(config["key_column"]).isNull()
            ).count()
            metrics["null_rate"] = round(
                null_count / metrics["row_count"] * 100, 2
            ) if metrics["row_count"] > 0 else 0.0

        # Freshness — when was table last updated?
        if "_ingested_at" in df.columns:
            last_ts = df.agg(
                F.max("_ingested_at").alias("last_updated")
            ).collect()[0]["last_updated"]

            if last_ts:
                metrics["last_updated"] = str(last_ts)
                now = datetime.now(timezone.utc)
                last_ts_utc = last_ts.replace(
                    tzinfo=timezone.utc
                )
                diff = now - last_ts_utc
                metrics["freshness_hrs"] = round(
                    diff.total_seconds() / 3600, 1
                )

        elif "_silver_ts" in df.columns:
            last_ts = df.agg(
                F.max("_silver_ts").alias("last_updated")
            ).collect()[0]["last_updated"]
            if last_ts:
                metrics["last_updated"] = str(last_ts)
                now = datetime.now(timezone.utc)
                last_ts_utc = last_ts.replace(
                    tzinfo=timezone.utc
                )
                diff = now - last_ts_utc
                metrics["freshness_hrs"] = round(
                    diff.total_seconds() / 3600, 1
                )

    except Exception as e:
        metrics["error"] = str(e)[:200]

    return metrics

# Collect metrics for all tables
print("Collecting metrics from all tables...")
print()

all_metrics = {}
for table_name, config in TABLES.items():
    metrics = collect_table_metrics(table_name, config)
    all_metrics[table_name] = metrics
    status = "✅" if metrics["exists"] else "❌"
    print(f"  {status} {table_name:30s} "
          f"rows={metrics['row_count']:>5} "
          f"nulls={metrics['null_rate']:>5}% "
          f"fresh={metrics['freshness_hrs']}hrs")

print()
print(f"✅ Metrics collected for {len(all_metrics)} tables")

# COMMAND ----------

# =============================================================
# CELL 3 — ANOMALY DETECTION
#
# WHAT THIS CELL DOES:
#   Compares collected metrics against business rules
#   Flags anomalies with severity level:
#     CRITICAL → immediate action needed
#     WARNING  → investigate soon
#     INFO     → note for awareness
#
# DETECTION RULES:
#   Rule 1: Table does not exist → CRITICAL
#   Rule 2: Row count below minimum → CRITICAL
#   Rule 3: Table stale (not updated in time) → WARNING
#   Rule 4: Null rate too high → WARNING
#   Rule 5: Read error → CRITICAL
#
# WHY RULE-BASED NOT ML:
#   Rules are explainable to business
#   Rules are auditable for compliance
#   ML anomaly detection needs weeks of history
#   We have days of data — rules work better
#   ML added later when baseline established
# =============================================================

def detect_anomalies(table_name, metrics, config):
    """
    Check metrics against business rules.
    Returns list of anomalies found.
    """
    anomalies = []

    # Rule 1 — Table does not exist
    if not metrics["exists"]:
        anomalies.append({
            "severity"   : "CRITICAL",
            "rule"       : "TABLE_MISSING",
            "message"    : f"Table {table_name} does not exist or is unreadable",
            "detail"     : metrics.get("error", "Unknown error"),
            "table"      : table_name,
            "pipeline"   : config["pipeline"]
        })
        return anomalies  # no point checking further

    # Rule 2 — Row count below minimum
    if metrics["row_count"] < config["min_rows"]:
        anomalies.append({
            "severity"   : "CRITICAL",
            "rule"       : "LOW_ROW_COUNT",
            "message"    : f"Table {table_name} has only "
                          f"{metrics['row_count']} rows "
                          f"(minimum expected: {config['min_rows']})",
            "detail"     : "Pipeline may have failed or produced no output",
            "table"      : table_name,
            "pipeline"   : config["pipeline"]
        })

    # Rule 3 — Table stale
    if metrics["freshness_hrs"] is not None:
        if metrics["freshness_hrs"] > config["freshness_hours"]:
            severity = "CRITICAL" if metrics["freshness_hrs"] > \
                config["freshness_hours"] * 2 else "WARNING"
            anomalies.append({
                "severity"   : severity,
                "rule"       : "STALE_DATA",
                "message"    : f"Table {table_name} not updated for "
                              f"{metrics['freshness_hrs']} hours "
                              f"(expected every {config['freshness_hours']} hours)",
                "detail"     : "Check if ingestion pipeline is running",
                "table"      : table_name,
                "pipeline"   : config["pipeline"]
            })

    # Rule 4 — Null rate too high
    # Exception: bronze_bets_cdc nulls expected for op=d rows
    null_threshold = 60.0 if table_name == "bronze_bets_cdc" else 10.0
    if metrics["null_rate"] > null_threshold:
        anomalies.append({
            "severity"   : "WARNING",
            "rule"       : "HIGH_NULL_RATE",
            "message"    : f"Table {table_name} has "
                          f"{metrics['null_rate']}% nulls "
                          f"in key column (threshold: {null_threshold}%)",
            "detail"     : "Possible schema mismatch or upstream data issue",
            "table"      : table_name,
            "pipeline"   : config["pipeline"]
        })

    return anomalies

# Run anomaly detection on all tables
print("Running anomaly detection...")
print()

all_anomalies = []
for table_name, metrics in all_metrics.items():
    config    = TABLES[table_name]
    anomalies = detect_anomalies(table_name, metrics, config)
    all_anomalies.extend(anomalies)

# Summary
critical = [a for a in all_anomalies if a["severity"] == "CRITICAL"]
warnings = [a for a in all_anomalies if a["severity"] == "WARNING"]
info     = [a for a in all_anomalies if a["severity"] == "INFO"]

print(f"  CRITICAL : {len(critical)}")
print(f"  WARNING  : {len(warnings)}")
print(f"  INFO     : {len(info)}")
print(f"  Total    : {len(all_anomalies)}")
print()

if all_anomalies:
    print("  Anomalies detected:")
    for a in all_anomalies:
        icon = "🔴" if a["severity"] == "CRITICAL" else "🟡"
        print(f"  {icon} [{a['severity']}] {a['rule']}")
        print(f"     {a['message']}")
        print()
else:
    print("  ✅ No anomalies detected — all tables healthy")

# COMMAND ----------

# =============================================================
# CELL 4 — GENERATE ALERT REPORT USING OPENAI
#
# WHAT THIS CELL DOES:
#   Takes all metrics + anomalies collected
#   Sends them to OpenAI GPT-4o-mini
#   Gets back plain English explanation
#   Formats final alert report
#
# WHY USE LLM HERE:
#   Rule-based alerts give you:
#     "Table X stale for 194 hours"
#   LLM gives you:
#     "The schedules pipeline has not run
#      for 8 days. This likely means the
#      Auto Loader trigger failed or the
#      stats provider stopped sending files.
#      Check S3 raw bucket for new files
#      and verify the checkpoint is intact.
#      Estimated fix time: 5 minutes."
#
#   LLM adds context, likely cause, fix steps
#   Much more useful for on-call engineer
# =============================================================

import urllib.request
import json
from datetime import datetime

def call_openai(prompt, api_key, model="gpt-4o-mini"):
    """
    Call OpenAI API with a prompt.
    Returns response text.
    """
    url  = "https://api.openai.com/v1/chat/completions"
    data = json.dumps({
        "model"    : model,
        "messages" : [
            {
                "role"   : "system",
                "content": (
                    "You are a senior data engineer at ESPN. "
                    "You monitor data pipelines and write clear, "
                    "actionable alerts for the on-call team. "
                    "Be concise. Focus on impact and fix steps. "
                    "Use plain English, no jargon."
                )
            },
            {
                "role"   : "user",
                "content": prompt
            }
        ],
        "max_tokens"  : 500,
        "temperature" : 0.3
    }).encode("utf-8")

    req = urllib.request.Request(
        url,
        data    = data,
        headers = {
            "Content-Type" : "application/json",
            "Authorization": f"Bearer {api_key}"
        }
    )
    with urllib.request.urlopen(req) as response:
        result = json.loads(response.read().decode("utf-8"))
        return result["choices"][0]["message"]["content"]

def generate_report(all_metrics, all_anomalies, api_key):
    """
    Generate complete data quality report.
    Uses OpenAI to explain anomalies in plain English.
    Returns formatted report string.
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M UTC")

    # Build metrics summary for prompt
    metrics_summary = []
    for name, m in all_metrics.items():
        metrics_summary.append(
            f"Table: {name} | "
            f"Rows: {m['row_count']} | "
            f"Nulls: {m['null_rate']}% | "
            f"Fresh: {m['freshness_hrs']}hrs ago | "
            f"Pipeline: {m['pipeline']}"
        )

    report_lines = []
    report_lines.append("=" * 60)
    report_lines.append("ESPN DATA QUALITY REPORT")
    report_lines.append(f"Generated: {now}")
    report_lines.append("=" * 60)
    report_lines.append("")

    # Table metrics summary
    report_lines.append("TABLE METRICS:")
    report_lines.append("-" * 40)
    for name, m in all_metrics.items():
        status = "✅" if m["exists"] else "❌"
        report_lines.append(
            f"{status} {name:30s} "
            f"rows={m['row_count']:>4} "
            f"nulls={m['null_rate']:>5}% "
            f"fresh={m['freshness_hrs']}hrs"
        )
    report_lines.append("")

    # Anomalies section
    critical = [a for a in all_anomalies
                if a["severity"] == "CRITICAL"]
    warnings = [a for a in all_anomalies
                if a["severity"] == "WARNING"]

    if not all_anomalies:
        report_lines.append("ANOMALIES: None detected ✅")
        report_lines.append("")
        report_lines.append("All pipelines healthy.")

        # Still call OpenAI for healthy summary
        prompt = f"""
                You are monitoring ESPN data pipelines.

                KNOWN EXPECTED BEHAVIOR:
                - bronze_bets_cdc has 50% null after_data
                because op=d (delete/cancelled bets) rows
                have no after state — this is normal CDC behavior.
                - Schedules tables refresh daily so
                freshness > 24hrs on weekends is acceptable.

                Data quality check completed at {now}.
                All {len(all_metrics)} tables are healthy.
                Metrics: {chr(10).join(metrics_summary)}

                Write a 2-sentence health summary for the ops team.
"""
        try:
            summary = call_openai(prompt, api_key)
            report_lines.append("")
            report_lines.append("AI SUMMARY:")
            report_lines.append("-" * 40)
            report_lines.append(summary)
        except Exception as e:
            report_lines.append(f"AI summary unavailable: {e}")

    else:
        report_lines.append(
            f"ANOMALIES: {len(critical)} critical, "
            f"{len(warnings)} warnings"
        )
        report_lines.append("-" * 40)

        for anomaly in all_anomalies:
            icon = "🔴" if anomaly["severity"] == "CRITICAL" \
                   else "🟡"
            report_lines.append(
                f"{icon} [{anomaly['severity']}] "
                f"{anomaly['rule']}"
            )
            report_lines.append(
                f"   Table    : {anomaly['table']}"
            )
            report_lines.append(
                f"   Pipeline : {anomaly['pipeline']}"
            )
            report_lines.append(
                f"   Message  : {anomaly['message']}"
            )

            # Call OpenAI to explain this anomaly
            prompt = f"""
            ESPN data pipeline alert:
            Table: {anomaly['table']}
            Pipeline: {anomaly['pipeline']}
            Issue: {anomaly['message']}
            Detail: {anomaly['detail']}

            In 3 sentences explain:
            1. What likely caused this
            2. What is the business impact
            3. Exact steps to fix it
            """
            try:
                explanation = call_openai(prompt, api_key)
                report_lines.append(
                    f"   AI Fix   : {explanation}"
                )
            except Exception as e:
                report_lines.append(
                    f"   Fix hint : {anomaly['detail']}"
                )
            report_lines.append("")

    report_lines.append("=" * 60)
    return "\n".join(report_lines)

# Generate the report
print("Generating data quality report...")
print()

report = generate_report(
    all_metrics,
    all_anomalies,
    OPENAI_API_KEY
)

print(report)

# COMMAND ----------

# Simulate anomaly by temporarily changing thresholds
# This tests the full alert → OpenAI explanation flow

TABLES["bronze_schedules"]["freshness_hours"] = 10  # trigger stale alert

# Re-run detection
test_anomalies = []
for table_name, metrics in all_metrics.items():
    config    = TABLES[table_name]
    anomalies = detect_anomalies(table_name, metrics, config)
    test_anomalies.extend(anomalies)

# Generate report with anomaly
test_report = generate_report(
    all_metrics,
    test_anomalies,
    OPENAI_API_KEY
)
print(test_report)

# Reset threshold after test
TABLES["bronze_schedules"]["freshness_hours"] = 200
