# Databricks notebook source
# MAGIC %md
# MAGIC # Alerts as Task Types in Lakeflow Jobs
# MAGIC
# MAGIC Databricks SQL alerts can run as **task types** inside Lakeflow Jobs, enabling
# MAGIC data-driven alerting as part of your orchestrated workflows. Instead of polling dashboards
# MAGIC or writing custom notification scripts, you define a SQL query and a threshold — the
# MAGIC platform handles evaluation and notification.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | What Are SQL Alerts? |
# MAGIC | **2** | Alert Query: Data Quality — Null Rate Monitoring |
# MAGIC | **3** | Alert Query: Anomaly Detection — ECC Error Spike |
# MAGIC | **4** | Alert Query: SLA Breach — Unresolved Critical Events |
# MAGIC | **5** | Alert Query: Cost Overrun — GPU Spend Threshold |
# MAGIC | **6** | Notification Destinations |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ / DBSQL Warehouse &nbsp;|&nbsp; **Duration:** ~30 minutes

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. What Are SQL Alerts?
# MAGIC
# MAGIC A SQL alert is a scheduled query with a **trigger condition**. When the query result
# MAGIC meets the condition, the alert fires and sends notifications to configured destinations
# MAGIC (email, Slack webhook, PagerDuty, etc.).
# MAGIC
# MAGIC When used as a **task type in a Lakeflow Job**, alerts become part of your orchestrated
# MAGIC workflow DAG. This means you can:
# MAGIC - Run an alert check after a pipeline refresh completes
# MAGIC - Gate downstream tasks on alert status
# MAGIC - Combine data quality alerts, anomaly alerts, and business metric alerts in one workflow
# MAGIC
# MAGIC **Instructor Note:** SQL alerts run on a DBSQL warehouse, not the job cluster. They're
# MAGIC lightweight and cost-effective for monitoring queries.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Data Quality Alert — Null Rate Monitoring
# MAGIC
# MAGIC **Scenario:** After each pipeline refresh, check if the null rate in GPU telemetry exceeds
# MAGIC a threshold. A spike in nulls often indicates an upstream ingestion failure or a schema
# MAGIC change that broke the pipeline.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alert query: null rate in gpu_telemetry
# MAGIC -- Trigger condition: null_rate_pct > 2.0
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN gpu_utilization_pct IS NULL THEN 1 ELSE 0 END) AS null_utilization,
# MAGIC   SUM(CASE WHEN temperature_celsius IS NULL THEN 1 ELSE 0 END) AS null_temperature,
# MAGIC   SUM(CASE WHEN power_draw_watts IS NULL THEN 1 ELSE 0 END) AS null_power,
# MAGIC   ROUND(
# MAGIC     (SUM(CASE WHEN gpu_utilization_pct IS NULL THEN 1 ELSE 0 END)
# MAGIC      + SUM(CASE WHEN temperature_celsius IS NULL THEN 1 ELSE 0 END)
# MAGIC      + SUM(CASE WHEN power_draw_watts IS NULL THEN 1 ELSE 0 END))
# MAGIC     / (COUNT(*) * 3.0) * 100,
# MAGIC     2
# MAGIC   ) AS null_rate_pct
# MAGIC FROM anicholls.dgx.gpu_telemetry
# MAGIC WHERE timestamp >= current_timestamp() - INTERVAL 1 HOUR

# COMMAND ----------

# MAGIC %md
# MAGIC **Alert configuration:**
# MAGIC - **Trigger condition:** `null_rate_pct > 2.0`
# MAGIC - **Custom message:** "GPU telemetry null rate is {null_rate_pct}% in the last hour. Investigate ingestion pipeline."
# MAGIC - **Schedule:** Run after each pipeline refresh (or every 15 minutes standalone)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Anomaly Detection Alert — ECC Error Spike
# MAGIC
# MAGIC **Scenario:** Double-bit ECC errors indicate hardware degradation. Alert when any GPU
# MAGIC reports more than 3 double-bit errors in a single hour — this warrants immediate
# MAGIC investigation and possible hardware replacement.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alert query: GPUs with high double-bit ECC error rates
# MAGIC -- Trigger condition: gpus_at_risk > 0
# MAGIC WITH hourly_ecc AS (
# MAGIC   SELECT
# MAGIC     gpu_id,
# MAGIC     cluster_id,
# MAGIC     cloud_provider,
# MAGIC     date_trunc('hour', timestamp) AS hour,
# MAGIC     SUM(ecc_errors_double_bit) AS double_bit_errors
# MAGIC   FROM anicholls.dgx.gpu_telemetry
# MAGIC   WHERE timestamp >= current_timestamp() - INTERVAL 1 HOUR
# MAGIC   GROUP BY gpu_id, cluster_id, cloud_provider, date_trunc('hour', timestamp)
# MAGIC )
# MAGIC SELECT
# MAGIC   COUNT(*) AS gpus_at_risk,
# MAGIC   COLLECT_LIST(STRUCT(gpu_id, cluster_id, cloud_provider, double_bit_errors)) AS details
# MAGIC FROM hourly_ecc
# MAGIC WHERE double_bit_errors > 3

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. SLA Breach Alert — Unresolved Critical Events
# MAGIC
# MAGIC **Scenario:** The Fleet Intelligence team's SLA requires critical health events to be resolved within
# MAGIC 24 hours. Alert when any critical event has been open longer than that.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alert query: critical events unresolved for > 24 hours
# MAGIC -- Trigger condition: breached_events > 0
# MAGIC SELECT
# MAGIC   COUNT(*) AS breached_events,
# MAGIC   MIN(timestamp) AS oldest_unresolved,
# MAGIC   ROUND(
# MAGIC     MAX((unix_timestamp(current_timestamp()) - unix_timestamp(timestamp)) / 3600),
# MAGIC     1
# MAGIC   ) AS max_hours_open
# MAGIC FROM anicholls.dgx.gpu_health_events
# MAGIC WHERE severity = 'critical'
# MAGIC   AND resolved_at IS NULL
# MAGIC   AND timestamp < current_timestamp() - INTERVAL 24 HOURS

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Cost Overrun Alert — GPU Spend Threshold
# MAGIC
# MAGIC **Scenario:** FinOps alert — notify when any single customer's estimated weekly GPU spend
# MAGIC exceeds a budget threshold. This aligns with Fleet Intelligence's FinOps mission of proactive cost
# MAGIC control.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alert query: customers exceeding weekly GPU spend budget
# MAGIC -- Trigger condition: customers_over_budget > 0
# MAGIC WITH weekly_spend AS (
# MAGIC   SELECT
# MAGIC     ci.customer_id,
# MAGIC     ci.gpu_model,
# MAGIC     ci.cloud_provider,
# MAGIC     ROUND(SUM(jr.gpu_hours_consumed), 2) AS gpu_hours,
# MAGIC     ROUND(
# MAGIC       SUM(jr.gpu_hours_consumed) * CASE
# MAGIC         WHEN ci.gpu_model = 'A100' THEN 2.50
# MAGIC         WHEN ci.gpu_model = 'H100' THEN 4.00
# MAGIC         WHEN ci.gpu_model = 'H200' THEN 5.50
# MAGIC         WHEN ci.gpu_model = 'B200' THEN 7.00
# MAGIC         ELSE 3.00
# MAGIC       END,
# MAGIC       2
# MAGIC     ) AS estimated_cost_usd
# MAGIC   FROM anicholls.dgx.job_runs jr
# MAGIC   JOIN anicholls.dgx.cluster_inventory ci ON jr.cluster_id = ci.cluster_id
# MAGIC   WHERE jr.start_time >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC   GROUP BY ci.customer_id, ci.gpu_model, ci.cloud_provider
# MAGIC )
# MAGIC SELECT
# MAGIC   COUNT(DISTINCT customer_id) AS customers_over_budget,
# MAGIC   SUM(estimated_cost_usd) AS total_over_budget_spend
# MAGIC FROM weekly_spend
# MAGIC WHERE estimated_cost_usd > 50000  -- $50K weekly threshold per customer per GPU model

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Notification Destinations
# MAGIC
# MAGIC SQL alerts support multiple notification channels:
# MAGIC
# MAGIC | Destination | Setup | Use Case |
# MAGIC |-------------|-------|----------|
# MAGIC | **Email** | Built-in — add subscribers directly | Individual team notifications |
# MAGIC | **Slack webhook** | Configure a webhook URL as a notification destination | Channel-wide visibility |
# MAGIC | **PagerDuty** | Integration key as notification destination | On-call escalation for critical alerts |
# MAGIC | **Custom webhook** | Any HTTP endpoint | Integration with ticketing systems (Jira, ServiceNow) |
# MAGIC
# MAGIC Notification destinations are configured in **Workspace Settings > Notification Destinations**
# MAGIC and referenced by the alert configuration. Each alert can have multiple subscribers across
# MAGIC different channels.
# MAGIC
# MAGIC **Instructor Note:** For the Fleet Intelligence team, a typical setup would be:
# MAGIC - Data quality alerts -> Slack channel for the data engineering team
# MAGIC - ECC/hardware alerts -> PagerDuty for the ops on-call rotation
# MAGIC - SLA breach alerts -> Email to the fleet operations manager
# MAGIC - Cost overrun alerts -> Slack channel for the FinOps team
# MAGIC
# MAGIC This maps directly to Fleet Intelligence's stakeholder model: engineering, operations, and finance
# MAGIC each get the alerts relevant to their domain.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Note on DABs support:** The new alerts v2 task type can currently be configured through
# MAGIC the Databricks UI and REST API. Support for defining alert tasks directly in DABs
# MAGIC (`databricks.yml`) is coming soon. Once available, you'll be able to add alert tasks
# MAGIC alongside pipeline and notebook tasks in your job definitions — enabling a fully
# MAGIC code-managed workflow for data processing + monitoring.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Alert Type | Metric | Trigger | Audience |
# MAGIC |------------|--------|---------|----------|
# MAGIC | Data Quality | Null rate across key columns | `> 2%` in the last hour | Data Engineering |
# MAGIC | Anomaly | Double-bit ECC errors per GPU | `> 3` errors in one hour | Hardware Ops |
# MAGIC | SLA Breach | Unresolved critical events age | `> 24 hours` open | Fleet Operations |
# MAGIC | Cost Overrun | Weekly GPU spend per customer | `> $50K` threshold | FinOps |
# MAGIC
# MAGIC SQL alerts as workflow tasks combine the simplicity of SQL-based monitoring with the
# MAGIC orchestration power of Lakeflow Jobs — no custom scripts, no separate monitoring
# MAGIC infrastructure.
