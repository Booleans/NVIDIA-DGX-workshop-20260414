-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Databricks AI Functions for GPU Fleet Intelligence
-- MAGIC
-- MAGIC AI functions bring large language models directly into SQL queries — no Python, no
-- MAGIC model deployment, no API integration. Call a foundation model from a `SELECT` statement
-- MAGIC and get structured results alongside your fleet telemetry data.
-- MAGIC
-- MAGIC | Section | Function | Use Case |
-- MAGIC |---------|----------|----------|
-- MAGIC | **1** | `ai_classify` | Classify health event root causes into categories |
-- MAGIC | **2** | `ai_query` | Generate natural language GPU reliability summaries |
-- MAGIC | **3** | `ai_query` | Explain anomaly flags in plain English |
-- MAGIC | **4** | `ai_extract` | Extract structured fields from unstructured event text |
-- MAGIC | **5** | `ai_similarity` | Find semantically similar failure root causes |
-- MAGIC | **6** | `ai_summarize` | Summarize fleet health trends |
-- MAGIC | **7** | Performance & Cost Considerations |
-- MAGIC
-- MAGIC **Runtime:** DBSQL Serverless or Pro Warehouse &nbsp;|&nbsp; **Duration:** ~30 minutes
-- MAGIC
-- MAGIC **Instructor Note:** AI functions call Foundation Model APIs served by Databricks.
-- MAGIC They require a DBSQL warehouse (serverless or pro) and incur token-based costs.
-- MAGIC All examples use `LIMIT` to control cost during the demo.
-- MAGIC
-- MAGIC These examples use `databricks-claude-sonnet-4`, but `ai_query` accepts any model
-- MAGIC serving endpoint in your workspace. To use an NVIDIA-hosted model instead, create an
-- MAGIC external model serving endpoint that points to an NVIDIA NIM API and pass that
-- MAGIC endpoint name in place of the model string. External model endpoints require enabling
-- MAGIC "AI_Query for Custom Models and External Models" in the Databricks Previews UI.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 1. ai_classify — Categorize Health Event Root Causes
-- MAGIC
-- MAGIC **Scenario:** Health events have free-text `root_cause` fields. Classify them into
-- MAGIC standardized categories for reporting and trend analysis — without building a custom
-- MAGIC ML model.

-- COMMAND ----------

-- Classify root causes into standardized categories
SELECT
  event_id,
  event_type,
  severity,
  root_cause,
  ai_classify(
    CAST(root_cause AS STRING),
    ARRAY('hardware_failure', 'software_issue', 'environmental', 'workload_related', 'unknown')
  ) AS root_cause_category
FROM anicholls.dgx.gpu_health_events
WHERE root_cause IS NOT NULL
LIMIT 20

-- COMMAND ----------

-- Aggregate classified root causes for fleet-wide reporting
WITH classified AS (
  SELECT
    cloud_provider,
    severity,
    ai_classify(
      CAST(root_cause AS STRING),
      ARRAY('hardware_failure', 'software_issue', 'environmental', 'workload_related', 'unknown')
    ) AS category
  FROM anicholls.dgx.gpu_health_events
  WHERE root_cause IS NOT NULL
  LIMIT 200
)
SELECT
  category,
  COUNT(*) AS event_count,
  SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) AS critical_count,
  ROUND(SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) / COUNT(*) * 100, 1) AS critical_pct
FROM classified
GROUP BY category
ORDER BY event_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 2. ai_query — Generate GPU Reliability Summaries
-- MAGIC
-- MAGIC **Scenario:** Given a GPU's structured reliability data, generate a human-readable
-- MAGIC summary that an operations manager can act on — no dashboard interpretation required.

-- COMMAND ----------

-- Build a structured profile for each GPU and ask the LLM to summarize it
WITH gpu_profiles AS (
  SELECT
    he.gpu_id,
    ci.gpu_model,
    ci.cloud_provider,
    ci.region,
    COUNT(*) AS total_events,
    SUM(CASE WHEN he.severity = 'critical' THEN 1 ELSE 0 END) AS critical_events,
    SUM(CASE WHEN he.resolved_at IS NULL THEN 1 ELSE 0 END) AS unresolved_events,
    ROUND(AVG(
      CASE WHEN he.resolved_at IS NOT NULL
        THEN (unix_timestamp(he.resolved_at) - unix_timestamp(he.timestamp)) / 60
      END
    ), 1) AS avg_resolve_min,
    COLLECT_SET(he.event_type) AS event_types
  FROM anicholls.dgx.gpu_health_events he
  JOIN anicholls.dgx.cluster_inventory ci ON he.cluster_id = ci.cluster_id
  GROUP BY he.gpu_id, ci.gpu_model, ci.cloud_provider, ci.region
  HAVING COUNT(*) >= 5
  LIMIT 5
)
SELECT
  gpu_id,
  gpu_model,
  ai_query(
    'databricks-claude-sonnet-4',
    CONCAT(
      'You are a GPU fleet reliability analyst. Given this GPU profile, write a 2-sentence ',
      'operational summary with a recommended action. Be specific and concise.\n\n',
      'GPU: ', gpu_id, ' (', gpu_model, ' on ', cloud_provider, ' ', region, ')\n',
      'Total events: ', CAST(total_events AS STRING), '\n',
      'Critical events: ', CAST(critical_events AS STRING), '\n',
      'Unresolved: ', CAST(unresolved_events AS STRING), '\n',
      'Avg resolution time: ', CAST(avg_resolve_min AS STRING), ' minutes\n',
      'Event types: ', CAST(event_types AS STRING)
    )
  ) AS reliability_summary
FROM gpu_profiles

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 3. ai_query — Explain Anomaly Flags
-- MAGIC
-- MAGIC **Scenario:** The `gold_anomaly_candidates` table flags GPUs with boolean anomaly
-- MAGIC columns. Use an LLM to generate a human-readable explanation of why each GPU was
-- MAGIC flagged — useful for automated incident reports.

-- COMMAND ----------

-- Identify anomalous GPUs and explain the flags
WITH anomalies AS (
  SELECT
    gpu_id,
    cluster_id,
    cloud_provider,
    ROUND(AVG(gpu_utilization_pct), 1) AS avg_util,
    ROUND(AVG(temperature_celsius), 1) AS avg_temp,
    ROUND(STDDEV(temperature_celsius), 1) AS temp_stddev,
    SUM(ecc_errors_double_bit) AS double_ecc,
    SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS xid_errors,
    COUNT(*) AS readings
  FROM anicholls.dgx.gpu_telemetry
  WHERE temperature_celsius BETWEEN -10 AND 100
  GROUP BY gpu_id, cluster_id, cloud_provider
  HAVING SUM(ecc_errors_double_bit) > 0 OR STDDEV(temperature_celsius) > 10
  LIMIT 5
)
SELECT
  gpu_id,
  ai_query(
    'databricks-claude-sonnet-4',
    CONCAT(
      'You are a GPU fleet analyst. Explain why this GPU is flagged as anomalous ',
      'and recommend a specific action. Keep it to 2 sentences.\n\n',
      'GPU: ', gpu_id, ' (', cloud_provider, ')\n',
      'Avg utilization: ', CAST(avg_util AS STRING), '%\n',
      'Avg temperature: ', CAST(avg_temp AS STRING), 'C (stddev: ', CAST(temp_stddev AS STRING), ')\n',
      'Double-bit ECC errors: ', CAST(double_ecc AS STRING), '\n',
      'XID errors: ', CAST(xid_errors AS STRING), ' out of ', CAST(readings AS STRING), ' readings'
    )
  ) AS anomaly_explanation
FROM anomalies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 4. ai_extract — Extract Structured Fields from Event Text
-- MAGIC
-- MAGIC **Scenario:** Some health events have unstructured `root_cause` descriptions that
-- MAGIC contain embedded details (component names, error codes, affected subsystems).
-- MAGIC Extract these into structured columns for downstream analytics.

-- COMMAND ----------

-- Extract structured fields from free-text root causes
SELECT
  event_id,
  event_type,
  root_cause,
  ai_extract(
    CAST(root_cause AS STRING),
    ARRAY('affected_component', 'failure_mode', 'is_recurring')
  ) AS extracted_fields
FROM anicholls.dgx.gpu_health_events
WHERE root_cause IS NOT NULL
  AND LENGTH(CAST(root_cause AS STRING)) > 5
LIMIT 15

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 5. ai_similarity — Find Similar Failure Root Causes
-- MAGIC
-- MAGIC **Scenario:** When a new failure occurs, find historically similar root causes to aid
-- MAGIC diagnosis. This is semantic similarity — "fan failure" should match "cooling system
-- MAGIC malfunction" even though the words are different.

-- COMMAND ----------

-- Compare a new failure description against known root causes
WITH known_causes AS (
  SELECT DISTINCT root_cause
  FROM anicholls.dgx.gpu_health_events
  WHERE root_cause IS NOT NULL
  LIMIT 20
)
SELECT
  root_cause AS known_root_cause,
  ai_similarity(
    'GPU temperature spike despite low utilization, possible cooling system degradation',
    CAST(root_cause AS STRING)
  ) AS similarity_score
FROM known_causes
ORDER BY similarity_score DESC
LIMIT 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 6. ai_summarize — Fleet Health Trend Summary
-- MAGIC
-- MAGIC **Scenario:** Generate a plain-English summary of fleet health metrics for a weekly
-- MAGIC operations review. Feed structured data into `ai_summarize` and get a paragraph
-- MAGIC suitable for a stakeholder email.

-- COMMAND ----------

-- Summarize fleet health metrics as natural language
WITH fleet_stats AS (
  SELECT CONCAT(
    'Fleet health report for ', CAST(current_date() AS STRING), ': ',
    'Total clusters: ', CAST(COUNT(DISTINCT cluster_id) AS STRING), '. ',
    'Avg GPU utilization: ', CAST(ROUND(AVG(gpu_utilization_pct), 1) AS STRING), '%. ',
    'Avg temperature: ', CAST(ROUND(AVG(temperature_celsius), 1) AS STRING), 'C. ',
    'Total ECC single-bit errors: ', CAST(SUM(ecc_errors_single_bit) AS STRING), '. ',
    'Total ECC double-bit errors: ', CAST(SUM(ecc_errors_double_bit) AS STRING), '. ',
    'XID error count: ', CAST(SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS STRING), '. ',
    'Readings with sensor glitches: ', CAST(
      SUM(CASE WHEN temperature_celsius NOT BETWEEN -10 AND 100 THEN 1 ELSE 0 END) AS STRING
    ), '.'
  ) AS stats_text
  FROM anicholls.dgx.gpu_telemetry
  WHERE temperature_celsius BETWEEN -10 AND 100
)
SELECT ai_summarize(stats_text) AS fleet_summary
FROM fleet_stats

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 7. Performance & Cost Considerations
-- MAGIC
-- MAGIC | Factor | Detail |
-- MAGIC |--------|--------|
-- MAGIC | **Warehouse** | AI functions require a DBSQL Pro or Serverless warehouse |
-- MAGIC | **Cost** | Token-based pricing; `ai_classify` and `ai_extract` use optimized pricing |
-- MAGIC | **Latency** | ~0.5-2s per row for LLM calls — use `LIMIT` for interactive demos |
-- MAGIC | **Batch best practice** | For large tables, materialize results into a Delta table rather than calling per-query |
-- MAGIC | **Caching** | Wrap AI function results in a materialized view to avoid re-calling the model |
-- MAGIC | **Rate limits** | Foundation Model APIs have per-workspace rate limits; batch large workloads during off-peak |
-- MAGIC
-- MAGIC ### Recommended pattern for production
-- MAGIC
-- MAGIC ```sql
-- MAGIC -- Materialize AI function results to avoid repeated LLM calls
-- MAGIC CREATE OR REPLACE TABLE anicholls.dgx.health_events_classified AS
-- MAGIC SELECT
-- MAGIC   *,
-- MAGIC   ai_classify(CAST(root_cause AS STRING), ARRAY('hardware', 'software', 'environmental', 'workload', 'unknown')) AS category
-- MAGIC FROM anicholls.dgx.gpu_health_events
-- MAGIC WHERE root_cause IS NOT NULL;
-- MAGIC
-- MAGIC -- Now query the materialized results cheaply
-- MAGIC SELECT category, COUNT(*) FROM anicholls.dgx.health_events_classified GROUP BY 1;
-- MAGIC ```
-- MAGIC
-- MAGIC **Instructor Note:** AI functions are powerful for enriching existing data with semantic
-- MAGIC understanding. For the Fleet Intelligence team, the most impactful use cases are:
-- MAGIC 1. **Root cause classification** — standardize the long tail of free-text root causes
-- MAGIC 2. **Anomaly explanation** — auto-generate incident summaries for ops reviews
-- MAGIC 3. **Similarity search** — connect new failures to historical patterns for faster diagnosis
-- MAGIC
-- MAGIC These align with Fleet Intelligence's Reactor workflow: Surface raw events, Prove patterns with
-- MAGIC AI-enriched analysis, Refine into actionable categories, Xpose via dashboards and reports.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## 8. Using NVIDIA NIM Models with AI Functions
-- MAGIC
-- MAGIC The examples above use Databricks-hosted foundation models, but `ai_query` works
-- MAGIC with **any model serving endpoint** in your workspace — including external models.
-- MAGIC This lets you call NVIDIA NIM endpoints directly from SQL.
-- MAGIC
-- MAGIC ### Step 1: Store your NVIDIA API key in Databricks Secrets
-- MAGIC
-- MAGIC ```bash
-- MAGIC # Create a secret scope and store the NVIDIA API key
-- MAGIC databricks secrets create-scope nvidia-nim
-- MAGIC databricks secrets put-secret nvidia-nim api-key --string-value "<your-nvidia-api-key>"
-- MAGIC ```
-- MAGIC
-- MAGIC ### Step 2: Create an external model serving endpoint
-- MAGIC
-- MAGIC NVIDIA NIM endpoints are OpenAI-compatible, so use the `custom` provider type.
-- MAGIC Run this in a Python notebook or script:
-- MAGIC
-- MAGIC ```python
-- MAGIC import mlflow.deployments
-- MAGIC
-- MAGIC client = mlflow.deployments.get_deploy_client("databricks")
-- MAGIC client.create_endpoint(
-- MAGIC     name="nvidia-nim-llama-3-1-70b",
-- MAGIC     config={
-- MAGIC         "served_entities": [
-- MAGIC             {
-- MAGIC                 "name": "nim-llama-3-1-70b",
-- MAGIC                 "external_model": {
-- MAGIC                     "name": "meta/llama-3.1-70b-instruct",
-- MAGIC                     "provider": "custom",
-- MAGIC                     "task": "llm/v1/chat",
-- MAGIC                     "custom_provider_config": {
-- MAGIC                         "custom_provider_url": "https://integrate.api.nvidia.com/v1/chat/completions",
-- MAGIC                         "bearer_token_auth": {
-- MAGIC                             "token": "{{secrets/nvidia-nim/api-key}}"
-- MAGIC                         }
-- MAGIC                     }
-- MAGIC                 }
-- MAGIC             }
-- MAGIC         ]
-- MAGIC     }
-- MAGIC )
-- MAGIC ```
-- MAGIC
-- MAGIC ### Step 3: Use the endpoint in ai_query
-- MAGIC
-- MAGIC Once the endpoint is created, reference it by name — no other SQL changes needed:
-- MAGIC
-- MAGIC ```sql
-- MAGIC SELECT
-- MAGIC   gpu_id,
-- MAGIC   ai_query(
-- MAGIC     'nvidia-nim-llama-3-1-70b',
-- MAGIC     CONCAT(
-- MAGIC       'You are a GPU fleet reliability analyst. ',
-- MAGIC       'Summarize the health of GPU ', gpu_id, ' in 2 sentences.'
-- MAGIC     )
-- MAGIC   ) AS reliability_summary
-- MAGIC FROM anicholls.dgx.gpu_health_events
-- MAGIC LIMIT 5;
-- MAGIC ```
-- MAGIC
-- MAGIC **Instructor Note:** The NVIDIA API Catalog (build.nvidia.com) provides API keys for
-- MAGIC NIM-hosted models. The `custom_provider_url` points to the NVIDIA API Catalog
-- MAGIC chat completions endpoint. For self-hosted NIM (e.g., on DGX infrastructure), replace
-- MAGIC the URL with your internal NIM endpoint. The `custom` provider works with any
-- MAGIC OpenAI-compatible API. Enabling "AI_Query for Custom Models and External Models" in
-- MAGIC the Databricks Previews UI is required before external endpoints can be used with
-- MAGIC `ai_query`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ---
-- MAGIC ## Summary
-- MAGIC
-- MAGIC | Function | Input | Output | GPU Fleet Use Case |
-- MAGIC |----------|-------|--------|--------------------|
-- MAGIC | `ai_classify` | Text + labels | Category | Standardize root causes |
-- MAGIC | `ai_query` | Prompt + data | Free text | Reliability summaries, anomaly explanations |
-- MAGIC | `ai_extract` | Text + schema | Structured fields | Parse unstructured event descriptions |
-- MAGIC | `ai_similarity` | Two strings | Score (0-1) | Match new failures to historical patterns |
-- MAGIC | `ai_summarize` | Text | Summary | Fleet health digests for stakeholders |
