-- Databricks notebook source
-- MAGIC %md
-- MAGIC # GPU Fleet Observability Pipeline (SQL)
-- MAGIC A Spark Declarative Pipeline (DLT) that transforms raw DGX Cloud GPU telemetry
-- MAGIC into actionable fleet health insights using the medallion architecture.
-- MAGIC
-- MAGIC **Source tables:** `anicholls.dgx.*`
-- MAGIC
-- MAGIC **Target schema:** `anicholls.dgx_pipelines`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bronze Layer
-- MAGIC Raw ingestion with data quality expectations. Streaming tables support
-- MAGIC incremental ingestion; expectations surface data quality issues.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE anicholls.dgx_pipelines.bronze_gpu_telemetry(
  CONSTRAINT valid_gpu_id EXPECT (gpu_id IS NOT NULL),
  CONSTRAINT valid_timestamp EXPECT (timestamp IS NOT NULL),
  CONSTRAINT reasonable_utilization EXPECT (gpu_utilization_pct IS NULL OR (gpu_utilization_pct >= 0 AND gpu_utilization_pct <= 100)) ON VIOLATION DROP ROW
)
COMMENT 'Raw GPU telemetry readings with quality expectations applied'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(anicholls.dgx.gpu_telemetry);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE anicholls.dgx_pipelines.bronze_health_events(
  CONSTRAINT valid_event_id EXPECT (event_id IS NOT NULL),
  CONSTRAINT valid_severity EXPECT (severity IN ('info', 'warning', 'critical'))
)
COMMENT 'Raw GPU health and alert events'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(anicholls.dgx.gpu_health_events);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE anicholls.dgx_pipelines.bronze_job_runs(
  CONSTRAINT valid_job_id EXPECT (job_id IS NOT NULL),
  CONSTRAINT valid_times EXPECT (start_time < end_time)
)
COMMENT 'Raw ML job execution records'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(anicholls.dgx.job_runs);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Silver Layer
-- MAGIC Cleaned, deduplicated, and enriched data. Joins telemetry and events
-- MAGIC with cluster inventory to add dimensional context.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE anicholls.dgx_pipelines.silver_telemetry(
  CONSTRAINT valid_temperature EXPECT (temperature_celsius BETWEEN -10 AND 100) ON VIOLATION DROP ROW,
  CONSTRAINT valid_power EXPECT (power_draw_watts > 0) ON VIOLATION DROP ROW
)
COMMENT 'Deduplicated and cleaned GPU telemetry'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT *
FROM STREAM(anicholls.dgx_pipelines.bronze_gpu_telemetry)
WHERE gpu_utilization_pct IS NOT NULL;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.silver_telemetry_enriched
COMMENT 'Telemetry joined with cluster inventory for dimensional context'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
  t.*,
  c.gpu_model,
  c.region,
  c.customer_id
FROM anicholls.dgx_pipelines.silver_telemetry t
LEFT JOIN anicholls.dgx.cluster_inventory c
  ON t.cluster_id = c.cluster_id;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.silver_health_enriched
COMMENT 'Health events enriched with cluster metadata and resolution time'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
  e.*,
  c.gpu_model,
  c.region,
  c.customer_id,
  ROUND((unix_timestamp(e.resolved_at) - unix_timestamp(e.timestamp)) / 60, 2) AS time_to_resolve_min,
  e.resolved_at IS NOT NULL AS is_resolved
FROM anicholls.dgx_pipelines.bronze_health_events e
LEFT JOIN anicholls.dgx.cluster_inventory c
  ON e.cluster_id = c.cluster_id;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.silver_job_enriched
COMMENT 'Job runs enriched with cluster metadata and computed metrics'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
  j.*,
  c.cloud_provider,
  c.gpu_model,
  c.region,
  c.customer_id,
  c.gpu_count_per_node,
  c.node_count,
  c.gpu_count_per_node * c.node_count AS total_gpus,
  ROUND((unix_timestamp(j.end_time) - unix_timestamp(j.start_time)) / 3600, 2) AS job_duration_hrs
FROM anicholls.dgx_pipelines.bronze_job_runs j
LEFT JOIN anicholls.dgx.cluster_inventory c
  ON j.cluster_id = c.cluster_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gold Layer
-- MAGIC Business-level aggregates for dashboards, alerting, and reporting.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.gold_fleet_health_hourly
COMMENT 'Hourly fleet health metrics per cluster and cloud provider'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  date_trunc('hour', timestamp) AS hour,
  cluster_id,
  cloud_provider,
  gpu_model,
  region,
  COUNT(*) AS reading_count,
  ROUND(AVG(gpu_utilization_pct), 2) AS avg_gpu_util,
  ROUND(PERCENTILE_APPROX(gpu_utilization_pct, 0.95), 2) AS p95_gpu_util,
  ROUND(AVG(memory_utilization_pct), 2) AS avg_mem_util,
  ROUND(AVG(temperature_celsius), 2) AS avg_temp_c,
  ROUND(MAX(temperature_celsius), 2) AS max_temp_c,
  ROUND(SUM(power_draw_watts), 2) AS total_power_watts,
  SUM(ecc_errors_single_bit) AS total_ecc_single,
  SUM(ecc_errors_double_bit) AS total_ecc_double,
  SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS xid_error_count
FROM anicholls.dgx_pipelines.silver_telemetry_enriched
GROUP BY 1, 2, 3, 4, 5;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.gold_gpu_reliability
COMMENT 'Per-GPU reliability scores based on events and telemetry errors'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH event_metrics AS (
  SELECT
    gpu_id,
    gpu_model,
    cluster_id,
    customer_id,
    COUNT(*) AS total_events,
    SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) AS critical_events,
    SUM(CASE WHEN severity = 'warning' THEN 1 ELSE 0 END) AS warning_events,
    ROUND(AVG(time_to_resolve_min), 2) AS avg_resolve_time_min,
    SUM(CASE WHEN NOT is_resolved THEN 1 ELSE 0 END) AS unresolved_events
  FROM anicholls.dgx_pipelines.silver_health_enriched
  GROUP BY gpu_id, gpu_model, cluster_id, customer_id
),
telemetry_metrics AS (
  SELECT
    gpu_id,
    COUNT(*) AS total_readings,
    SUM(ecc_errors_single_bit) AS total_ecc_single,
    SUM(ecc_errors_double_bit) AS total_ecc_double,
    SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS total_xid_errors
  FROM anicholls.dgx_pipelines.silver_telemetry_enriched
  GROUP BY gpu_id
)
SELECT
  COALESCE(e.gpu_id, t.gpu_id) AS gpu_id,
  e.gpu_model,
  e.cluster_id,
  e.customer_id,
  COALESCE(e.total_events, 0) AS total_events,
  COALESCE(e.critical_events, 0) AS critical_events,
  COALESCE(e.warning_events, 0) AS warning_events,
  e.avg_resolve_time_min,
  COALESCE(e.unresolved_events, 0) AS unresolved_events,
  COALESCE(t.total_readings, 0) AS total_readings,
  COALESCE(t.total_ecc_single, 0) AS total_ecc_single,
  COALESCE(t.total_ecc_double, 0) AS total_ecc_double,
  COALESCE(t.total_xid_errors, 0) AS total_xid_errors,
  GREATEST(
    ROUND(
      100
      - (COALESCE(e.critical_events, 0) * 10)
      - (COALESCE(e.warning_events, 0) * 3)
      - (COALESCE(e.unresolved_events, 0) * 5)
      - (COALESCE(t.total_ecc_double, 0) * 15)
      - (COALESCE(t.total_xid_errors, 0) * 2),
      2
    ),
    0
  ) AS reliability_score
FROM event_metrics e
FULL OUTER JOIN telemetry_metrics t
  ON e.gpu_id = t.gpu_id;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.gold_customer_chargeback
COMMENT 'Per-customer GPU usage summary for multi-cloud billing and chargeback'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  customer_id,
  gpu_model,
  cloud_provider,
  COUNT(*) AS total_jobs,
  ROUND(SUM(gpu_hours_consumed), 2) AS total_gpu_hours,
  ROUND(AVG(peak_gpu_utilization), 2) AS avg_peak_utilization,
  ROUND(AVG(job_duration_hrs), 2) AS avg_job_duration_hrs,
  ROUND(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS job_success_rate_pct,
  SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_jobs,
  COUNT(DISTINCT cluster_id) AS clusters_used,
  ROUND(
    SUM(gpu_hours_consumed) * CASE
      WHEN gpu_model = 'A100' THEN 2.50
      WHEN gpu_model = 'H100' THEN 4.00
      WHEN gpu_model = 'H200' THEN 5.50
      WHEN gpu_model = 'B200' THEN 7.00
      ELSE 3.00
    END,
    2
  ) AS estimated_cost_usd
FROM anicholls.dgx_pipelines.silver_job_enriched
GROUP BY customer_id, gpu_model, cloud_provider;

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW anicholls.dgx_pipelines.gold_anomaly_candidates
COMMENT 'GPUs flagged for anomalous behavior requiring investigation'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH gpu_stats AS (
  SELECT
    gpu_id,
    cluster_id,
    gpu_model,
    customer_id,
    cloud_provider,
    ROUND(AVG(gpu_utilization_pct), 2) AS avg_util,
    ROUND(AVG(temperature_celsius), 2) AS avg_temp,
    ROUND(STDDEV(temperature_celsius), 2) AS stddev_temp,
    SUM(ecc_errors_single_bit) AS total_ecc_single,
    SUM(ecc_errors_double_bit) AS total_ecc_double,
    SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS total_xid_errors,
    COUNT(*) AS total_readings
  FROM anicholls.dgx_pipelines.silver_telemetry_enriched
  GROUP BY gpu_id, cluster_id, gpu_model, customer_id, cloud_provider
)
SELECT
  *,
  (avg_temp > 75 AND avg_util < 30) AS anomaly_cooling_issue,
  (total_ecc_double > 0) AS anomaly_ecc_degradation,
  ((total_xid_errors / total_readings * 100) > 0.5) AS anomaly_frequent_xid,
  (stddev_temp > 10) AS anomaly_temp_instability,
  CAST(avg_temp > 75 AND avg_util < 30 AS INT)
    + CAST(total_ecc_double > 0 AS INT)
    + CAST((total_xid_errors / total_readings * 100) > 0.5 AS INT)
    + CAST(stddev_temp > 10 AS INT) AS anomaly_count
FROM gpu_stats
WHERE
  (avg_temp > 75 AND avg_util < 30)
  OR (total_ecc_double > 0)
  OR ((total_xid_errors / total_readings * 100) > 0.5)
  OR (stddev_temp > 10)
ORDER BY anomaly_count DESC;
