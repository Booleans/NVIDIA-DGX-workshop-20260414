-- Databricks notebook source
-- Step 6 reference solution: Complete medallion pipeline with gold layer.
-- This is the full pipeline built during the hands-on lab.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # GPU Fleet Lab Pipeline (SQL)
-- MAGIC Complete medallion pipeline: bronze ingestion -> silver cleaning/enrichment -> gold aggregations.
-- MAGIC Built step-by-step in the hands-on lab (notebook 06a).
-- MAGIC
-- MAGIC **Required pipeline configuration:**
-- MAGIC - `source_catalog` — catalog containing the raw GPU data (e.g. `anicholls`)
-- MAGIC - `source_schema` — schema containing the raw GPU data (e.g. `dgx`)

-- COMMAND ----------

-- ============================================================
-- BRONZE LAYER
-- Raw ingestion with data quality expectations
-- ============================================================

CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry(
  CONSTRAINT valid_gpu_id EXPECT (gpu_id IS NOT NULL),
  CONSTRAINT valid_timestamp EXPECT (timestamp IS NOT NULL),
  CONSTRAINT reasonable_utilization
    EXPECT (gpu_utilization_pct IS NULL OR gpu_utilization_pct BETWEEN 0 AND 100)
    ON VIOLATION DROP ROW
)
COMMENT 'Raw GPU telemetry with quality expectations'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(${source_catalog}.${source_schema}.gpu_telemetry);

-- COMMAND ----------

-- ============================================================
-- SILVER LAYER
-- Cleaned, filtered, and enriched data
-- ============================================================

-- Silver: cleaned telemetry with expectation-based quality enforcement
CREATE OR REFRESH STREAMING TABLE silver_telemetry(
  CONSTRAINT valid_temperature
    EXPECT (temperature_celsius BETWEEN -10 AND 100)
    ON VIOLATION DROP ROW,
  CONSTRAINT valid_power
    EXPECT (power_draw_watts > 0)
    ON VIOLATION DROP ROW
)
COMMENT 'Cleaned GPU telemetry — invalid temperature and power readings dropped'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT *
FROM STREAM(bronze_gpu_telemetry)
WHERE gpu_utilization_pct IS NOT NULL;

-- COMMAND ----------

-- Silver enriched: join with cluster inventory for dimensional context
CREATE OR REFRESH MATERIALIZED VIEW silver_telemetry_enriched
COMMENT 'Telemetry enriched with cluster inventory: GPU model, region, customer'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
  t.*,
  c.gpu_model,
  c.region,
  c.customer_id
FROM silver_telemetry t
LEFT JOIN ${source_catalog}.${source_schema}.cluster_inventory c
  ON t.cluster_id = c.cluster_id;

-- COMMAND ----------

-- ============================================================
-- GOLD LAYER
-- Business-level aggregations for dashboards and reporting
-- ============================================================

-- Gold: hourly fleet health metrics per cluster, cloud provider, and GPU model
CREATE OR REFRESH MATERIALIZED VIEW gold_fleet_health_hourly
COMMENT 'Hourly fleet health: utilization, temperature, power, and error counts'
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
FROM silver_telemetry_enriched
GROUP BY 1, 2, 3, 4, 5;

-- COMMAND ----------

-- Gold: GPU anomaly candidates — GPUs showing signs of hardware or thermal problems
CREATE OR REFRESH MATERIALIZED VIEW gold_anomaly_candidates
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
  FROM silver_telemetry_enriched
  GROUP BY gpu_id, cluster_id, gpu_model, customer_id, cloud_provider
)
SELECT
  *,
  -- Anomaly flags
  (avg_temp > 75 AND avg_util < 30) AS anomaly_cooling_issue,
  (total_ecc_double > 0) AS anomaly_ecc_degradation,
  (stddev_temp > 10) AS anomaly_temp_instability,
  -- Anomaly score: count how many flags are true
  CAST(avg_temp > 75 AND avg_util < 30 AS INT)
    + CAST(total_ecc_double > 0 AS INT)
    + CAST(stddev_temp > 10 AS INT) AS anomaly_count
FROM gpu_stats
WHERE (avg_temp > 75 AND avg_util < 30)
   OR (total_ecc_double > 0)
   OR (stddev_temp > 10)
ORDER BY anomaly_count DESC;
