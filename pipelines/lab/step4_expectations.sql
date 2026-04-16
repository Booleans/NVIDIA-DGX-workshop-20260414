-- Databricks notebook source
-- Step 4 reference solution: Bronze + Silver with expectations.
-- Replaces the WHERE-only approach with EXPECT constraints that provide
-- visibility into data quality via the pipeline UI and event log.
--
-- Required pipeline configuration:
--   source_catalog  — catalog containing the raw GPU data (e.g. "anicholls")
--   source_schema   — schema containing the raw GPU data (e.g. "dgx")

-- COMMAND ----------

-- Bronze with expectations: warn on nulls, drop impossible utilization values.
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

-- Silver with expectations: drop rows with out-of-range temperature or power.
CREATE OR REFRESH STREAMING TABLE silver_telemetry(
  CONSTRAINT valid_temperature
    EXPECT (temperature_celsius BETWEEN -10 AND 100)
    ON VIOLATION DROP ROW,
  CONSTRAINT valid_power
    EXPECT (power_draw_watts > 0)
    ON VIOLATION DROP ROW
)
COMMENT 'Cleaned GPU telemetry with expectation-based quality enforcement'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT *
FROM STREAM(bronze_gpu_telemetry)
WHERE gpu_utilization_pct IS NOT NULL;
