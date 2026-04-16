-- Databricks notebook source
-- Step 3 reference solution: Bronze + Silver with basic filtering.
-- No expectations yet — data quality is enforced with WHERE clauses.
--
-- Required pipeline configuration:
--   source_catalog  — catalog containing the raw GPU data (e.g. "anicholls")
--   source_schema   — schema containing the raw GPU data (e.g. "dgx")

-- COMMAND ----------

-- Bronze: ingest raw GPU telemetry
CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry
COMMENT 'Raw GPU telemetry ingested incrementally from the source table'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(${source_catalog}.${source_schema}.gpu_telemetry);

-- COMMAND ----------

-- Silver: clean telemetry by removing nulls and out-of-range readings.
-- Reads from bronze using STREAM() — only processes new rows incrementally.
CREATE OR REFRESH STREAMING TABLE silver_telemetry
COMMENT 'Cleaned GPU telemetry — null utilization and sensor glitches removed'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT *
FROM STREAM(bronze_gpu_telemetry)
WHERE gpu_utilization_pct IS NOT NULL
  AND temperature_celsius BETWEEN -10 AND 100
  AND power_draw_watts > 0;
