-- Databricks notebook source
-- Step 5 reference solution: Bronze + Silver + Enrichment join.
-- Adds a materialized view that joins telemetry with cluster inventory.
--
-- Required pipeline configuration:
--   source_catalog  — catalog containing the raw GPU data (e.g. "anicholls")
--   source_schema   — schema containing the raw GPU data (e.g. "dgx")

-- COMMAND ----------

-- Bronze with expectations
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

-- Silver: cleaned telemetry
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

-- COMMAND ----------

-- Silver enriched: join with cluster inventory for dimensional context.
-- Uses MATERIALIZED VIEW because the inventory is a dimension table, not a stream.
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
