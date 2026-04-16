-- Databricks notebook source
-- Step 2 reference solution: Bronze layer only.
-- This is the simplest possible pipeline — one streaming table.
--
-- Required pipeline configuration:
--   source_catalog  — catalog containing the raw GPU data (e.g. "anicholls")
--   source_schema   — schema containing the raw GPU data (e.g. "dgx")

CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry
COMMENT 'Raw GPU telemetry ingested incrementally from the source table'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM(${source_catalog}.${source_schema}.gpu_telemetry);
