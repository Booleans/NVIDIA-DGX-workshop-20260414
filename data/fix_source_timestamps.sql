-- One-time fix: recreate source tables with TIMESTAMP instead of TIMESTAMP_NTZ.
-- Run this in a Databricks SQL editor or notebook, then full-refresh any pipelines.

-- gpu_telemetry: cast `timestamp` column
CREATE OR REPLACE TABLE anicholls.dgx.gpu_telemetry AS
SELECT
  CAST(timestamp AS TIMESTAMP) AS timestamp,
  cluster_id,
  node_id,
  gpu_id,
  cloud_provider,
  gpu_utilization_pct,
  memory_utilization_pct,
  temperature_celsius,
  power_draw_watts,
  fan_speed_rpm,
  clock_speed_mhz,
  memory_clock_mhz,
  pcie_throughput_gbps,
  ecc_errors_single_bit,
  ecc_errors_double_bit,
  xid_error_code
FROM anicholls.dgx.gpu_telemetry;

-- gpu_health_events: cast `timestamp` and `resolved_at` columns
CREATE OR REPLACE TABLE anicholls.dgx.gpu_health_events AS
SELECT
  event_id,
  CAST(timestamp AS TIMESTAMP) AS timestamp,
  gpu_id,
  node_id,
  cluster_id,
  cloud_provider,
  event_type,
  severity,
  CAST(resolved_at AS TIMESTAMP) AS resolved_at,
  root_cause
FROM anicholls.dgx.gpu_health_events;

-- job_runs: cast `start_time` and `end_time` columns
CREATE OR REPLACE TABLE anicholls.dgx.job_runs AS
SELECT
  job_id,
  cluster_id,
  CAST(start_time AS TIMESTAMP) AS start_time,
  CAST(end_time AS TIMESTAMP) AS end_time,
  framework,
  job_type,
  gpu_hours_consumed,
  peak_gpu_utilization,
  status
FROM anicholls.dgx.job_runs;

-- cluster_inventory: no timestamp columns to fix (provisioned_date is STRING)
