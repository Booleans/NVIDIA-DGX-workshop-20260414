# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality & Expectations in Spark Declarative Pipelines
# MAGIC
# MAGIC Expectations are declarative data quality constraints that run inside a pipeline. They let
# MAGIC you define rules for your data and control what happens when rows violate them — all
# MAGIC without writing procedural validation code.
# MAGIC
# MAGIC | Section | Topic | What You'll See |
# MAGIC |---------|-------|-----------------|
# MAGIC | **1** | Why Expectations? | The problem they solve and how they work |
# MAGIC | **2** | SQL Expectations | EXPECT, ON VIOLATION DROP ROW, ON VIOLATION FAIL UPDATE |
# MAGIC | **3** | Python Expectations | `@dp.expect`, `@dp.expect_or_drop`, `@dp.expect_or_fail` |
# MAGIC | **4** | Grouped Expectations | `@dp.expect_all` for multiple rules in one decorator |
# MAGIC | **5** | Monitoring Results | Querying the event log for pass/fail/drop counts |
# MAGIC | **6** | Quarantine Pattern | Route bad rows to a separate table instead of dropping |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~30 minutes &nbsp;|&nbsp; **Mode:** Reference examples (pipeline code shown inline, not executed directly)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Why Expectations?
# MAGIC
# MAGIC In a multi-layer pipeline (bronze -> silver -> gold), bad data in bronze can silently
# MAGIC corrupt every downstream table. Without expectations, you'd need to write manual
# MAGIC validation queries after each layer — fragile, easy to forget, and invisible to the pipeline
# MAGIC framework.
# MAGIC
# MAGIC Expectations solve this by embedding data quality rules directly into table definitions:
# MAGIC
# MAGIC | Action | SQL Keyword | Python Decorator | Behavior |
# MAGIC |--------|-------------|------------------|----------|
# MAGIC | **Warn** (default) | `EXPECT` | `@dp.expect` | Keep the row, log a metric |
# MAGIC | **Drop** | `EXPECT ... ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | Remove the row silently |
# MAGIC | **Fail** | `EXPECT ... ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | Stop the pipeline, roll back |
# MAGIC
# MAGIC The pipeline tracks pass/fail counts for every expectation in its event log — visible in
# MAGIC the UI and queryable via system tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. SQL Expectations
# MAGIC
# MAGIC Expectations are defined as `CONSTRAINT` clauses inside `CREATE OR REFRESH STREAMING TABLE`
# MAGIC or `CREATE OR REFRESH MATERIALIZED VIEW` statements. Here are examples from the GPU fleet
# MAGIC pipeline (`pipelines/gpu_fleet_pipeline_sql.sql`).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Warn (keep the row, log the violation)
# MAGIC
# MAGIC Use `EXPECT` alone when you want visibility into quality issues without blocking the pipeline.
# MAGIC This is ideal for bronze-layer ingestion — capture everything, flag what's suspect.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry(
# MAGIC   -- Warn if gpu_id is null — we want to know, but still ingest the row
# MAGIC   CONSTRAINT valid_gpu_id EXPECT (gpu_id IS NOT NULL),
# MAGIC
# MAGIC   -- Warn if timestamp is null
# MAGIC   CONSTRAINT valid_timestamp EXPECT (timestamp IS NOT NULL)
# MAGIC )
# MAGIC AS SELECT * FROM STREAM(anicholls.dgx.gpu_telemetry);
# MAGIC ```
# MAGIC
# MAGIC **When to use:** Bronze layer. You want to ingest everything and track quality metrics
# MAGIC without losing data. Review violations in the event log or a dashboard.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drop (remove bad rows)
# MAGIC
# MAGIC Use `ON VIOLATION DROP ROW` when bad rows should never reach downstream consumers.
# MAGIC This is ideal for silver-layer cleaning.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_telemetry(
# MAGIC   -- Sensor glitches: temperatures outside physically plausible range
# MAGIC   CONSTRAINT valid_temperature
# MAGIC     EXPECT (temperature_celsius BETWEEN -10 AND 100)
# MAGIC     ON VIOLATION DROP ROW,
# MAGIC
# MAGIC   -- Zero or negative power readings are instrument errors
# MAGIC   CONSTRAINT valid_power
# MAGIC     EXPECT (power_draw_watts > 0)
# MAGIC     ON VIOLATION DROP ROW
# MAGIC )
# MAGIC AS
# MAGIC SELECT * FROM STREAM(bronze_gpu_telemetry)
# MAGIC WHERE gpu_utilization_pct IS NOT NULL;
# MAGIC ```
# MAGIC
# MAGIC **When to use:** Silver layer. Bad data here would pollute aggregations, ML features, and
# MAGIC dashboards. Dropped rows are counted in the event log so you can monitor drop rates.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fail (stop the pipeline)
# MAGIC
# MAGIC Use `ON VIOLATION FAIL UPDATE` for invariants that should never be broken. If they are,
# MAGIC something is fundamentally wrong with the source data and the pipeline should halt.
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_health_events(
# MAGIC   -- If event_id is null, the source system is broken — stop immediately
# MAGIC   CONSTRAINT valid_event_id
# MAGIC     EXPECT (event_id IS NOT NULL)
# MAGIC     ON VIOLATION FAIL UPDATE,
# MAGIC
# MAGIC   -- Severity must be one of the known enum values
# MAGIC   CONSTRAINT valid_severity
# MAGIC     EXPECT (severity IN ('info', 'warning', 'critical'))
# MAGIC     ON VIOLATION FAIL UPDATE
# MAGIC )
# MAGIC AS SELECT * FROM STREAM(anicholls.dgx.gpu_health_events);
# MAGIC ```
# MAGIC
# MAGIC **When to use:** When a violation indicates a broken upstream system, not just noisy data.
# MAGIC The pipeline transaction rolls back — no partial results are visible to consumers.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Python Expectations
# MAGIC
# MAGIC The Python equivalents use decorators from `pyspark.pipelines` (imported as `dp`).
# MAGIC Stack multiple decorators on a single function to apply several rules.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # --- Bronze: warn on quality issues, ingest everything ---
# MAGIC @dp.table(
# MAGIC     name="bronze_gpu_telemetry",
# MAGIC     comment="Raw GPU telemetry with quality expectations",
# MAGIC     table_properties={"quality": "bronze"},
# MAGIC )
# MAGIC @dp.expect("valid_gpu_id", "gpu_id IS NOT NULL")
# MAGIC @dp.expect("valid_timestamp", "timestamp IS NOT NULL")
# MAGIC @dp.expect_or_drop(
# MAGIC     "reasonable_utilization",
# MAGIC     "gpu_utilization_pct IS NULL OR (gpu_utilization_pct >= 0 AND gpu_utilization_pct <= 100)"
# MAGIC )
# MAGIC def bronze_gpu_telemetry():
# MAGIC     return spark.readStream.table("anicholls.dgx.gpu_telemetry")
# MAGIC
# MAGIC
# MAGIC # --- Silver: drop rows that fail quality checks ---
# MAGIC @dp.table(
# MAGIC     name="silver_telemetry",
# MAGIC     comment="Cleaned GPU telemetry",
# MAGIC     table_properties={"quality": "silver"},
# MAGIC )
# MAGIC @dp.expect_or_drop("valid_temperature", "temperature_celsius BETWEEN -10 AND 100")
# MAGIC @dp.expect_or_drop("valid_power", "power_draw_watts > 0")
# MAGIC def silver_telemetry():
# MAGIC     return (
# MAGIC         spark.readStream.table("bronze_gpu_telemetry")
# MAGIC         .filter(F.col("gpu_utilization_pct").isNotNull())
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # --- Fail the pipeline if critical invariants are violated ---
# MAGIC @dp.table(
# MAGIC     name="bronze_health_events",
# MAGIC     comment="Health events — fail on broken invariants",
# MAGIC     table_properties={"quality": "bronze"},
# MAGIC )
# MAGIC @dp.expect_or_fail("valid_event_id", "event_id IS NOT NULL")
# MAGIC @dp.expect_or_fail("valid_severity", "severity IN ('info', 'warning', 'critical')")
# MAGIC def bronze_health_events():
# MAGIC     return spark.readStream.table("anicholls.dgx.gpu_health_events")
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Grouped Expectations
# MAGIC
# MAGIC When you have many related rules, define them as a dictionary and apply them with
# MAGIC `@dp.expect_all`, `@dp.expect_all_or_drop`, or `@dp.expect_all_or_fail`.
# MAGIC This keeps the decorator stack clean and makes rules easy to reuse across tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC # Define a reusable set of telemetry quality rules
# MAGIC telemetry_quality_rules = {
# MAGIC     "non_null_gpu_id":      "gpu_id IS NOT NULL",
# MAGIC     "non_null_timestamp":   "timestamp IS NOT NULL",
# MAGIC     "valid_utilization":    "gpu_utilization_pct BETWEEN 0 AND 100",
# MAGIC     "valid_temperature":    "temperature_celsius BETWEEN -10 AND 100",
# MAGIC     "positive_power":       "power_draw_watts > 0",
# MAGIC     "valid_fan_speed":      "fan_speed_rpm BETWEEN 0 AND 10000",
# MAGIC }
# MAGIC
# MAGIC # Apply all rules at once — warn on violations
# MAGIC @dp.table(name="bronze_telemetry_monitored")
# MAGIC @dp.expect_all(telemetry_quality_rules)
# MAGIC def bronze_telemetry_monitored():
# MAGIC     return spark.readStream.table("anicholls.dgx.gpu_telemetry")
# MAGIC
# MAGIC # Same rules, but drop violating rows
# MAGIC @dp.table(name="silver_telemetry_strict")
# MAGIC @dp.expect_all_or_drop(telemetry_quality_rules)
# MAGIC def silver_telemetry_strict():
# MAGIC     return spark.readStream.table("bronze_telemetry_monitored")
# MAGIC ```
# MAGIC
# MAGIC **Tip:** Define your quality rules as module-level constants so they're reusable across
# MAGIC multiple tables and testable outside the pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Monitoring Expectation Results
# MAGIC
# MAGIC Every expectation evaluation is recorded in the pipeline's **event log**. You can query
# MAGIC this from Databricks SQL or a notebook to build quality dashboards and alerts.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Query the event log for expectation metrics
# MAGIC
# MAGIC Replace `<pipeline_id>` with your actual pipeline ID. The event log stores one row per
# MAGIC expectation per update, with `passed_records` and `failed_records` counts.
# MAGIC
# MAGIC ```sql
# MAGIC -- Expectation results from the most recent pipeline update
# MAGIC SELECT
# MAGIC   details:flow_name AS table_name,
# MAGIC   details:expectation.name AS expectation_name,
# MAGIC   details:expectation.dataset AS dataset,
# MAGIC   details:expectation.passed_records AS passed,
# MAGIC   details:expectation.failed_records AS failed,
# MAGIC   ROUND(
# MAGIC     details:expectation.failed_records /
# MAGIC     (details:expectation.passed_records + details:expectation.failed_records) * 100,
# MAGIC     2
# MAGIC   ) AS failure_rate_pct,
# MAGIC   timestamp
# MAGIC FROM event_log(TABLE(anicholls.dgx_pipelines.bronze_gpu_telemetry))
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC   AND details:expectation IS NOT NULL
# MAGIC ORDER BY timestamp DESC
# MAGIC ```
# MAGIC
# MAGIC **What to look for:**
# MAGIC - Sudden spikes in `failure_rate_pct` may indicate an upstream data source issue
# MAGIC - Consistent low-level failures in bronze are normal (noisy data); failures in gold are not
# MAGIC - Trend the failure rate over time to distinguish noise from degradation

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Quarantine Pattern
# MAGIC
# MAGIC Sometimes you don't want to drop bad rows — you want to route them to a separate
# MAGIC **quarantine table** for investigation. This pattern uses expectations to tag rows, then
# MAGIC splits them into "clean" and "quarantine" streams.

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL quarantine pattern
# MAGIC
# MAGIC ```sql
# MAGIC -- Step 1: Ingest everything with EXPECT (warn only) — tag but don't drop
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_telemetry_tagged(
# MAGIC   CONSTRAINT valid_temperature EXPECT (temperature_celsius BETWEEN -10 AND 100),
# MAGIC   CONSTRAINT valid_power EXPECT (power_draw_watts > 0),
# MAGIC   CONSTRAINT non_null_utilization EXPECT (gpu_utilization_pct IS NOT NULL)
# MAGIC )
# MAGIC AS SELECT * FROM STREAM(anicholls.dgx.gpu_telemetry);
# MAGIC
# MAGIC -- Step 2: Clean stream — only rows that pass all quality checks
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_telemetry_clean
# MAGIC AS
# MAGIC SELECT * FROM STREAM(bronze_telemetry_tagged)
# MAGIC WHERE temperature_celsius BETWEEN -10 AND 100
# MAGIC   AND power_draw_watts > 0
# MAGIC   AND gpu_utilization_pct IS NOT NULL;
# MAGIC
# MAGIC -- Step 3: Quarantine stream — rows that failed at least one check
# MAGIC CREATE OR REFRESH STREAMING TABLE quarantine_telemetry
# MAGIC AS
# MAGIC SELECT *, current_timestamp() AS quarantined_at
# MAGIC FROM STREAM(bronze_telemetry_tagged)
# MAGIC WHERE temperature_celsius NOT BETWEEN -10 AND 100
# MAGIC    OR power_draw_watts <= 0
# MAGIC    OR power_draw_watts IS NULL
# MAGIC    OR gpu_utilization_pct IS NULL;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Python quarantine pattern
# MAGIC
# MAGIC ```python
# MAGIC @dp.table(name="bronze_telemetry_tagged")
# MAGIC @dp.expect("valid_temperature", "temperature_celsius BETWEEN -10 AND 100")
# MAGIC @dp.expect("valid_power", "power_draw_watts > 0")
# MAGIC @dp.expect("non_null_utilization", "gpu_utilization_pct IS NOT NULL")
# MAGIC def bronze_telemetry_tagged():
# MAGIC     return spark.readStream.table("anicholls.dgx.gpu_telemetry")
# MAGIC
# MAGIC
# MAGIC @dp.table(name="silver_telemetry_clean")
# MAGIC def silver_telemetry_clean():
# MAGIC     return (
# MAGIC         spark.readStream.table("bronze_telemetry_tagged")
# MAGIC         .filter(F.col("temperature_celsius").between(-10, 100))
# MAGIC         .filter(F.col("power_draw_watts") > 0)
# MAGIC         .filter(F.col("gpu_utilization_pct").isNotNull())
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @dp.table(name="quarantine_telemetry")
# MAGIC def quarantine_telemetry():
# MAGIC     return (
# MAGIC         spark.readStream.table("bronze_telemetry_tagged")
# MAGIC         .filter(
# MAGIC             ~F.col("temperature_celsius").between(-10, 100)
# MAGIC             | (F.col("power_draw_watts") <= 0)
# MAGIC             | F.col("power_draw_watts").isNull()
# MAGIC             | F.col("gpu_utilization_pct").isNull()
# MAGIC         )
# MAGIC         .withColumn("quarantined_at", F.current_timestamp())
# MAGIC     )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** The quarantine pattern is valuable for the Fleet Intelligence team's use case — GPU
# MAGIC telemetry from thousands of nodes will inevitably include sensor glitches, late-arriving data,
# MAGIC and corrupted payloads. Routing these to a quarantine table (rather than dropping them)
# MAGIC preserves evidence for root cause analysis. The quarantine table can feed alerts or
# MAGIC periodic review workflows.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Concept | SQL | Python | When to Use |
# MAGIC |---------|-----|--------|-------------|
# MAGIC | Warn | `EXPECT (expr)` | `@dp.expect("name", "expr")` | Bronze: monitor without blocking |
# MAGIC | Drop | `EXPECT (expr) ON VIOLATION DROP ROW` | `@dp.expect_or_drop("name", "expr")` | Silver: remove noisy data |
# MAGIC | Fail | `EXPECT (expr) ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail("name", "expr")` | Invariants: halt on broken contracts |
# MAGIC | Group | Multiple `CONSTRAINT` clauses | `@dp.expect_all({...})` | Reusable rule sets across tables |
# MAGIC | Monitor | `event_log()` system function | Same | Track quality trends over time |
# MAGIC | Quarantine | Split into clean + quarantine streams | Same | Preserve bad data for investigation |
