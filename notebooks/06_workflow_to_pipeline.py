# Databricks notebook source
# MAGIC %md
# MAGIC # From Lakeflow Jobs to Spark Declarative Pipelines
# MAGIC
# MAGIC This notebook shows a common migration path: starting with a multi-task **Lakeflow Job**
# MAGIC that manually orchestrates bronze/silver/gold layers, then converting it to a
# MAGIC **Spark Declarative Pipeline** that handles orchestration, data quality, and lineage
# MAGIC automatically.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | The "Before" — A Multi-Task Workflow |
# MAGIC | **2** | Pain Points of Manual Orchestration |
# MAGIC | **3** | The "After" — Spark Declarative Pipeline |
# MAGIC | **4** | Side-by-Side Comparison |
# MAGIC | **5** | DABs Configuration for Both Approaches |
# MAGIC | **6** | When to Use Which |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~45 minutes &nbsp;|&nbsp; **Mode:** Reference walkthrough

# COMMAND ----------

CATALOG = "anicholls"
SCHEMA = "dgx"

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. The "Before" — A Multi-Task Lakeflow Job
# MAGIC
# MAGIC Imagine the GPU fleet telemetry pipeline built as separate notebook tasks orchestrated
# MAGIC by a Lakeflow Job. Each task is an independent notebook that reads from the previous
# MAGIC layer's output and writes to the next.
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐     ┌──────────────┐
# MAGIC │  Task 1: Bronze  │────▶│  Task 2: Silver  │────▶│  Task 3: Gold   │────▶│ Task 4: DQ   │
# MAGIC │  Ingestion       │     │  Cleaning        │     │  Aggregation    │     │ Validation   │
# MAGIC └─────────────────┘     └─────────────────┘     └─────────────────┘     └──────────────┘
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 1: Bronze Ingestion
# MAGIC
# MAGIC Read from source tables and write raw data into bronze Delta tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This would be a standalone notebook: bronze_ingestion.sql
# MAGIC -- In a real workflow, you'd use Auto Loader or incremental reads here
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS anicholls.dgx_workflow_lab;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.bronze_gpu_telemetry
# MAGIC AS SELECT * FROM anicholls.dgx.gpu_telemetry;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.bronze_health_events
# MAGIC AS SELECT * FROM anicholls.dgx.gpu_health_events;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.bronze_job_runs
# MAGIC AS SELECT * FROM anicholls.dgx.job_runs;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 2: Silver Cleaning & Enrichment
# MAGIC
# MAGIC Read bronze, apply quality filters, join with inventory, write silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This would be a standalone notebook: silver_cleaning.sql
# MAGIC
# MAGIC -- Clean telemetry: filter sensor glitches and nulls, enrich with inventory
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.silver_telemetry AS
# MAGIC SELECT DISTINCT
# MAGIC   t.*,
# MAGIC   c.gpu_model,
# MAGIC   c.region,
# MAGIC   c.customer_id
# MAGIC FROM anicholls.dgx_workflow_lab.bronze_gpu_telemetry t
# MAGIC LEFT JOIN anicholls.dgx.cluster_inventory c ON t.cluster_id = c.cluster_id
# MAGIC WHERE t.gpu_utilization_pct IS NOT NULL
# MAGIC   AND t.temperature_celsius BETWEEN -10 AND 100
# MAGIC   AND t.power_draw_watts > 0;
# MAGIC
# MAGIC -- Enrich health events with inventory metadata and resolution time
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.silver_health_events AS
# MAGIC SELECT
# MAGIC   e.*,
# MAGIC   c.gpu_model,
# MAGIC   c.region,
# MAGIC   c.customer_id,
# MAGIC   ROUND((unix_timestamp(e.resolved_at) - unix_timestamp(e.timestamp)) / 60, 2) AS time_to_resolve_min,
# MAGIC   e.resolved_at IS NOT NULL AS is_resolved
# MAGIC FROM anicholls.dgx_workflow_lab.bronze_health_events e
# MAGIC LEFT JOIN anicholls.dgx.cluster_inventory c ON e.cluster_id = c.cluster_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 3: Gold Aggregation
# MAGIC
# MAGIC Build business-level metrics from silver tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This would be a standalone notebook: gold_aggregation.sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_workflow_lab.gold_fleet_health_hourly AS
# MAGIC SELECT
# MAGIC   date_trunc('hour', timestamp) AS hour,
# MAGIC   cluster_id,
# MAGIC   cloud_provider,
# MAGIC   gpu_model,
# MAGIC   region,
# MAGIC   COUNT(*) AS reading_count,
# MAGIC   ROUND(AVG(gpu_utilization_pct), 2) AS avg_gpu_util,
# MAGIC   ROUND(AVG(temperature_celsius), 2) AS avg_temp_c,
# MAGIC   ROUND(MAX(temperature_celsius), 2) AS max_temp_c
# MAGIC FROM anicholls.dgx_workflow_lab.silver_telemetry
# MAGIC GROUP BY 1, 2, 3, 4, 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Task 4: Data Quality Validation
# MAGIC
# MAGIC A final task that checks the output tables for quality issues. If any check fails,
# MAGIC the workflow fails — but only after all upstream work has already been written.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This would be a standalone notebook: dq_validation.sql
# MAGIC -- Check row count and null rate in gold table
# MAGIC
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   SUM(CASE WHEN avg_gpu_util IS NULL THEN 1 ELSE 0 END) AS null_count,
# MAGIC   ROUND(SUM(CASE WHEN avg_gpu_util IS NULL THEN 1 ELSE 0 END) / COUNT(*) * 100, 4) AS null_rate_pct
# MAGIC FROM anicholls.dgx_workflow_lab.gold_fleet_health_hourly

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Pain Points of Manual Orchestration
# MAGIC
# MAGIC | Problem | Impact |
# MAGIC |---------|--------|
# MAGIC | **No built-in data quality** | Validation happens after writes — bad data reaches consumers before checks run |
# MAGIC | **Manual dependency management** | Task ordering is hand-wired; adding a new table means updating the DAG manually |
# MAGIC | **No lineage** | Unity Catalog can track table-to-table lineage, but the job DAG itself doesn't expose column-level lineage |
# MAGIC | **No incremental processing** | Each run re-reads and overwrites everything (without custom watermark logic) |
# MAGIC | **Verbose retry logic** | Each task needs its own retry config; a transient failure in task 2 doesn't automatically retry just task 2 |
# MAGIC | **Code duplication** | The same join-with-inventory pattern appears in every silver notebook |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. The "After" — Spark Declarative Pipeline
# MAGIC
# MAGIC The equivalent pipeline replaces all four tasks with a single SQL or Python file.
# MAGIC See `pipelines/gpu_fleet_pipeline_sql.sql` and `pipelines/gpu_fleet_pipeline_python.py`
# MAGIC for the full implementations. Here's the SQL version in condensed form:
# MAGIC
# MAGIC ```sql
# MAGIC -- Bronze: streaming ingestion with quality expectations
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry(
# MAGIC   CONSTRAINT valid_gpu_id EXPECT (gpu_id IS NOT NULL),
# MAGIC   CONSTRAINT valid_timestamp EXPECT (timestamp IS NOT NULL),
# MAGIC   CONSTRAINT reasonable_utilization
# MAGIC     EXPECT (gpu_utilization_pct IS NULL OR gpu_utilization_pct BETWEEN 0 AND 100)
# MAGIC     ON VIOLATION DROP ROW
# MAGIC )
# MAGIC AS SELECT * FROM STREAM(anicholls.dgx.gpu_telemetry);
# MAGIC
# MAGIC -- Silver: clean and enrich (the pipeline resolves dependencies automatically)
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_telemetry(
# MAGIC   CONSTRAINT valid_temperature
# MAGIC     EXPECT (temperature_celsius BETWEEN -10 AND 100) ON VIOLATION DROP ROW,
# MAGIC   CONSTRAINT valid_power
# MAGIC     EXPECT (power_draw_watts > 0) ON VIOLATION DROP ROW
# MAGIC )
# MAGIC AS
# MAGIC SELECT * FROM STREAM(bronze_gpu_telemetry)
# MAGIC WHERE gpu_utilization_pct IS NOT NULL;
# MAGIC
# MAGIC -- Gold: aggregated view (materialized view, auto-refreshed)
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold_fleet_health_hourly
# MAGIC AS
# MAGIC SELECT
# MAGIC   date_trunc('hour', timestamp) AS hour,
# MAGIC   cluster_id, cloud_provider, gpu_model, region,
# MAGIC   COUNT(*) AS reading_count,
# MAGIC   ROUND(AVG(gpu_utilization_pct), 2) AS avg_gpu_util,
# MAGIC   ROUND(AVG(temperature_celsius), 2) AS avg_temp_c
# MAGIC FROM silver_telemetry_enriched
# MAGIC GROUP BY 1, 2, 3, 4, 5;
# MAGIC ```
# MAGIC
# MAGIC **No task ordering, no manual DQ scripts, no retry config.** The pipeline framework
# MAGIC resolves dependencies from the SQL references, applies expectations inline, and handles
# MAGIC incremental processing automatically.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Side-by-Side Comparison
# MAGIC
# MAGIC | Dimension | Multi-Task Workflow | Spark Declarative Pipeline |
# MAGIC |-----------|--------------------|-----------------------------|
# MAGIC | **Data quality** | Separate validation task (runs after writes) | Inline expectations (enforced during writes) |
# MAGIC | **Dependency management** | Manual task ordering in job config | Auto-resolved from table references |
# MAGIC | **Incremental processing** | Requires custom watermark logic | Built-in via `STREAM()` / `readStream` |
# MAGIC | **Lineage** | Table-level only | Column-level lineage in Unity Catalog |
# MAGIC | **Error handling** | Per-task retry config | Pipeline-level retry with automatic rollback |
# MAGIC | **Code volume** | 4 notebooks (~120 lines total) | 1 SQL file (~80 lines) |
# MAGIC | **Streaming support** | Manual structured streaming setup | Native — just use `STREAM()` |
# MAGIC | **Monitoring** | Custom logging | Built-in event log with expectation metrics |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. DABs Configuration for Both Approaches
# MAGIC
# MAGIC ### Lakeflow Job (multi-task workflow)
# MAGIC
# MAGIC ```yaml
# MAGIC # databricks.yml — workflow approach
# MAGIC resources:
# MAGIC   jobs:
# MAGIC     gpu_fleet_workflow:
# MAGIC       name: "GPU Fleet Telemetry Workflow"
# MAGIC       schedule:
# MAGIC         quartz_cron_expression: "0 0 * * * ?"  # hourly
# MAGIC         timezone_id: "UTC"
# MAGIC       tasks:
# MAGIC         - task_key: bronze_ingestion
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/bronze_ingestion
# MAGIC           existing_cluster_id: ${var.cluster_id}
# MAGIC
# MAGIC         - task_key: silver_cleaning
# MAGIC           depends_on:
# MAGIC             - task_key: bronze_ingestion
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/silver_cleaning
# MAGIC           existing_cluster_id: ${var.cluster_id}
# MAGIC
# MAGIC         - task_key: gold_aggregation
# MAGIC           depends_on:
# MAGIC             - task_key: silver_cleaning
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/gold_aggregation
# MAGIC           existing_cluster_id: ${var.cluster_id}
# MAGIC
# MAGIC         - task_key: dq_validation
# MAGIC           depends_on:
# MAGIC             - task_key: gold_aggregation
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/dq_validation
# MAGIC           existing_cluster_id: ${var.cluster_id}
# MAGIC ```
# MAGIC
# MAGIC ### Spark Declarative Pipeline
# MAGIC
# MAGIC ```yaml
# MAGIC # databricks.yml — pipeline approach
# MAGIC resources:
# MAGIC   pipelines:
# MAGIC     gpu_fleet_pipeline:
# MAGIC       name: "GPU Fleet Telemetry Pipeline"
# MAGIC       target: "anicholls.dgx_pipelines"
# MAGIC       continuous: false
# MAGIC       development: true
# MAGIC       libraries:
# MAGIC         - notebook:
# MAGIC             path: pipelines/gpu_fleet_pipeline_sql.sql
# MAGIC       configuration:
# MAGIC         catalog: "anicholls"
# MAGIC         schema: "dgx"
# MAGIC ```
# MAGIC
# MAGIC The pipeline configuration is dramatically simpler — no task ordering, no dependency
# MAGIC declarations, no cluster assignment per task.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. When to Use Which
# MAGIC
# MAGIC **Use a Spark Declarative Pipeline when:**
# MAGIC - Your workflow is data-centric (reads -> transforms -> writes)
# MAGIC - You want built-in data quality expectations
# MAGIC - You need incremental/streaming processing
# MAGIC - Column-level lineage matters for governance
# MAGIC - The pipeline is primarily SQL or PySpark
# MAGIC
# MAGIC **Use a Lakeflow Job when:**
# MAGIC - You need heterogeneous tasks (notebooks, JARs, dbt, SQL alerts, Python scripts)
# MAGIC - Complex branching logic (if-else, conditional paths)
# MAGIC - Non-data tasks in the DAG (notifications, API calls, model deployment)
# MAGIC - You need per-task compute isolation (different cluster sizes per task)
# MAGIC - Integration with external systems that require procedural orchestration
# MAGIC
# MAGIC **The Fleet Intelligence team's reality:** Their core telemetry pipeline (bronze -> silver -> gold) is
# MAGIC a natural fit for a Spark Declarative Pipeline. But the broader Fleet Intelligence workflow — which
# MAGIC includes API calls to CSP providers, alert routing, and dashboard refresh — benefits from
# MAGIC a Lakeflow Job that includes the pipeline as one task among many.

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** The best architecture often combines both — a Spark Declarative
# MAGIC Pipeline for the data transformation core, embedded as a single task inside a Lakeflow
# MAGIC Job that handles the surrounding orchestration (alerts, notifications, external API calls).
# MAGIC This is how Fleet Intelligence's Reactor workflow (Surface -> Prove -> Refine -> Xpose) maps naturally
# MAGIC to a multi-task job where the "Surface" and "Refine" stages are pipeline tasks.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cleanup (uncomment to drop the lab schema)
# MAGIC -- DROP SCHEMA IF EXISTS anicholls.dgx_workflow_lab CASCADE

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Appendix: PySpark Version of the Workflow Tasks
# MAGIC
# MAGIC If the team prefers Python over SQL for their workflow tasks, here is the equivalent
# MAGIC PySpark code. The logic is identical — the only difference is the language.

# COMMAND ----------

# -- PySpark equivalent of the four workflow tasks above --
# -- Uncomment to run instead of the SQL cells --

# from pyspark.sql import functions as F
#
# # ---- Task 1: Bronze Ingestion ----
# spark.sql("CREATE SCHEMA IF NOT EXISTS anicholls.dgx_workflow_lab")
#
# spark.table("anicholls.dgx.gpu_telemetry") \
#     .write.mode("overwrite").saveAsTable("anicholls.dgx_workflow_lab.bronze_gpu_telemetry")
# spark.table("anicholls.dgx.gpu_health_events") \
#     .write.mode("overwrite").saveAsTable("anicholls.dgx_workflow_lab.bronze_health_events")
# spark.table("anicholls.dgx.job_runs") \
#     .write.mode("overwrite").saveAsTable("anicholls.dgx_workflow_lab.bronze_job_runs")
#
# # ---- Task 2: Silver Cleaning & Enrichment ----
# inventory_df = spark.table("anicholls.dgx.cluster_inventory")
#
# clean_telemetry = (
#     spark.table("anicholls.dgx_workflow_lab.bronze_gpu_telemetry")
#     .dropDuplicates(["gpu_id", "timestamp"])
#     .filter(F.col("gpu_utilization_pct").isNotNull())
#     .filter(F.col("temperature_celsius").between(-10, 100))
#     .filter(F.col("power_draw_watts") > 0)
# )
#
# silver_telemetry = clean_telemetry.join(
#     inventory_df.select("cluster_id", "gpu_model", "region", "customer_id"),
#     on="cluster_id",
#     how="left",
# )
# silver_telemetry.write.mode("overwrite") \
#     .saveAsTable("anicholls.dgx_workflow_lab.silver_telemetry")
#
# silver_health = (
#     spark.table("anicholls.dgx_workflow_lab.bronze_health_events")
#     .join(
#         inventory_df.select("cluster_id", "gpu_model", "region", "customer_id"),
#         on="cluster_id",
#         how="left",
#     )
#     .withColumn(
#         "time_to_resolve_min",
#         F.round((F.unix_timestamp("resolved_at") - F.unix_timestamp("timestamp")) / 60, 2),
#     )
#     .withColumn("is_resolved", F.col("resolved_at").isNotNull())
# )
# silver_health.write.mode("overwrite") \
#     .saveAsTable("anicholls.dgx_workflow_lab.silver_health_events")
#
# # ---- Task 3: Gold Aggregation ----
# hourly_health = (
#     spark.table("anicholls.dgx_workflow_lab.silver_telemetry")
#     .withColumn("hour", F.date_trunc("hour", "timestamp"))
#     .groupBy("hour", "cluster_id", "cloud_provider", "gpu_model", "region")
#     .agg(
#         F.count("*").alias("reading_count"),
#         F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_gpu_util"),
#         F.round(F.avg("temperature_celsius"), 2).alias("avg_temp_c"),
#         F.round(F.max("temperature_celsius"), 2).alias("max_temp_c"),
#     )
# )
# hourly_health.write.mode("overwrite") \
#     .saveAsTable("anicholls.dgx_workflow_lab.gold_fleet_health_hourly")
#
# # ---- Task 4: Data Quality Validation ----
# gold_count = spark.table("anicholls.dgx_workflow_lab.gold_fleet_health_hourly").count()
# assert gold_count > 0, "Gold table is empty!"
#
# null_count = (
#     spark.table("anicholls.dgx_workflow_lab.gold_fleet_health_hourly")
#     .filter(F.col("avg_gpu_util").isNull())
#     .count()
# )
# null_rate = null_count / gold_count * 100
# assert null_rate < 1.0, f"Null rate is {null_rate:.2f}% — exceeds 1%"
# print(f"DQ passed: {gold_count:,} rows, {null_rate:.4f}% null rate")
