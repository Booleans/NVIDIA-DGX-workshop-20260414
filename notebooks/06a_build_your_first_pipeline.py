# Databricks notebook source
# MAGIC %md
# MAGIC # Hands-On Lab: Build Your First Spark Declarative Pipeline
# MAGIC
# MAGIC In this lab you will build a GPU fleet observability pipeline from scratch, one layer at
# MAGIC a time. By the end you'll have a working medallion pipeline with streaming ingestion,
# MAGIC data quality expectations, enrichment joins, and gold-layer aggregations.
# MAGIC
# MAGIC | Step | What You Build | Concepts Introduced |
# MAGIC |------|----------------|---------------------|
# MAGIC | **1** | Setup — create a pipeline in the workspace | Lakeflow Editor, pipeline settings |
# MAGIC | **2** | Bronze — ingest raw telemetry | `CREATE OR REFRESH STREAMING TABLE`, `STREAM()` |
# MAGIC | **3** | Silver — clean and filter | Chained streaming tables, `WHERE` filters |
# MAGIC | **4** | Expectations — add data quality rules | `EXPECT`, `ON VIOLATION DROP ROW`, `ON VIOLATION FAIL UPDATE` |
# MAGIC | **5** | Enrichment — join with inventory | `CREATE OR REFRESH MATERIALIZED VIEW`, `LEFT JOIN` |
# MAGIC | **6** | Gold — business aggregations | Materialized views, `GROUP BY`, window functions |
# MAGIC | **7** | Python API — rewrite in Python | `pyspark.pipelines`, `@dp.table`, `@dp.materialized_view` |
# MAGIC | **8** | Deploy with DABs | `databricks.yml` pipeline resource |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~75 minutes &nbsp;|&nbsp; **Mode:** Hands-on lab
# MAGIC
# MAGIC **How this lab works:** This notebook is your **guide**. You'll read each step here, then
# MAGIC switch to the **Lakeflow Editor** to write pipeline code. After each pipeline run, come back
# MAGIC here to run verification queries that confirm your pipeline produced the right output.
# MAGIC
# MAGIC Reference solutions for every step are in `pipelines/lab/`.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 1: Create Your Pipeline
# MAGIC
# MAGIC ### Option A: Lakeflow Editor (recommended for this lab)
# MAGIC
# MAGIC 1. In the sidebar, click **Workflows** > **Spark Declarative Pipelines**
# MAGIC 2. Click **Create pipeline**
# MAGIC 3. Configure:
# MAGIC    - **Pipeline name:** `GPU Fleet Lab - <your name>`
# MAGIC    - **Pipeline mode:** Triggered
# MAGIC    - **Destination catalog:** your catalog (matches the `catalog` widget above)
# MAGIC    - **Destination schema:** your lab schema (matches the `lab_schema` widget above)
# MAGIC 4. Under **Advanced** > **Configuration**, add two key-value pairs:
# MAGIC    - `source_catalog` = your catalog (e.g. `anicholls`)
# MAGIC    - `source_schema` = the schema with the raw GPU data (e.g. `dgx`)
# MAGIC 5. Click **Create**
# MAGIC 6. The Lakeflow Editor opens — this is where you'll write your pipeline code
# MAGIC
# MAGIC ### Option B: Via the API / DABs (covered in Step 8)
# MAGIC
# MAGIC You can also define the pipeline in a `databricks.yml` bundle. We'll cover that at the end.
# MAGIC
# MAGIC ### Key settings to understand
# MAGIC
# MAGIC | Setting | Value | Why |
# MAGIC |---------|-------|-----|
# MAGIC | **Pipeline mode** | Triggered | Runs on-demand or on a schedule (not continuously) |
# MAGIC | **Destination catalog** | Your catalog | All tables are published to Unity Catalog |
# MAGIC | **Destination schema** | Your lab schema | Isolates your lab output from the real pipeline |
# MAGIC | **Development mode** | On (default) | Reuses clusters between runs for faster iteration |
# MAGIC | **Configuration: `source_catalog`** | Your catalog | Pipeline code references this to find source data |
# MAGIC | **Configuration: `source_schema`** | Your source schema | Pipeline code references this to find source data |
# MAGIC
# MAGIC **Instructor Note:** Development mode keeps the cluster running between runs, which
# MAGIC dramatically speeds up iteration during the lab. In production you'd turn it off so the
# MAGIC cluster terminates after each run, saving cost.

# COMMAND ----------

# -- Configure these for your environment --
dbutils.widgets.text("catalog", "anicholls", "Catalog")
dbutils.widgets.text("lab_schema", "dgx_lab", "Lab Schema (pipeline destination)")
dbutils.widgets.text("source_schema", "dgx", "Source Schema (where raw data lives)")

CATALOG = dbutils.widgets.get("catalog")
LAB_SCHEMA = dbutils.widgets.get("lab_schema")
SOURCE_SCHEMA = dbutils.widgets.get("source_schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 2: Bronze — Ingest Raw Telemetry
# MAGIC
# MAGIC Your first pipeline table. In the Lakeflow Editor, create a new SQL file and add the
# MAGIC following code.
# MAGIC
# MAGIC ### What to write in the Lakeflow Editor
# MAGIC
# MAGIC ```sql
# MAGIC -- Bronze: ingest raw GPU telemetry as a streaming table.
# MAGIC -- STREAM() enables incremental processing — only new rows are read on each run.
# MAGIC -- ${source_catalog} and ${source_schema} come from the pipeline configuration
# MAGIC -- you set in Step 1.
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry
# MAGIC COMMENT 'Raw GPU telemetry ingested incrementally from the source table'
# MAGIC TBLPROPERTIES ('quality' = 'bronze')
# MAGIC AS SELECT * FROM STREAM(${source_catalog}.${source_schema}.gpu_telemetry);
# MAGIC ```
# MAGIC
# MAGIC ### Key concepts
# MAGIC
# MAGIC - **`CREATE OR REFRESH STREAMING TABLE`** — Defines a table that processes data
# MAGIC   incrementally. On the first run it reads all existing data. On subsequent runs it only
# MAGIC   reads new rows that arrived since the last run.
# MAGIC
# MAGIC - **`STREAM()`** — Wraps a source table to read it as a stream. Without this wrapper,
# MAGIC   the table would be read as a batch (all rows every time).
# MAGIC
# MAGIC - **`${source_catalog}.${source_schema}`** — Pipeline configuration parameters. The values
# MAGIC   come from the key-value pairs you added in Step 1. This keeps your pipeline code
# MAGIC   portable — change the config to point at a different catalog/schema without editing code.
# MAGIC
# MAGIC - **`TBLPROPERTIES`** — Metadata tags. The pipeline framework doesn't enforce these, but
# MAGIC   they're useful for documentation and for filtering in the Unity Catalog UI.
# MAGIC
# MAGIC - **No schema specified** — The table inherits the schema from the source. In production
# MAGIC   you might want to pin the schema to catch upstream changes.
# MAGIC
# MAGIC ### Run your pipeline
# MAGIC
# MAGIC Click **Start** in the Lakeflow Editor. Watch the pipeline graph — you should see one
# MAGIC node (`bronze_gpu_telemetry`) go from gray → running → succeeded.
# MAGIC
# MAGIC Then come back here and run the verification cell below.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 2 verification: confirm bronze table has data
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_rows,
# MAGIC   COUNT(DISTINCT cluster_id) AS distinct_clusters,
# MAGIC   COUNT(DISTINCT gpu_id) AS distinct_gpus,
# MAGIC   MIN(timestamp) AS earliest,
# MAGIC   MAX(timestamp) AS latest
# MAGIC FROM ${catalog}.${lab_schema}.bronze_gpu_telemetry

# COMMAND ----------

# MAGIC %md
# MAGIC You should see ~2.2M rows, 50 clusters, and timestamps spanning 3 days.
# MAGIC If the table doesn't exist yet, make sure your pipeline ran successfully and the
# MAGIC destination schema matches the `lab_schema` widget value above.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 3: Silver — Clean and Filter
# MAGIC
# MAGIC Now add a silver table that reads from your bronze table and applies basic cleaning.
# MAGIC Add this **below** your bronze definition in the same SQL file.
# MAGIC
# MAGIC ### What to write
# MAGIC
# MAGIC ```sql
# MAGIC -- Silver: clean telemetry by removing nulls and out-of-range readings.
# MAGIC -- This table reads from bronze_gpu_telemetry — the pipeline resolves the
# MAGIC -- dependency automatically from the table reference.
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_telemetry
# MAGIC COMMENT 'Cleaned GPU telemetry — null utilization and sensor glitches removed'
# MAGIC TBLPROPERTIES ('quality' = 'silver')
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM STREAM(bronze_gpu_telemetry)
# MAGIC WHERE gpu_utilization_pct IS NOT NULL
# MAGIC   AND temperature_celsius BETWEEN -10 AND 100
# MAGIC   AND power_draw_watts > 0;
# MAGIC ```
# MAGIC
# MAGIC ### Key concepts
# MAGIC
# MAGIC - **Dependency resolution** — Notice we wrote `STREAM(bronze_gpu_telemetry)`, not
# MAGIC   the fully-qualified catalog.schema.table name. Inside a pipeline, you can reference
# MAGIC   other pipeline tables by their short name. The framework resolves the dependency
# MAGIC   automatically and runs tables in the correct order.
# MAGIC
# MAGIC - **Streaming from streaming** — Silver reads from bronze as a stream, so it also
# MAGIC   processes only new data incrementally. Changes flow through the layers automatically.
# MAGIC
# MAGIC - **Filtering in the SELECT** — The `WHERE` clause removes rows with null utilization,
# MAGIC   temperatures outside the plausible range, and non-positive power readings.
# MAGIC
# MAGIC ### Run your pipeline
# MAGIC
# MAGIC Click **Start** again. This time you'll see two nodes in the pipeline graph, with an
# MAGIC arrow from bronze to silver showing the dependency.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 3 verification: confirm silver table has fewer rows than bronze
# MAGIC SELECT
# MAGIC   'bronze' AS layer,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM ${catalog}.${lab_schema}.bronze_gpu_telemetry
# MAGIC UNION ALL
# MAGIC SELECT
# MAGIC   'silver' AS layer,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM ${catalog}.${lab_schema}.silver_telemetry

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: no invalid readings survived into silver
# MAGIC SELECT
# MAGIC   SUM(CASE WHEN gpu_utilization_pct IS NULL THEN 1 ELSE 0 END) AS null_util_count,
# MAGIC   SUM(CASE WHEN temperature_celsius NOT BETWEEN -10 AND 100 THEN 1 ELSE 0 END) AS bad_temp_count,
# MAGIC   SUM(CASE WHEN power_draw_watts <= 0 THEN 1 ELSE 0 END) AS bad_power_count
# MAGIC FROM ${catalog}.${lab_schema}.silver_telemetry

# COMMAND ----------

# MAGIC %md
# MAGIC All three counts should be **0** — the WHERE clause eliminated those rows.
# MAGIC
# MAGIC Silver should have slightly fewer rows than bronze. The difference represents
# MAGIC sensor glitches, null readings, and instrument errors that were cleaned out.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 4: Add Data Quality Expectations
# MAGIC
# MAGIC The `WHERE` clause in Step 3 works, but it's invisible — you can't see how many rows
# MAGIC were filtered or why. **Expectations** make data quality rules explicit, tracked, and
# MAGIC visible in the pipeline UI.
# MAGIC
# MAGIC Replace your bronze and silver definitions with these versions that include expectations.
# MAGIC
# MAGIC ### What to write
# MAGIC
# MAGIC ```sql
# MAGIC -- Bronze with expectations: ingest everything, but WARN on quality issues.
# MAGIC -- Rows are kept regardless — we just want visibility at the bronze layer.
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze_gpu_telemetry(
# MAGIC   -- Warn if gpu_id is null (we still ingest the row)
# MAGIC   CONSTRAINT valid_gpu_id EXPECT (gpu_id IS NOT NULL),
# MAGIC   -- Warn if timestamp is null
# MAGIC   CONSTRAINT valid_timestamp EXPECT (timestamp IS NOT NULL),
# MAGIC   -- DROP rows where utilization is physically impossible
# MAGIC   CONSTRAINT reasonable_utilization
# MAGIC     EXPECT (gpu_utilization_pct IS NULL OR gpu_utilization_pct BETWEEN 0 AND 100)
# MAGIC     ON VIOLATION DROP ROW
# MAGIC )
# MAGIC COMMENT 'Raw GPU telemetry with quality expectations'
# MAGIC TBLPROPERTIES ('quality' = 'bronze')
# MAGIC AS SELECT * FROM STREAM(${source_catalog}.${source_schema}.gpu_telemetry);
# MAGIC
# MAGIC
# MAGIC -- Silver with expectations: DROP rows that fail quality checks.
# MAGIC -- The expectation metrics (pass/fail counts) appear in the pipeline UI
# MAGIC -- and event log, giving you visibility into how much data is being cleaned.
# MAGIC CREATE OR REFRESH STREAMING TABLE silver_telemetry(
# MAGIC   CONSTRAINT valid_temperature
# MAGIC     EXPECT (temperature_celsius BETWEEN -10 AND 100)
# MAGIC     ON VIOLATION DROP ROW,
# MAGIC   CONSTRAINT valid_power
# MAGIC     EXPECT (power_draw_watts > 0)
# MAGIC     ON VIOLATION DROP ROW
# MAGIC )
# MAGIC COMMENT 'Cleaned GPU telemetry with expectation-based quality enforcement'
# MAGIC TBLPROPERTIES ('quality' = 'silver')
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM STREAM(bronze_gpu_telemetry)
# MAGIC WHERE gpu_utilization_pct IS NOT NULL;
# MAGIC ```
# MAGIC
# MAGIC ### The three expectation modes
# MAGIC
# MAGIC | Mode | SQL Syntax | Behavior |
# MAGIC |------|-----------|----------|
# MAGIC | **Warn** | `EXPECT (expr)` | Keep the row, log a metric |
# MAGIC | **Drop** | `EXPECT (expr) ON VIOLATION DROP ROW` | Remove the row, log a metric |
# MAGIC | **Fail** | `EXPECT (expr) ON VIOLATION FAIL UPDATE` | Halt the pipeline, roll back |
# MAGIC
# MAGIC **Best practice:**
# MAGIC - Bronze: use **Warn** to capture everything while tracking quality
# MAGIC - Silver: use **Drop** to remove bad data before it reaches consumers
# MAGIC - Critical invariants: use **Fail** when a violation means the source is broken
# MAGIC
# MAGIC ### Run and observe
# MAGIC
# MAGIC After the run, click on the `bronze_gpu_telemetry` node in the pipeline graph.
# MAGIC You'll see the **Data Quality** tab showing pass/fail counts for each expectation.
# MAGIC This is the key advantage over plain WHERE filters — built-in observability.

# COMMAND ----------

# MAGIC %md
# MAGIC > **Why not use FAIL everywhere?** Because telemetry data is inherently noisy.
# MAGIC > A single sensor glitch shouldn't halt your pipeline and block all downstream
# MAGIC > consumers. Reserve FAIL for invariants that indicate a broken upstream system —
# MAGIC > like a null event_id in health events.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 5: Enrichment — Join with Cluster Inventory
# MAGIC
# MAGIC Raw telemetry has `cluster_id` but not the GPU model, region, or customer. We need to
# MAGIC join with the `cluster_inventory` dimension table to add that context.
# MAGIC
# MAGIC This introduces **materialized views** — different from streaming tables.
# MAGIC
# MAGIC ### What to write
# MAGIC
# MAGIC ```sql
# MAGIC -- Enriched silver: join telemetry with cluster inventory.
# MAGIC -- This is a MATERIALIZED VIEW, not a streaming table, because the inventory
# MAGIC -- table is a slowly-changing dimension (not a stream).
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW silver_telemetry_enriched
# MAGIC COMMENT 'Telemetry enriched with cluster inventory: GPU model, region, customer'
# MAGIC TBLPROPERTIES ('quality' = 'silver')
# MAGIC AS
# MAGIC SELECT
# MAGIC   t.*,
# MAGIC   c.gpu_model,
# MAGIC   c.region,
# MAGIC   c.customer_id
# MAGIC FROM silver_telemetry t
# MAGIC LEFT JOIN ${source_catalog}.${source_schema}.cluster_inventory c
# MAGIC   ON t.cluster_id = c.cluster_id;
# MAGIC ```
# MAGIC
# MAGIC ### Streaming tables vs. materialized views
# MAGIC
# MAGIC | | Streaming Table | Materialized View |
# MAGIC |-|----------------|-------------------|
# MAGIC | **Processing** | Incremental — only new rows | Full recompute on each run |
# MAGIC | **Source** | Must use `STREAM()` | Regular table references |
# MAGIC | **Use when** | Source is append-only and high volume | Joins with dimensions, aggregations, any non-append logic |
# MAGIC | **Syntax** | `CREATE OR REFRESH STREAMING TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` |
# MAGIC
# MAGIC **Why a materialized view here?** Because we're joining a streaming table (silver_telemetry)
# MAGIC with a dimension table (cluster_inventory). The inventory table may be updated at any time —
# MAGIC a materialized view ensures the join always reflects the latest inventory data.
# MAGIC
# MAGIC ### Run and verify

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 5 verification: confirm enrichment columns are present
# MAGIC SELECT
# MAGIC   cluster_id,
# MAGIC   cloud_provider,
# MAGIC   gpu_model,
# MAGIC   region,
# MAGIC   customer_id,
# MAGIC   gpu_utilization_pct,
# MAGIC   temperature_celsius
# MAGIC FROM ${catalog}.${lab_schema}.silver_telemetry_enriched
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: no telemetry rows were lost in the join (LEFT JOIN preserves all)
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM ${catalog}.${lab_schema}.silver_telemetry) AS silver_count,
# MAGIC   (SELECT COUNT(*) FROM ${catalog}.${lab_schema}.silver_telemetry_enriched) AS enriched_count

# COMMAND ----------

# MAGIC %md
# MAGIC Both counts should match. If `enriched_count` is lower, you may have used `INNER JOIN`
# MAGIC instead of `LEFT JOIN` — which would drop telemetry from clusters not in the inventory.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 6: Gold — Business Aggregations
# MAGIC
# MAGIC The gold layer serves dashboards, reports, and downstream consumers. We'll build an
# MAGIC hourly fleet health summary — the kind of table that powers a GPU monitoring dashboard.
# MAGIC
# MAGIC ### What to write
# MAGIC
# MAGIC ```sql
# MAGIC -- Gold: hourly fleet health metrics per cluster, cloud provider, and GPU model.
# MAGIC -- This powers the fleet health dashboard.
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW gold_fleet_health_hourly
# MAGIC COMMENT 'Hourly fleet health: utilization, temperature, power, and error counts'
# MAGIC TBLPROPERTIES ('quality' = 'gold')
# MAGIC AS
# MAGIC SELECT
# MAGIC   date_trunc('hour', timestamp) AS hour,
# MAGIC   cluster_id,
# MAGIC   cloud_provider,
# MAGIC   gpu_model,
# MAGIC   region,
# MAGIC   COUNT(*) AS reading_count,
# MAGIC   ROUND(AVG(gpu_utilization_pct), 2) AS avg_gpu_util,
# MAGIC   ROUND(PERCENTILE_APPROX(gpu_utilization_pct, 0.95), 2) AS p95_gpu_util,
# MAGIC   ROUND(AVG(memory_utilization_pct), 2) AS avg_mem_util,
# MAGIC   ROUND(AVG(temperature_celsius), 2) AS avg_temp_c,
# MAGIC   ROUND(MAX(temperature_celsius), 2) AS max_temp_c,
# MAGIC   ROUND(SUM(power_draw_watts), 2) AS total_power_watts,
# MAGIC   SUM(ecc_errors_single_bit) AS total_ecc_single,
# MAGIC   SUM(ecc_errors_double_bit) AS total_ecc_double,
# MAGIC   SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS xid_error_count
# MAGIC FROM silver_telemetry_enriched
# MAGIC GROUP BY 1, 2, 3, 4, 5;
# MAGIC ```
# MAGIC
# MAGIC ### What makes this a good gold table
# MAGIC
# MAGIC - **Pre-aggregated** — Dashboard queries hit this table directly, no on-the-fly GROUP BY needed
# MAGIC - **Dimensioned** — Sliceable by hour, cluster, cloud, GPU model, and region
# MAGIC - **Error-aware** — Includes ECC and XID error counts alongside performance metrics
# MAGIC - **Auto-refreshed** — The pipeline keeps it up to date as new telemetry flows in
# MAGIC
# MAGIC ### Run and verify

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 6 verification: check the gold table
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_hourly_buckets,
# MAGIC   COUNT(DISTINCT cluster_id) AS clusters,
# MAGIC   COUNT(DISTINCT gpu_model) AS gpu_models,
# MAGIC   MIN(hour) AS earliest_hour,
# MAGIC   MAX(hour) AS latest_hour
# MAGIC FROM ${catalog}.${lab_schema}.gold_fleet_health_hourly

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample: what does fleet health look like for H100s on AWS?
# MAGIC SELECT
# MAGIC   hour,
# MAGIC   cluster_id,
# MAGIC   reading_count,
# MAGIC   avg_gpu_util,
# MAGIC   p95_gpu_util,
# MAGIC   avg_temp_c,
# MAGIC   max_temp_c,
# MAGIC   total_ecc_single,
# MAGIC   xid_error_count
# MAGIC FROM ${catalog}.${lab_schema}.gold_fleet_health_hourly
# MAGIC WHERE gpu_model = 'H100' AND cloud_provider = 'AWS'
# MAGIC ORDER BY hour DESC, cluster_id
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 6b: Add a Second Gold Table (Optional Challenge)
# MAGIC
# MAGIC Try adding a second gold table on your own. Here's the requirement:
# MAGIC
# MAGIC **GPU anomaly candidates** — Flag GPUs that show signs of problems:
# MAGIC - High average temperature (> 75C) despite low utilization (< 30%) → possible cooling issue
# MAGIC - Any double-bit ECC errors → possible hardware degradation
# MAGIC - Temperature standard deviation > 10C → unstable thermal behavior
# MAGIC
# MAGIC **Hint:** Group `silver_telemetry_enriched` by `gpu_id`, compute the stats, then filter
# MAGIC to only GPUs with at least one anomaly flag.
# MAGIC
# MAGIC The reference solution is in `pipelines/lab/step6_complete.sql`.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 7: Rewrite in Python
# MAGIC
# MAGIC Everything you wrote in SQL can also be written in Python using the `pyspark.pipelines`
# MAGIC API (imported as `dp`). The Python API gives you the full power of PySpark DataFrames,
# MAGIC which is useful when you need complex transformations that are awkward in SQL.
# MAGIC
# MAGIC In the Lakeflow Editor, create a **new Python file** alongside your SQL file.
# MAGIC
# MAGIC ### Python version of the bronze layer
# MAGIC
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC # Read source location from pipeline configuration
# MAGIC SOURCE_CATALOG = spark.conf.get("source_catalog")
# MAGIC SOURCE_SCHEMA = spark.conf.get("source_schema")
# MAGIC
# MAGIC @dp.table(
# MAGIC     name="bronze_gpu_telemetry",
# MAGIC     comment="Raw GPU telemetry with quality expectations",
# MAGIC     table_properties={"quality": "bronze"},
# MAGIC )
# MAGIC @dp.expect("valid_gpu_id", "gpu_id IS NOT NULL")
# MAGIC @dp.expect("valid_timestamp", "timestamp IS NOT NULL")
# MAGIC @dp.expect_or_drop(
# MAGIC     "reasonable_utilization",
# MAGIC     "gpu_utilization_pct IS NULL OR (gpu_utilization_pct >= 0 AND gpu_utilization_pct <= 100)",
# MAGIC )
# MAGIC def bronze_gpu_telemetry():
# MAGIC     return spark.readStream.table(f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gpu_telemetry")
# MAGIC ```
# MAGIC
# MAGIC ### Python version of silver with expectations
# MAGIC
# MAGIC ```python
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
# MAGIC ```
# MAGIC
# MAGIC ### Python version of the enrichment join
# MAGIC
# MAGIC ```python
# MAGIC @dp.materialized_view(
# MAGIC     name="silver_telemetry_enriched",
# MAGIC     comment="Telemetry enriched with cluster inventory metadata",
# MAGIC     table_properties={"quality": "silver"},
# MAGIC )
# MAGIC def silver_telemetry_enriched():
# MAGIC     inventory = spark.read.table(f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.cluster_inventory")
# MAGIC     telemetry = spark.read.table("silver_telemetry")
# MAGIC
# MAGIC     return telemetry.join(
# MAGIC         inventory.select("cluster_id", "gpu_model", "region", "customer_id"),
# MAGIC         on="cluster_id",
# MAGIC         how="left",
# MAGIC     )
# MAGIC ```
# MAGIC
# MAGIC ### Python version of the gold aggregation
# MAGIC
# MAGIC ```python
# MAGIC @dp.materialized_view(
# MAGIC     name="gold_fleet_health_hourly",
# MAGIC     comment="Hourly fleet health metrics",
# MAGIC     table_properties={"quality": "gold"},
# MAGIC )
# MAGIC def gold_fleet_health_hourly():
# MAGIC     return (
# MAGIC         spark.read.table("silver_telemetry_enriched")
# MAGIC         .withColumn("hour", F.date_trunc("hour", "timestamp"))
# MAGIC         .groupBy("hour", "cluster_id", "cloud_provider", "gpu_model", "region")
# MAGIC         .agg(
# MAGIC             F.count("*").alias("reading_count"),
# MAGIC             F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_gpu_util"),
# MAGIC             F.round(F.percentile_approx("gpu_utilization_pct", 0.95), 2).alias("p95_gpu_util"),
# MAGIC             F.round(F.avg("memory_utilization_pct"), 2).alias("avg_mem_util"),
# MAGIC             F.round(F.avg("temperature_celsius"), 2).alias("avg_temp_c"),
# MAGIC             F.round(F.max("temperature_celsius"), 2).alias("max_temp_c"),
# MAGIC             F.round(F.sum("power_draw_watts"), 2).alias("total_power_watts"),
# MAGIC             F.sum("ecc_errors_single_bit").alias("total_ecc_single"),
# MAGIC             F.sum("ecc_errors_double_bit").alias("total_ecc_double"),
# MAGIC             F.sum(F.when(F.col("xid_error_code").isNotNull(), 1).otherwise(0)).alias("xid_error_count"),
# MAGIC         )
# MAGIC     )
# MAGIC ```
# MAGIC
# MAGIC ### SQL vs. Python — when to use which
# MAGIC
# MAGIC | Scenario | Prefer |
# MAGIC |----------|--------|
# MAGIC | Simple transforms, joins, aggregations | SQL — more concise, familiar to analysts |
# MAGIC | Complex conditional logic or UDFs | Python — full PySpark DataFrame API |
# MAGIC | Reusable expectation rule sets | Python — `@dp.expect_all({...})` with dictionaries |
# MAGIC | Team is SQL-first | SQL — lower barrier |
# MAGIC | Team needs testability | Python — pytest support in Lakeflow Editor |
# MAGIC
# MAGIC **You can mix SQL and Python files in the same pipeline.** The framework resolves
# MAGIC dependencies across languages — a Python table can read from a SQL-defined table and
# MAGIC vice versa.
# MAGIC
# MAGIC The complete Python version is in `pipelines/lab/step7_complete.py`.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Step 8: Deploy with DABs
# MAGIC
# MAGIC Databricks Asset Bundles (DABs) let you define your pipeline as code in a
# MAGIC `databricks.yml` file, which means it can live in version control alongside your
# MAGIC pipeline source code.
# MAGIC
# MAGIC ### Minimal `databricks.yml` for your lab pipeline
# MAGIC
# MAGIC ```yaml
# MAGIC bundle:
# MAGIC   name: gpu-fleet-lab
# MAGIC
# MAGIC variables:
# MAGIC   catalog:
# MAGIC     description: "Unity Catalog catalog for pipeline output"
# MAGIC     default: "anicholls"
# MAGIC   source_schema:
# MAGIC     description: "Schema containing raw GPU telemetry tables"
# MAGIC     default: "dgx"
# MAGIC   lab_schema:
# MAGIC     description: "Schema for pipeline output (created automatically)"
# MAGIC     default: "dgx_lab"
# MAGIC
# MAGIC resources:
# MAGIC   pipelines:
# MAGIC     gpu_fleet_lab:
# MAGIC       name: "GPU Fleet Lab Pipeline"
# MAGIC       catalog: ${var.catalog}
# MAGIC       target: ${var.lab_schema}
# MAGIC       development: true
# MAGIC       continuous: false
# MAGIC       libraries:
# MAGIC         - notebook:
# MAGIC             path: pipelines/lab/step6_complete.sql
# MAGIC       configuration:
# MAGIC         source_catalog: ${var.catalog}
# MAGIC         source_schema: ${var.source_schema}
# MAGIC
# MAGIC targets:
# MAGIC   dev:
# MAGIC     mode: development
# MAGIC     default: true
# MAGIC
# MAGIC   prod:
# MAGIC     mode: production
# MAGIC     resources:
# MAGIC       pipelines:
# MAGIC         gpu_fleet_lab:
# MAGIC           development: false
# MAGIC           continuous: false
# MAGIC ```
# MAGIC
# MAGIC ### Deploy and run
# MAGIC
# MAGIC ```bash
# MAGIC # Validate the bundle config
# MAGIC databricks bundle validate
# MAGIC
# MAGIC # Deploy to the dev target
# MAGIC databricks bundle deploy
# MAGIC
# MAGIC # Run the pipeline
# MAGIC databricks bundle run gpu_fleet_lab
# MAGIC ```
# MAGIC
# MAGIC ### What DABs gives you
# MAGIC
# MAGIC - **Version control** — Pipeline config and source code in the same repo
# MAGIC - **Environment promotion** — Same pipeline definition, different settings for dev/prod
# MAGIC - **CI/CD integration** — Deploy pipelines from GitHub Actions, Azure DevOps, etc.
# MAGIC - **Reproducibility** — Anyone can `databricks bundle deploy` and get the same pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Review: What You Built
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────┐
# MAGIC │  <source_catalog>       │
# MAGIC │  .<source_schema>       │
# MAGIC │  .gpu_telemetry         │  Source table
# MAGIC └───────────┬─────────────┘
# MAGIC             │ STREAM()
# MAGIC             ▼
# MAGIC ┌─────────────────────────┐
# MAGIC │  bronze_gpu_telemetry   │  Streaming table
# MAGIC │  EXPECT: gpu_id,        │  Expectations: warn + drop
# MAGIC │  timestamp, utilization │
# MAGIC └───────────┬─────────────┘
# MAGIC             │ STREAM()
# MAGIC             ▼
# MAGIC ┌─────────────────────────┐
# MAGIC │  silver_telemetry       │  Streaming table
# MAGIC │  EXPECT OR DROP:        │  Expectations: drop invalid temp/power
# MAGIC │  temp, power            │
# MAGIC └───────────┬─────────────┘
# MAGIC             │ batch read
# MAGIC             ▼
# MAGIC ┌─────────────────────────┐     ┌─────────────────────────┐
# MAGIC │ silver_telemetry        │◀────│  <source_catalog>       │
# MAGIC │ _enriched               │     │  .<source_schema>       │
# MAGIC │  LEFT JOIN on           │     │  .cluster_inventory     │
# MAGIC │  cluster_id             │     │  (dimension table)      │
# MAGIC │                         │     └─────────────────────────┘
# MAGIC └───────────┬─────────────┘
# MAGIC             │ batch read
# MAGIC             ▼
# MAGIC ┌─────────────────────────┐
# MAGIC │ gold_fleet_health       │  Materialized view
# MAGIC │ _hourly                 │  GROUP BY hour, cluster, cloud, gpu, region
# MAGIC └─────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### Concepts you used
# MAGIC
# MAGIC | Concept | Where You Used It |
# MAGIC |---------|-------------------|
# MAGIC | Streaming table | Bronze and silver layers |
# MAGIC | Materialized view | Enrichment join and gold aggregation |
# MAGIC | `STREAM()` wrapper | Reading from source and between streaming tables |
# MAGIC | Expectations (warn) | Bronze: `gpu_id IS NOT NULL`, `timestamp IS NOT NULL` |
# MAGIC | Expectations (drop) | Bronze: impossible utilization; Silver: bad temp/power |
# MAGIC | `LEFT JOIN` | Enrichment with cluster inventory |
# MAGIC | Dependency resolution | Pipeline inferred the execution order from table references |
# MAGIC | DABs deployment | `databricks.yml` pipeline resource |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Bonus: Query the Pipeline Event Log
# MAGIC
# MAGIC Every pipeline maintains an **event log** that records expectation pass/fail counts,
# MAGIC row counts, processing times, and more. You can query it to build quality dashboards.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expectation results from the most recent pipeline run.
# MAGIC -- Replace the table reference with any table from YOUR pipeline.
# MAGIC SELECT
# MAGIC   details:flow_name AS table_name,
# MAGIC   details:expectation.name AS expectation_name,
# MAGIC   details:expectation.passed_records AS passed,
# MAGIC   details:expectation.failed_records AS failed,
# MAGIC   ROUND(
# MAGIC     details:expectation.failed_records /
# MAGIC     NULLIF(details:expectation.passed_records + details:expectation.failed_records, 0) * 100,
# MAGIC     2
# MAGIC   ) AS failure_rate_pct,
# MAGIC   timestamp
# MAGIC FROM event_log(TABLE(${catalog}.${lab_schema}.bronze_gpu_telemetry))
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC   AND details:expectation IS NOT NULL
# MAGIC ORDER BY timestamp DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## What's Next
# MAGIC
# MAGIC Now that you can build a pipeline, explore these related notebooks:
# MAGIC
# MAGIC | Notebook | Topic | Builds On |
# MAGIC |----------|-------|-----------|
# MAGIC | `07_pipeline_expectations.py` | Deep dive on expectations: grouped rules, quarantine pattern | Steps 4-5 |
# MAGIC | `08_sdp_unit_testing.py` | pytest for pipeline logic in the Lakeflow Editor | Step 7 (Python) |
# MAGIC | `06_workflow_to_pipeline.py` | Comparing pipelines to multi-task Lakeflow Jobs | This entire lab |

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** This lab takes ~75 minutes. The biggest time sink is waiting for the
# MAGIC first pipeline run (cluster startup in development mode). After that, incremental runs are
# MAGIC fast. If time is short, have learners start at Step 4 (expectations) using the pre-built
# MAGIC `pipelines/lab/step3_silver.sql` as a starting point — that covers the most valuable new
# MAGIC concepts. The reference solutions in `pipelines/lab/` let learners catch up if they fall behind.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cleanup (uncomment to drop the lab schema when finished)
# MAGIC -- DROP SCHEMA IF EXISTS ${catalog}.${lab_schema} CASCADE
