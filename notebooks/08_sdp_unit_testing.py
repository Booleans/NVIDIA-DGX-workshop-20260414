# Databricks notebook source
# MAGIC %md
# MAGIC # Unit Testing Spark Declarative Pipelines with pytest
# MAGIC
# MAGIC Spark Declarative Pipelines (SDP) now supports Python unit testing directly in the
# MAGIC Lakeflow Editor. You write standard pytest tests that run against an **isolated SparkSession**
# MAGIC — all table reads and writes are redirected to a temporary schema, so production data is
# MAGIC never affected.
# MAGIC
# MAGIC This gives you fast, deterministic validation of transformation logic using synthetic data,
# MAGIC without deploying or running the full pipeline.
# MAGIC
# MAGIC | Section | Topic | What You'll See |
# MAGIC |---------|-------|-----------------|
# MAGIC | **1** | Why Unit Test Pipelines? | The gap between expectations and E2E testing |
# MAGIC | **2** | Prerequisites & Limitations | PREVIEW channel, DBR 18.x, known issues |
# MAGIC | **3** | Test Scaffold | Imports, TestPipeline, isolated_spark fixture |
# MAGIC | **4** | Test: Expectation Enforcement | Prove that `expect_or_drop` actually drops bad rows |
# MAGIC | **5** | Test: Join Enrichment | Verify the telemetry-to-inventory LEFT JOIN |
# MAGIC | **6** | Test: Hourly Aggregation | Validate GROUP BY and aggregate math |
# MAGIC | **7** | Test: Multi-Table Chain | Bronze -> Silver -> Gold in one run |
# MAGIC | **8** | Permission Workaround | SQL CREATE TABLE vs. createDataFrame |
# MAGIC | **9** | Testing Strategy Pyramid | Where unit tests fit alongside expectations and E2E |
# MAGIC
# MAGIC **Runtime:** DBR 18.x (PREVIEW channel) &nbsp;|&nbsp; **Duration:** ~30 minutes &nbsp;|&nbsp; **Mode:** Reference examples (test code shown inline, run in the Lakeflow Editor)
# MAGIC
# MAGIC **Status:** This feature is in **Private Preview** as of February 2026. The API surface may
# MAGIC change before GA. Contact your Databricks account team to enroll your workspace.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Why Unit Test Pipelines?
# MAGIC
# MAGIC Notebook 07 introduced **expectations** — declarative rules that validate data at pipeline
# MAGIC runtime. Notebook 04 demonstrated **shallow clones** for safe testing against production
# MAGIC data. Unit tests fill the remaining gap:
# MAGIC
# MAGIC | Layer | Technique | Scope | Speed | Where It Runs |
# MAGIC |-------|-----------|-------|-------|---------------|
# MAGIC | **Data Quality** | Expectations (notebook 07) | Per-row validation | At pipeline runtime | Inside the pipeline |
# MAGIC | **Unit** | SDP pytest (this notebook) | Single table or chain | Seconds | Lakeflow Editor |
# MAGIC | **Integration** | Shallow clones + contracts (notebook 04) | Cross-layer validation | Minutes | Separate Lakeflow Job |
# MAGIC
# MAGIC **What unit tests catch that expectations don't:**
# MAGIC - Aggregation logic errors (wrong GROUP BY, incorrect AVG/SUM)
# MAGIC - Join mismatches (wrong key, inner vs. left, dropped columns)
# MAGIC - Deduplication not working as expected
# MAGIC - Chain-level regressions (a bronze change breaks gold output)
# MAGIC
# MAGIC **What unit tests catch that E2E testing doesn't:**
# MAGIC - Isolated failures in a single table definition, without cloning the entire environment
# MAGIC - Edge cases with controlled synthetic data (nulls, duplicates, boundary values)
# MAGIC - Fast iteration during development — no need to run a full job

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Prerequisites & Limitations
# MAGIC
# MAGIC | Requirement | Detail |
# MAGIC |-------------|--------|
# MAGIC | **Preview enrollment** | Workspace must be enrolled in the Private Preview by your Databricks account team |
# MAGIC | **Pipeline channel** | Set to `PREVIEW` in pipeline settings |
# MAGIC | **Compute** | DBR 18.x on classic compute (serverless not yet supported during PrPr) |
# MAGIC | **Pipeline mode** | Triggered (not continuous) |
# MAGIC | **Execution** | Lakeflow Editor only — no CLI or local IDE support yet |
# MAGIC | **Permissions** | `can_run` on the pipeline, `USE_CATALOG` and `CREATE_SCHEMA` in the default catalog |
# MAGIC
# MAGIC **Pipeline settings JSON:**
# MAGIC ```json
# MAGIC {
# MAGIC   "dbr_version": "18.x",
# MAGIC   "continuous": false,
# MAGIC   "channel": "PREVIEW",
# MAGIC   "serverless": false
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC **Known issues (Private Preview):**
# MAGIC 1. `isolated_spark.createDataFrame()` may fail with permission errors — use SQL `CREATE TABLE` instead (see Section 8)
# MAGIC 2. Do **not** run tests while the pipeline is running an update — it may break your pipeline or severely impact production performance
# MAGIC 3. AI test generation via the Assistant is only supported in Chat mode, not Agent mode
# MAGIC 4. Test runs consume DBUs (they use the pipeline cluster)
# MAGIC 5. Test runs do not appear in the pipeline event log
# MAGIC
# MAGIC **Instructor Note:** CLI support for running tests from local IDEs is planned for Public
# MAGIC Preview. For now, the audience should plan to use the Lakeflow Editor for test execution,
# MAGIC which means a different workflow than their typical DABs-based development.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Test Scaffold
# MAGIC
# MAGIC Test files go in a `tests/` folder within your pipeline assets. Name them `test_*.py` or
# MAGIC `*_test.py`. **Important:** Make sure the test file is excluded from the pipeline source code
# MAGIC — it should not be treated as a pipeline definition.
# MAGIC
# MAGIC The complete scaffold (also available in `pipelines/tests/test_gpu_fleet_pipeline.py`):
# MAGIC
# MAGIC ```python
# MAGIC import pytest
# MAGIC from pyspark.sql import SparkSession
# MAGIC from pyspark.pipelines.testing import TestPipeline
# MAGIC
# MAGIC # Get a reference to the pipeline being edited in the Lakeflow Editor
# MAGIC test_pipeline = TestPipeline.active()
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def isolated_spark():
# MAGIC     """Creates an isolated SparkSession for pipeline testing."""
# MAGIC     pipeline_catalog = spark.conf.get("pipelines.catalog")
# MAGIC     session = (
# MAGIC         SparkSession.builder
# MAGIC         .config("spark.sql.redirectingSessionCatalog.enabled", "true")
# MAGIC         .config(
# MAGIC             "spark.sql.redirectingSessionCatalog.destinationCatalog",
# MAGIC             pipeline_catalog,
# MAGIC         )
# MAGIC         .create()
# MAGIC     )
# MAGIC     try:
# MAGIC         yield session
# MAGIC     finally:
# MAGIC         test_catalog = session.conf.get(
# MAGIC             "spark.sql.redirectingSessionCatalog.destinationCatalog", None
# MAGIC         )
# MAGIC         test_schema = session.conf.get(
# MAGIC             "spark.sql.redirectingSessionCatalog.destinationSchema", None
# MAGIC         )
# MAGIC         if test_catalog and test_schema:
# MAGIC             spark.sql(
# MAGIC                 f"DROP SCHEMA IF EXISTS {test_catalog}.{test_schema} CASCADE"
# MAGIC             )
# MAGIC ```
# MAGIC
# MAGIC **Key concepts:**
# MAGIC - `TestPipeline.active()` returns a reference to the pipeline currently open in the Editor,
# MAGIC   including its source code, configurations, and default catalog/schema
# MAGIC - The `isolated_spark` fixture creates a SparkSession where all table reads and writes are
# MAGIC   redirected to a temporary test schema — production tables are never touched
# MAGIC - The `finally` block cleans up the test schema after each test
# MAGIC - `test_pipeline.run(isolated_spark, set(["catalog.schema.table"]))` executes the pipeline
# MAGIC   logic for specific tables, resolving the dependency chain automatically

# COMMAND ----------

# MAGIC %md
# MAGIC ### Running tests
# MAGIC
# MAGIC From the Lakeflow Editor:
# MAGIC - Click the **play button** in gutter actions next to an individual test function
# MAGIC - Click **"Run tests in file"** at the top of the test file
# MAGIC - Open the **Testing side panel** and run from there
# MAGIC
# MAGIC Test results (pass/fail with assertion details) appear in the Editor's lower panel.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Test: Expectation Enforcement
# MAGIC
# MAGIC Our pipeline's `silver_telemetry` table applies two `expect_or_drop` rules (from
# MAGIC `pipelines/gpu_fleet_pipeline_python.py`):
# MAGIC
# MAGIC ```python
# MAGIC @dp.expect_or_drop("valid_temperature", "temperature_celsius BETWEEN -10 AND 100")
# MAGIC @dp.expect_or_drop("valid_power", "power_draw_watts > 0")
# MAGIC def silver_telemetry():
# MAGIC     ...
# MAGIC ```
# MAGIC
# MAGIC This test **proves** those rules work by mocking bronze data with intentionally invalid
# MAGIC rows and checking which ones survive.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC def test_silver_telemetry_drops_invalid_rows(isolated_spark):
# MAGIC     """Verify expect_or_drop removes rows with out-of-range temperature and power."""
# MAGIC
# MAGIC     # Mock bronze_gpu_telemetry — mix of valid and invalid rows
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx_pipelines.bronze_gpu_telemetry AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             -- Row 1: valid (65C, 450W, utilization present)
# MAGIC             (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row 2: bad temperature (150C) -> DROPPED
# MAGIC             (TIMESTAMP '2026-03-01 10:01:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              80.0, 65.0, 150.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row 3: bad power (-10W) -> DROPPED
# MAGIC             (TIMESTAMP '2026-03-01 10:02:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              70.0, 55.0, 55.0, -10.0, 1900, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row 4: null utilization -> DROPPED by WHERE filter
# MAGIC             (TIMESTAMP '2026-03-01 10:03:00', 'cls-001', 'node-001', 'gpu-002', 'AWS',
# MAGIC              NULL, NULL, 60.0, 400.0, 1950, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row 5: valid (72C, 500W, utilization present)
# MAGIC             (TIMESTAMP '2026-03-01 10:04:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              90.0, 75.0, 72.0, 500.0, 2300, 1400, 1200, 25.5, 0, 0, NULL)
# MAGIC         AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
# MAGIC              gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
# MAGIC              power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
# MAGIC              pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
# MAGIC              xid_error_code)
# MAGIC     """)
# MAGIC
# MAGIC     test_pipeline.run(
# MAGIC         isolated_spark,
# MAGIC         set(["anicholls.dgx_pipelines.silver_telemetry"]),
# MAGIC     )
# MAGIC
# MAGIC     result = isolated_spark.table("anicholls.dgx_pipelines.silver_telemetry")
# MAGIC
# MAGIC     # Only rows 1 and 5 should survive
# MAGIC     assert result.count() == 2
# MAGIC
# MAGIC     gpu_utils = sorted([r["gpu_utilization_pct"] for r in result.collect()])
# MAGIC     assert gpu_utils == [75.0, 90.0]
# MAGIC ```
# MAGIC
# MAGIC **What this validates:** The `expect_or_drop` decorators on `silver_telemetry` remove
# MAGIC rows where `temperature_celsius` is outside `[-10, 100]` or `power_draw_watts <= 0`.
# MAGIC The `WHERE gpu_utilization_pct IS NOT NULL` filter also drops row 4. Only the two valid
# MAGIC rows survive.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Test: Join Enrichment
# MAGIC
# MAGIC `silver_telemetry_enriched` performs a LEFT JOIN between cleaned telemetry and the
# MAGIC `cluster_inventory` dimension table. This test verifies:
# MAGIC - Matching clusters get enriched with `gpu_model`, `region`, and `customer_id`
# MAGIC - Non-matching clusters are preserved (not dropped) with NULL enrichment fields

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC def test_silver_telemetry_enriched_join(isolated_spark):
# MAGIC     """Verify telemetry is correctly enriched with cluster inventory metadata."""
# MAGIC
# MAGIC     # Mock silver_telemetry (already cleaned)
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx_pipelines.silver_telemetry AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL, false),
# MAGIC             (TIMESTAMP '2026-03-01 10:01:00', 'cls-999', 'node-999', 'gpu-999', 'AWS',
# MAGIC              80.0, 65.0, 68.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL, false)
# MAGIC         AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
# MAGIC              gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
# MAGIC              power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
# MAGIC              pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
# MAGIC              xid_error_code, is_late_arriving)
# MAGIC     """)
# MAGIC
# MAGIC     # Mock cluster_inventory
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx.cluster_inventory AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             ('cls-001', 'AWS', 'us-east-1', 'H100', 8, 4, 'cust-1001', '2025-06-15')
# MAGIC         AS t(cluster_id, cloud_provider, region, gpu_model,
# MAGIC              gpu_count_per_node, node_count, customer_id, provisioned_date)
# MAGIC     """)
# MAGIC
# MAGIC     test_pipeline.run(
# MAGIC         isolated_spark,
# MAGIC         set(["anicholls.dgx_pipelines.silver_telemetry_enriched"]),
# MAGIC     )
# MAGIC
# MAGIC     result = isolated_spark.table("anicholls.dgx_pipelines.silver_telemetry_enriched")
# MAGIC     rows = result.collect()
# MAGIC
# MAGIC     # Both rows present (LEFT JOIN keeps unmatched)
# MAGIC     assert result.count() == 2
# MAGIC
# MAGIC     # cls-001 should get enriched metadata
# MAGIC     matched = [r for r in rows if r["cluster_id"] == "cls-001"][0]
# MAGIC     assert matched["gpu_model"] == "H100"
# MAGIC     assert matched["region"] == "us-east-1"
# MAGIC     assert matched["customer_id"] == "cust-1001"
# MAGIC
# MAGIC     # cls-999 has no inventory match — fields should be NULL
# MAGIC     unmatched = [r for r in rows if r["cluster_id"] == "cls-999"][0]
# MAGIC     assert unmatched["gpu_model"] is None
# MAGIC     assert unmatched["region"] is None
# MAGIC ```
# MAGIC
# MAGIC **Why this matters:** A common mistake is using `inner` instead of `left` in the join,
# MAGIC which silently drops telemetry for clusters not yet in inventory. This test catches that.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Test: Hourly Aggregation
# MAGIC
# MAGIC `gold_fleet_health_hourly` groups enriched telemetry by hour, cluster, cloud, GPU model,
# MAGIC and region — then computes averages, percentiles, and error counts. This test validates
# MAGIC the GROUP BY logic and aggregate math with known inputs.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC def test_gold_fleet_health_hourly_aggregation(isolated_spark):
# MAGIC     """Verify hourly aggregation produces correct counts and averages."""
# MAGIC
# MAGIC     # Mock silver_telemetry_enriched
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx_pipelines.silver_telemetry_enriched AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             -- Three readings in the 10:00 hour
# MAGIC             (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              'H100', 'us-east-1', 'cust-1001',
# MAGIC              75.0, 60.0, 65.5, 450.0, 2000, 0, 0, NULL),
# MAGIC             (TIMESTAMP '2026-03-01 10:15:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              'H100', 'us-east-1', 'cust-1001',
# MAGIC              80.0, 65.0, 68.0, 460.0, 2100, 1, 0, NULL),
# MAGIC             (TIMESTAMP '2026-03-01 10:30:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              'H100', 'us-east-1', 'cust-1001',
# MAGIC              85.0, 70.0, 70.5, 470.0, 2200, 0, 0, NULL),
# MAGIC             -- One reading in the 11:00 hour with an XID error
# MAGIC             (TIMESTAMP '2026-03-01 11:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              'H100', 'us-east-1', 'cust-1001',
# MAGIC              50.0, 40.0, 55.0, 380.0, 1800, 0, 0, 43)
# MAGIC         AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
# MAGIC              gpu_model, region, customer_id,
# MAGIC              gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
# MAGIC              power_draw_watts, fan_speed_rpm, ecc_errors_single_bit,
# MAGIC              ecc_errors_double_bit, xid_error_code)
# MAGIC     """)
# MAGIC
# MAGIC     test_pipeline.run(
# MAGIC         isolated_spark,
# MAGIC         set(["anicholls.dgx_pipelines.gold_fleet_health_hourly"]),
# MAGIC     )
# MAGIC
# MAGIC     result = isolated_spark.table("anicholls.dgx_pipelines.gold_fleet_health_hourly")
# MAGIC
# MAGIC     # Should produce 2 hourly buckets
# MAGIC     assert result.count() == 2
# MAGIC
# MAGIC     # Check the 10:00 hour bucket
# MAGIC     hour_10 = result.filter("hour = '2026-03-01 10:00:00'").collect()[0]
# MAGIC     assert hour_10["reading_count"] == 3
# MAGIC     assert hour_10["avg_gpu_util"] == 80.0  # (75+80+85)/3
# MAGIC     assert hour_10["total_ecc_single"] == 1
# MAGIC     assert hour_10["xid_error_count"] == 0
# MAGIC
# MAGIC     # Check the 11:00 hour bucket
# MAGIC     hour_11 = result.filter("hour = '2026-03-01 11:00:00'").collect()[0]
# MAGIC     assert hour_11["reading_count"] == 1
# MAGIC     assert hour_11["xid_error_count"] == 1
# MAGIC ```
# MAGIC
# MAGIC **Design note:** The mock data is intentionally small — just 4 rows across 2 hours. This
# MAGIC keeps tests fast (they run on the pipeline cluster and consume DBUs) while still exercising
# MAGIC the GROUP BY boundaries and aggregate functions.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Test: Multi-Table Chain
# MAGIC
# MAGIC The most powerful aspect of SDP unit testing: run the **entire dependency chain** from
# MAGIC raw source through bronze, silver, and gold — all in isolation. When you request a gold
# MAGIC table in `test_pipeline.run()`, the framework automatically resolves and executes all
# MAGIC upstream dependencies.
# MAGIC
# MAGIC This test mocks the raw `gpu_telemetry` source table with three rows:
# MAGIC - Row A: valid
# MAGIC - Row B: duplicate of Row A (same `gpu_id` + `timestamp`) — deduped in silver
# MAGIC - Row C: temperature 200C — dropped by `expect_or_drop("valid_temperature")`

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC def test_bronze_to_gold_chain(isolated_spark):
# MAGIC     """End-to-end: raw telemetry flows through bronze, silver, to gold."""
# MAGIC
# MAGIC     # Mock the raw source table
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx.gpu_telemetry AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             -- Row A: valid
# MAGIC             (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row B: duplicate of Row A -> deduped in silver
# MAGIC             (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
# MAGIC             -- Row C: bad temperature (200C) -> dropped by expect_or_drop
# MAGIC             (TIMESTAMP '2026-03-01 10:01:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
# MAGIC              80.0, 65.0, 200.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL)
# MAGIC         AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
# MAGIC              gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
# MAGIC              power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
# MAGIC              pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
# MAGIC              xid_error_code)
# MAGIC     """)
# MAGIC
# MAGIC     # Mock cluster_inventory for the enrichment join
# MAGIC     isolated_spark.sql("""
# MAGIC         CREATE TABLE anicholls.dgx.cluster_inventory AS
# MAGIC         SELECT * FROM VALUES
# MAGIC             ('cls-001', 'AWS', 'us-east-1', 'H100', 8, 4, 'cust-1001', '2025-06-15')
# MAGIC         AS t(cluster_id, cloud_provider, region, gpu_model,
# MAGIC              gpu_count_per_node, node_count, customer_id, provisioned_date)
# MAGIC     """)
# MAGIC
# MAGIC     # Run the full chain by requesting the gold table
# MAGIC     test_pipeline.run(
# MAGIC         isolated_spark,
# MAGIC         set(["anicholls.dgx_pipelines.gold_fleet_health_hourly"]),
# MAGIC     )
# MAGIC
# MAGIC     gold = isolated_spark.table("anicholls.dgx_pipelines.gold_fleet_health_hourly")
# MAGIC
# MAGIC     # 1 hourly bucket (Row A survives; Row B deduped; Row C dropped)
# MAGIC     assert gold.count() == 1
# MAGIC
# MAGIC     row = gold.collect()[0]
# MAGIC     assert row["reading_count"] == 1
# MAGIC     assert row["avg_gpu_util"] == 75.0
# MAGIC ```
# MAGIC
# MAGIC **What happened behind the scenes:**
# MAGIC 1. `bronze_gpu_telemetry` ingested all 3 rows (expectations warn but don't drop at bronze)
# MAGIC 2. `silver_telemetry` deduped Row B (same `gpu_id` + `timestamp`) and dropped Row C
# MAGIC    (temperature 200C violates `valid_temperature`)
# MAGIC 3. `silver_telemetry_enriched` joined the surviving row with `cluster_inventory`
# MAGIC 4. `gold_fleet_health_hourly` aggregated to a single hourly bucket
# MAGIC
# MAGIC All from a single `test_pipeline.run()` call.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Permission Workaround
# MAGIC
# MAGIC During Private Preview, `isolated_spark.createDataFrame()` may fail with permission
# MAGIC errors in the isolated SparkSession. Use SQL `CREATE TABLE ... AS SELECT * FROM VALUES`
# MAGIC instead — it works reliably and keeps mock data creation readable.
# MAGIC
# MAGIC ```python
# MAGIC # ---- THIS MAY FAIL (Private Preview) ----
# MAGIC # df = isolated_spark.createDataFrame(
# MAGIC #     [(1, "gpu-001", 75.0)],
# MAGIC #     ["id", "gpu_id", "util"],
# MAGIC # )
# MAGIC # df.write.saveAsTable("anicholls.dgx_pipelines.bronze_gpu_telemetry")
# MAGIC
# MAGIC # ---- USE THIS INSTEAD ----
# MAGIC isolated_spark.sql("""
# MAGIC     CREATE TABLE anicholls.dgx_pipelines.bronze_gpu_telemetry AS
# MAGIC     SELECT * FROM VALUES
# MAGIC         (1, 'gpu-001', 75.0)
# MAGIC     AS t(id, gpu_id, util)
# MAGIC """)
# MAGIC ```
# MAGIC
# MAGIC This limitation is specific to the Private Preview. The `createDataFrame()` path is
# MAGIC expected to work in later releases.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9. Testing Strategy Pyramid
# MAGIC
# MAGIC ```
# MAGIC            /\
# MAGIC           /  \      E2E Tests (shallow clones, notebook 04)
# MAGIC          /    \     Clone prod tables, apply changes, validate output
# MAGIC         /------\
# MAGIC        /        \   Unit Tests (this notebook)
# MAGIC       /          \  pytest in Lakeflow Editor, isolated SparkSession
# MAGIC      /------------\
# MAGIC     /              \ Expectations (notebook 07)
# MAGIC    /                \ EXPECT, DROP, FAIL — runtime data quality guards
# MAGIC   /------------------\
# MAGIC ```
# MAGIC
# MAGIC | Layer | Notebook | What It Catches | When It Runs |
# MAGIC |-------|----------|-----------------|--------------|
# MAGIC | Expectations | 07 | Bad data at runtime | Every pipeline update |
# MAGIC | Unit Tests | 08 (this) | Broken transformation logic | During development, before deploying |
# MAGIC | E2E Tests | 04 (shallow clones) | Cross-layer regressions | CI/CD step before promoting changes |
# MAGIC
# MAGIC **Recommendation for the team:** Use all three layers.
# MAGIC - **Expectations** are embedded in the pipeline — they run automatically on every update.
# MAGIC   Non-negotiable.
# MAGIC - **Unit tests** give developers fast feedback during development. Write them for any table
# MAGIC   with non-trivial logic (aggregations, joins, dedup, expectations that drop rows).
# MAGIC - **E2E tests** with shallow clones (notebook 04) give confidence before promoting changes
# MAGIC   to production. Run them as a Lakeflow Job in your CI/CD workflow via DABs.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Concept | API / Pattern | Notes |
# MAGIC |---------|---------------|-------|
# MAGIC | Pipeline reference | `TestPipeline.active()` | Module-level, called once per test file |
# MAGIC | Isolated session | `isolated_spark` fixture | Redirects all reads/writes to a temporary schema |
# MAGIC | Run specific tables | `test_pipeline.run(spark, set([...]))` | Resolves dependency chain automatically |
# MAGIC | Run full pipeline | `test_pipeline.run(spark)` | Executes all tables — use sparingly |
# MAGIC | Mock data | `isolated_spark.sql("CREATE TABLE ... AS SELECT * FROM VALUES ...")` | Use SQL, not `createDataFrame` (PrPr workaround) |
# MAGIC | Test file location | `tests/test_*.py` or `tests/*_test.py` | Must be excluded from pipeline source |
# MAGIC | Requirements | DBR 18.x, PREVIEW channel, triggered mode | Private Preview as of Feb 2026 |
# MAGIC
# MAGIC **Instructor Note:** The complete, runnable test file for our GPU fleet pipeline is at
# MAGIC `pipelines/tests/test_gpu_fleet_pipeline.py`. The team can copy it into their Lakeflow Editor
# MAGIC `tests/` folder and run it directly against their pipeline once their workspace is enrolled
# MAGIC in the Private Preview.
