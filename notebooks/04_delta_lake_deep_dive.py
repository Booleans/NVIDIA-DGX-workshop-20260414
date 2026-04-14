# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Deep Dive: ACID Transactions, Versioning & Time Travel
# MAGIC ## GPU Fleet Management Scenarios
# MAGIC
# MAGIC Delta Lake transforms your data lake into a **reliable, transactional system**. In this notebook
# MAGIC we'll explore its core data reliability features through realistic GPU fleet operations:
# MAGIC
# MAGIC | Section | Feature | Scenario |
# MAGIC |---------|---------|----------|
# MAGIC | **1** | Setup | Create isolated working copies of our DGX fleet tables |
# MAGIC | **2** | ACID Transactions | Atomic bulk-resolution of health events for a failing GPU |
# MAGIC | **3** | Data Versioning | Inspect the Delta transaction log and version history |
# MAGIC | **4** | Time Travel | Compare fleet state before and after operational changes |
# MAGIC | **5** | Multi-Table Transactions | Atomically decommission a cluster across three tables |
# MAGIC | **6** | Time Travel Across Transactions | Compare fleet state before/after decommission |
# MAGIC | **7** | Conflict Detection | What happens when two operations collide |
# MAGIC | **8** | Shallow Clones for Testing | Zero-copy table clones for safe experimentation |
# MAGIC
# MAGIC **Source data:** `anicholls.dgx.*` &nbsp;|&nbsp; **Runtime:** DBR 16.0+ (required for multi-table transactions)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Setup: Create Working Copies
# MAGIC
# MAGIC We deep-copy each source table into a `dgx_delta_lab` schema so we can freely mutate data
# MAGIC without affecting the originals or the DLT pipeline. Each copy gets its own fresh Delta
# MAGIC transaction log — version 0 is our baseline.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS anicholls.dgx_delta_lab;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_delta_lab.gpu_health_events
# MAGIC AS SELECT * FROM anicholls.dgx.gpu_health_events;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_delta_lab.cluster_inventory
# MAGIC AS SELECT * FROM anicholls.dgx.cluster_inventory;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_delta_lab.job_runs
# MAGIC AS SELECT * FROM anicholls.dgx.job_runs;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add a `status` column to cluster inventory
# MAGIC
# MAGIC The source table doesn't track cluster lifecycle state. We add a `status` column to
# MAGIC support the decommission workflow later. Note that `ALTER TABLE` and `UPDATE` each create
# MAGIC a new Delta version — we'll see these in the transaction log shortly.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE anicholls.dgx_delta_lab.cluster_inventory
# MAGIC ADD COLUMNS (status STRING);
# MAGIC
# MAGIC UPDATE anicholls.dgx_delta_lab.cluster_inventory
# MAGIC SET status = 'active';

# COMMAND ----------

# MAGIC %md
# MAGIC ### Insert synthetic "running" jobs
# MAGIC
# MAGIC Our generated data only contains terminal job statuses. We insert a handful of "running"
# MAGIC jobs so the decommission scenario has active work to cancel.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO anicholls.dgx_delta_lab.job_runs
# MAGIC SELECT
# MAGIC   CONCAT('job-run-', monotonically_increasing_id()) AS job_id,
# MAGIC   cluster_id,
# MAGIC   current_timestamp() - INTERVAL 2 HOURS AS start_time,
# MAGIC   NULL AS end_time,
# MAGIC   'PyTorch' AS framework,
# MAGIC   'training' AS job_type,
# MAGIC   0 AS gpu_hours_consumed,
# MAGIC   0 AS peak_gpu_utilization,
# MAGIC   'running' AS status
# MAGIC FROM anicholls.dgx_delta_lab.cluster_inventory
# MAGIC WHERE cluster_id IN (
# MAGIC   SELECT DISTINCT cluster_id
# MAGIC   FROM anicholls.dgx_delta_lab.gpu_health_events
# MAGIC   WHERE resolved_at IS NULL
# MAGIC   LIMIT 5
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check: row counts in our working copies
# MAGIC SELECT 'gpu_health_events' AS table_name, COUNT(*) AS rows FROM anicholls.dgx_delta_lab.gpu_health_events
# MAGIC UNION ALL
# MAGIC SELECT 'cluster_inventory', COUNT(*) FROM anicholls.dgx_delta_lab.cluster_inventory
# MAGIC UNION ALL
# MAGIC SELECT 'job_runs', COUNT(*) FROM anicholls.dgx_delta_lab.job_runs

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. ACID Transactions: Atomic Bulk-Resolve
# MAGIC
# MAGIC **Scenario:** A GPU has accumulated multiple unresolved critical health events. The ops team
# MAGIC has replaced the hardware and wants to close out all outstanding alerts in one shot.
# MAGIC
# MAGIC Delta Lake guarantees this `UPDATE` is **all-or-nothing** — either every row is updated
# MAGIC or none are. No concurrent reader will ever see a half-finished update.

# COMMAND ----------

# Find the GPU with the most unresolved critical events — a compelling demo candidate
target = spark.sql("""
    SELECT gpu_id, cluster_id, COUNT(*) AS unresolved_critical
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE severity = 'critical' AND resolved_at IS NULL
    GROUP BY gpu_id, cluster_id
    ORDER BY unresolved_critical DESC
    LIMIT 1
""").first()

TARGET_GPU = target["gpu_id"]
TARGET_CLUSTER = target["cluster_id"]
print(f"Target GPU:   {TARGET_GPU}")
print(f"Cluster:      {TARGET_CLUSTER}")
print(f"Unresolved critical events: {target['unresolved_critical']}")

# COMMAND ----------

# Pre-update state: all unresolved events for our target GPU
display(spark.sql(f"""
    SELECT event_id, timestamp, event_type, severity, resolved_at, root_cause
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE gpu_id = '{TARGET_GPU}' AND resolved_at IS NULL
    ORDER BY timestamp
"""))

# COMMAND ----------

# ACID UPDATE: atomically resolve all outstanding events for this GPU
spark.sql(f"""
    UPDATE anicholls.dgx_delta_lab.gpu_health_events
    SET
        resolved_at = current_timestamp(),
        root_cause = COALESCE(root_cause, 'hardware_replacement')
    WHERE gpu_id = '{TARGET_GPU}'
      AND resolved_at IS NULL
""")
print(f"Resolved all events for {TARGET_GPU}")

# COMMAND ----------

# Verify: zero unresolved events remain for this GPU
display(spark.sql(f"""
    SELECT
        COUNT(*) AS total_events,
        SUM(CASE WHEN resolved_at IS NOT NULL THEN 1 ELSE 0 END) AS resolved,
        SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) AS unresolved
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE gpu_id = '{TARGET_GPU}'
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Data Versioning: The Delta Transaction Log
# MAGIC
# MAGIC Every write operation creates a new **version** in the Delta transaction log. The log records
# MAGIC exactly what changed, when, who ran it, and how many rows were affected. This is the
# MAGIC foundation for auditing, compliance, and time travel.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY anicholls.dgx_delta_lab.gpu_health_events

# COMMAND ----------

# MAGIC %md
# MAGIC **What to notice:**
# MAGIC - **Version 0**: `CREATE TABLE AS SELECT` — our initial copy
# MAGIC - **Version 1**: `INSERT` — the synthetic running jobs (health events table wasn't touched, so this may differ)
# MAGIC - **Latest version**: `UPDATE` — the bulk-resolve we just performed
# MAGIC - Each entry records `operation`, `operationParameters`, and `operationMetrics` (rows affected, files added/removed)
# MAGIC
# MAGIC This log is **append-only** and tamper-evident — you cannot retroactively alter history.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Time Travel: Querying Previous Versions
# MAGIC
# MAGIC Delta Lake retains previous versions of your data, letting you query any historical snapshot.
# MAGIC This is invaluable for:
# MAGIC - **Auditing** — What did the data look like before that change?
# MAGIC - **Debugging** — Reproducing a query result from last Tuesday
# MAGIC - **Recovery** — Restoring accidentally deleted or corrupted data

# COMMAND ----------

# Capture the baseline version dynamically so we don't hardcode version numbers
baseline_version = spark.sql("""
    SELECT MIN(version) AS v
    FROM (DESCRIBE HISTORY anicholls.dgx_delta_lab.gpu_health_events)
""").first()["v"]

print(f"Baseline version (initial copy): {baseline_version}")

# COMMAND ----------

# Compare: unresolved events for our target GPU BEFORE vs AFTER the update
display(spark.sql(f"""
    SELECT 'Before (baseline)' AS snapshot,
           COUNT(*) AS total_events,
           SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) AS unresolved
    FROM anicholls.dgx_delta_lab.gpu_health_events VERSION AS OF {baseline_version}
    WHERE gpu_id = '{TARGET_GPU}'

    UNION ALL

    SELECT 'After (current)' AS snapshot,
           COUNT(*) AS total_events,
           SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) AS unresolved
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE gpu_id = '{TARGET_GPU}'
"""))

# COMMAND ----------

# Alternative: travel by timestamp instead of version number
# Useful when you don't know the exact version but know the approximate time
display(spark.sql(f"""
    SELECT COUNT(*) AS unresolved_events_5min_ago
    FROM anicholls.dgx_delta_lab.gpu_health_events
        TIMESTAMP AS OF (current_timestamp() - INTERVAL 5 MINUTES)
    WHERE gpu_id = '{TARGET_GPU}'
      AND resolved_at IS NULL
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bonus: RESTORE TABLE
# MAGIC
# MAGIC If the bulk-resolve was a mistake, we could roll back the entire table:
# MAGIC
# MAGIC ```sql
# MAGIC -- DON'T RUN THIS (we need the update for later demos)
# MAGIC RESTORE TABLE anicholls.dgx_delta_lab.gpu_health_events TO VERSION AS OF 0
# MAGIC ```
# MAGIC
# MAGIC `RESTORE` creates a **new version** that matches the old state — it does not delete
# MAGIC intermediate versions from the log. Full audit trail is preserved.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Multi-Statement, Multi-Table Transactions
# MAGIC
# MAGIC ### Scenario: Cluster Decommission
# MAGIC
# MAGIC A cluster is being retired. This requires **three coordinated changes** across three tables:
# MAGIC
# MAGIC 1. **Health Events** — Resolve all outstanding alerts (root cause: `cluster_decommissioned`)
# MAGIC 2. **Cluster Inventory** — Set status to `decommissioned`
# MAGIC 3. **Job Runs** — Kill all running jobs on the cluster
# MAGIC
# MAGIC These changes **must succeed or fail together**. If we resolve health events but crash before
# MAGIC updating inventory, the fleet is in an inconsistent state — events show resolved but the
# MAGIC cluster still appears active.
# MAGIC
# MAGIC Delta Lake's multi-statement transactions (`BEGIN TRANSACTION` / `COMMIT`) guarantee
# MAGIC **all-or-nothing across multiple tables** within Unity Catalog.
# MAGIC
# MAGIC > **Requires:** Unity Catalog managed tables (Delta or Iceberg) with the `catalogManaged`
# MAGIC > table feature enabled, on DBR 18.0+ or Databricks SQL.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Enable the catalogManaged table feature on all three lab tables.
# MAGIC -- This is required before tables can participate in multi-table transactions.
# MAGIC ALTER TABLE anicholls.dgx_delta_lab.gpu_health_events
# MAGIC   SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'enabled');
# MAGIC
# MAGIC ALTER TABLE anicholls.dgx_delta_lab.cluster_inventory
# MAGIC   SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'enabled');
# MAGIC
# MAGIC ALTER TABLE anicholls.dgx_delta_lab.job_runs
# MAGIC   SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'enabled');

# COMMAND ----------

# Pick a cluster that has both unresolved events AND running jobs
decom = spark.sql("""
    SELECT
        ci.cluster_id,
        ci.cloud_provider,
        ci.gpu_model,
        ci.node_count,
        he.unresolved_events,
        jr.running_jobs
    FROM anicholls.dgx_delta_lab.cluster_inventory ci
    JOIN (
        SELECT cluster_id, COUNT(*) AS unresolved_events
        FROM anicholls.dgx_delta_lab.gpu_health_events
        WHERE resolved_at IS NULL
        GROUP BY cluster_id
    ) he ON ci.cluster_id = he.cluster_id
    JOIN (
        SELECT cluster_id, COUNT(*) AS running_jobs
        FROM anicholls.dgx_delta_lab.job_runs
        WHERE status = 'running'
        GROUP BY cluster_id
    ) jr ON ci.cluster_id = jr.cluster_id
    WHERE ci.status = 'active'
    ORDER BY he.unresolved_events DESC
    LIMIT 1
""").first()

DECOM_CLUSTER = decom["cluster_id"]
print(f"Cluster to decommission: {DECOM_CLUSTER}")
print(f"  Cloud provider: {decom['cloud_provider']}")
print(f"  GPU model:      {decom['gpu_model']}")
print(f"  Nodes:          {decom['node_count']}")
print(f"  Unresolved health events: {decom['unresolved_events']}")
print(f"  Running jobs:   {decom['running_jobs']}")

# Capture pre-transaction versions for time travel later
pre_txn_versions = {}
for tbl in ["gpu_health_events", "cluster_inventory", "job_runs"]:
    v = spark.sql(f"SELECT MAX(version) AS v FROM (DESCRIBE HISTORY anicholls.dgx_delta_lab.{tbl})").first()["v"]
    pre_txn_versions[tbl] = v
    print(f"  {tbl} current version: {v}")

# COMMAND ----------

# Pre-transaction snapshot: what will change
display(spark.sql(f"""
    SELECT 'Unresolved health events' AS metric,
           CAST(COUNT(*) AS STRING) AS value
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE cluster_id = '{DECOM_CLUSTER}' AND resolved_at IS NULL

    UNION ALL
    SELECT 'Cluster status',
           status
    FROM anicholls.dgx_delta_lab.cluster_inventory
    WHERE cluster_id = '{DECOM_CLUSTER}'

    UNION ALL
    SELECT 'Running jobs',
           CAST(COUNT(*) AS STRING)
    FROM anicholls.dgx_delta_lab.job_runs
    WHERE cluster_id = '{DECOM_CLUSTER}' AND status = 'running'
"""))

# COMMAND ----------

# ============================================================
# MULTI-TABLE TRANSACTION: Atomic Cluster Decommission
# ============================================================
# All three statements succeed together or none take effect.
# BEGIN ATOMIC ... END is a single compound statement — if any
# statement fails, all changes roll back automatically.
spark.sql(f"""
    BEGIN ATOMIC
      UPDATE anicholls.dgx_delta_lab.gpu_health_events
      SET resolved_at = current_timestamp(),
          root_cause = COALESCE(root_cause, 'cluster_decommissioned')
      WHERE cluster_id = '{DECOM_CLUSTER}'
        AND resolved_at IS NULL;

      UPDATE anicholls.dgx_delta_lab.cluster_inventory
      SET status = 'decommissioned'
      WHERE cluster_id = '{DECOM_CLUSTER}';

      UPDATE anicholls.dgx_delta_lab.job_runs
      SET status = 'killed',
          end_time = current_timestamp()
      WHERE cluster_id = '{DECOM_CLUSTER}'
        AND status = 'running';
    END;
""")
print(f"Decommission transaction committed for {DECOM_CLUSTER}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** The cell above uses `spark.sql()` with `BEGIN ATOMIC ... END` so
# MAGIC we can inject the cluster ID from a Python variable. In a pure SQL context (e.g., a
# MAGIC DBSQL query or a SQL notebook cell), the same transaction looks like this:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Pure SQL version of the same atomic transaction.
# MAGIC -- Uses the interactive BEGIN TRANSACTION / COMMIT syntax,
# MAGIC -- which supports multiple statements in a single SQL cell.
# MAGIC
# MAGIC BEGIN TRANSACTION;
# MAGIC
# MAGIC -- 1. Resolve all outstanding health events
# MAGIC UPDATE anicholls.dgx_delta_lab.gpu_health_events
# MAGIC SET resolved_at = current_timestamp(),
# MAGIC     root_cause = COALESCE(root_cause, 'cluster_decommissioned')
# MAGIC WHERE cluster_id = 'cls-007'
# MAGIC   AND resolved_at IS NULL;
# MAGIC
# MAGIC -- 2. Mark cluster as decommissioned
# MAGIC UPDATE anicholls.dgx_delta_lab.cluster_inventory
# MAGIC SET status = 'decommissioned'
# MAGIC WHERE cluster_id = 'cls-007';
# MAGIC
# MAGIC -- 3. Kill all running jobs
# MAGIC UPDATE anicholls.dgx_delta_lab.job_runs
# MAGIC SET status = 'killed',
# MAGIC     end_time = current_timestamp()
# MAGIC WHERE cluster_id = 'cls-007'
# MAGIC   AND status = 'running';
# MAGIC
# MAGIC COMMIT;

# COMMAND ----------

# Post-transaction verification: all three tables are consistent
display(spark.sql(f"""
    SELECT 'Unresolved health events' AS metric,
           CAST(COUNT(*) AS STRING) AS value
    FROM anicholls.dgx_delta_lab.gpu_health_events
    WHERE cluster_id = '{DECOM_CLUSTER}' AND resolved_at IS NULL

    UNION ALL
    SELECT 'Cluster status',
           status
    FROM anicholls.dgx_delta_lab.cluster_inventory
    WHERE cluster_id = '{DECOM_CLUSTER}'

    UNION ALL
    SELECT 'Running jobs',
           CAST(COUNT(*) AS STRING)
    FROM anicholls.dgx_delta_lab.job_runs
    WHERE cluster_id = '{DECOM_CLUSTER}' AND status = 'running'
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Version History Across All Three Tables
# MAGIC
# MAGIC Each table received a new version from the coordinated transaction.

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'gpu_health_events' AS table_name, version, timestamp, operation
    FROM (DESCRIBE HISTORY anicholls.dgx_delta_lab.gpu_health_events)
    WHERE version >= {pre_txn_versions['gpu_health_events']}

    UNION ALL
    SELECT 'cluster_inventory', version, timestamp, operation
    FROM (DESCRIBE HISTORY anicholls.dgx_delta_lab.cluster_inventory)
    WHERE version >= {pre_txn_versions['cluster_inventory']}

    UNION ALL
    SELECT 'job_runs', version, timestamp, operation
    FROM (DESCRIBE HISTORY anicholls.dgx_delta_lab.job_runs)
    WHERE version >= {pre_txn_versions['job_runs']}

    ORDER BY table_name, version DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Time Travel Across the Transaction Boundary
# MAGIC
# MAGIC We can now use time travel to compare fleet-wide state **before and after** the
# MAGIC decommission — across all three tables simultaneously.

# COMMAND ----------

display(spark.sql(f"""
    SELECT
      'Before decommission' AS state,
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.gpu_health_events
          VERSION AS OF {pre_txn_versions['gpu_health_events']}
       WHERE resolved_at IS NULL) AS unresolved_events,
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.cluster_inventory
          VERSION AS OF {pre_txn_versions['cluster_inventory']}
       WHERE status = 'active') AS active_clusters,
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.job_runs
          VERSION AS OF {pre_txn_versions['job_runs']}
       WHERE status = 'running') AS running_jobs

    UNION ALL

    SELECT
      'After decommission',
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.gpu_health_events
       WHERE resolved_at IS NULL),
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.cluster_inventory
       WHERE status = 'active'),
      (SELECT COUNT(*) FROM anicholls.dgx_delta_lab.job_runs
       WHERE status = 'running')
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Conflict Detection
# MAGIC
# MAGIC Multi-table transactions use **Serializable** isolation. If two concurrent transactions
# MAGIC attempt to modify overlapping rows, Delta Lake automatically detects the conflict at
# MAGIC commit time — no manual locking required.

# COMMAND ----------

print("""
Scenario: Two operators try to decommission the same cluster simultaneously.

  Transaction A                          Transaction B
  ─────────────                          ─────────────
  BEGIN TRANSACTION;                     BEGIN TRANSACTION;
  UPDATE health_events                   UPDATE health_events
    SET resolved_at = now()                SET resolved_at = now()
    WHERE cluster_id = 'cls-010';          WHERE cluster_id = 'cls-010';
  UPDATE cluster_inventory               -- (waiting for A to finish...)
    SET status = 'decommissioned'
    WHERE cluster_id = 'cls-010';
  COMMIT;  ✅ succeeds                   COMMIT;  ❌ fails!

  Error: ConcurrentModificationException
  "This transaction has conflicting commits from other transactions"

How it works:
  • Optimistic concurrency control — no locks acquired up front
  • Conflicts detected automatically at COMMIT time
  • First committer wins; second gets a clear, retryable error
  • Non-overlapping writes to the SAME table succeed concurrently
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Shallow Clones for Testing
# MAGIC
# MAGIC When you need a copy of a production table for testing or experimentation, a **shallow
# MAGIC clone** gives you an independent table that shares the source's data files — meaning
# MAGIC zero storage cost at creation time.
# MAGIC
# MAGIC | Clone Type | Storage Cost | Use Case |
# MAGIC |------------|-------------|----------|
# MAGIC | **Shallow** | Zero initially (copy-on-write) | Dev/test, short-lived experiments |
# MAGIC | **Deep** | Full copy of all data files | Long-lived forks, archival |
# MAGIC
# MAGIC **Scenario:** Clone production gold and source tables into a test schema, apply a proposed
# MAGIC formula change to the clone, and validate the output — all without touching production data.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 1: Create a test schema for isolation
# MAGIC CREATE SCHEMA IF NOT EXISTS anicholls.dgx_test_lab;
# MAGIC
# MAGIC -- Step 2: Shallow-clone the production tables
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_test_lab.gold_fleet_health
# MAGIC SHALLOW CLONE anicholls.dgx.gpu_telemetry;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_test_lab.gold_gpu_reliability
# MAGIC SHALLOW CLONE anicholls.dgx.gpu_health_events;
# MAGIC
# MAGIC -- Verify the clones have the same row counts
# MAGIC SELECT 'gold_fleet_health' AS table_name,
# MAGIC        (SELECT COUNT(*) FROM anicholls.dgx.gpu_telemetry) AS prod_rows,
# MAGIC        (SELECT COUNT(*) FROM anicholls.dgx_test_lab.gold_fleet_health) AS test_rows
# MAGIC UNION ALL
# MAGIC SELECT 'gold_gpu_reliability',
# MAGIC        (SELECT COUNT(*) FROM anicholls.dgx.gpu_health_events),
# MAGIC        (SELECT COUNT(*) FROM anicholls.dgx_test_lab.gold_gpu_reliability)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Step 3: Apply a proposed change to the TEST clone only
# MAGIC -- Example: changing the reliability score formula (increasing XID penalty from 2 to 5)
# MAGIC CREATE OR REPLACE TABLE anicholls.dgx_test_lab.gold_reliability_candidate AS
# MAGIC WITH event_metrics AS (
# MAGIC   SELECT
# MAGIC     gpu_id,
# MAGIC     COUNT(*) AS total_events,
# MAGIC     SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) AS critical_events,
# MAGIC     SUM(CASE WHEN severity = 'warning' THEN 1 ELSE 0 END) AS warning_events,
# MAGIC     SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) AS unresolved_events
# MAGIC   FROM anicholls.dgx_test_lab.gold_gpu_reliability
# MAGIC   GROUP BY gpu_id
# MAGIC ),
# MAGIC telemetry_metrics AS (
# MAGIC   SELECT
# MAGIC     gpu_id,
# MAGIC     SUM(ecc_errors_double_bit) AS total_ecc_double,
# MAGIC     SUM(CASE WHEN xid_error_code IS NOT NULL THEN 1 ELSE 0 END) AS total_xid_errors
# MAGIC   FROM anicholls.dgx_test_lab.gold_fleet_health
# MAGIC   GROUP BY gpu_id
# MAGIC )
# MAGIC SELECT
# MAGIC   COALESCE(e.gpu_id, t.gpu_id) AS gpu_id,
# MAGIC   COALESCE(e.total_events, 0) AS total_events,
# MAGIC   COALESCE(e.critical_events, 0) AS critical_events,
# MAGIC   -- NEW FORMULA: increased XID penalty from 2 to 5
# MAGIC   GREATEST(
# MAGIC     ROUND(
# MAGIC       100
# MAGIC       - (COALESCE(e.critical_events, 0) * 10)
# MAGIC       - (COALESCE(e.warning_events, 0) * 3)
# MAGIC       - (COALESCE(e.unresolved_events, 0) * 5)
# MAGIC       - (COALESCE(t.total_ecc_double, 0) * 15)
# MAGIC       - (COALESCE(t.total_xid_errors, 0) * 5),  -- Changed from 2 to 5
# MAGIC       2
# MAGIC     ),
# MAGIC     0
# MAGIC   ) AS reliability_score_candidate
# MAGIC FROM event_metrics e
# MAGIC FULL OUTER JOIN telemetry_metrics t ON e.gpu_id = t.gpu_id

# COMMAND ----------

# MAGIC %md
# MAGIC Now compare the candidate output against what the current formula would produce.
# MAGIC This is the core of the shallow clone pattern: **does my change produce acceptable
# MAGIC differences, without touching production?**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check the clone's history — version 0 is the CLONE, version 1 is our candidate table
# MAGIC DESCRIBE HISTORY anicholls.dgx_test_lab.gold_fleet_health

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Clean up the test schema
# MAGIC DROP SCHEMA IF EXISTS anicholls.dgx_test_lab CASCADE

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** Shallow clones are ideal for testing pipeline logic changes against
# MAGIC production-scale data without doubling storage costs. They reference the source's data
# MAGIC files until you write to the clone (copy-on-write). For complex pipelines, extend this
# MAGIC pattern with data contract assertions and metric drift detection to validate that your
# MAGIC changes produce acceptable results before promoting to production.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC | Feature | What We Demonstrated | Why It Matters |
# MAGIC |---------|---------------------|----------------|
# MAGIC | **ACID Transactions** | Atomic bulk-resolve of health events | Readers never see partial updates |
# MAGIC | **Data Versioning** | `DESCRIBE HISTORY` showing every operation | Full audit trail for compliance |
# MAGIC | **Time Travel** | `VERSION AS OF` / `TIMESTAMP AS OF` queries | Debug, audit, and recover historical data |
# MAGIC | **Multi-Table Transactions** | `BEGIN TRANSACTION` / `COMMIT` across 3 tables | Consistent fleet state during complex operations |
# MAGIC | **Conflict Detection** | Serializable isolation with optimistic concurrency | Safe concurrent operations without manual locks |
# MAGIC | **Shallow Clones** | `CREATE TABLE ... SHALLOW CLONE` for zero-copy testing | Test safely against production data at zero storage cost |
# MAGIC | **Streaming Time Travel** | Rewind API for pipeline-level recovery (notebook 09) | Coordinates Delta versions + streaming offsets in a single operation |
# MAGIC
# MAGIC **Delta Lake turns your data lake into a reliable, auditable, transactional system.**
# MAGIC
# MAGIC > **Looking ahead:** The time travel concepts in this notebook apply to batch operations
# MAGIC > on individual Delta tables. For streaming pipelines, Databricks offers **Streaming
# MAGIC > Time Travel** (Private Preview) — a Rewind API that coordinates Delta table versions,
# MAGIC > streaming offsets, and operator state across an entire pipeline DAG. See notebook 09
# MAGIC > for a full walkthrough using the fleet telemetry pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Cleanup
# MAGIC Uncomment and run the cell below to drop the lab schema when you're done.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP SCHEMA IF EXISTS anicholls.dgx_delta_lab CASCADE;
