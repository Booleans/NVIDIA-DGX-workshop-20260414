# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase: Operational Database for GPU Fleet Management
# MAGIC
# MAGIC Lakebase Postgres brings fully managed OLTP (online transaction processing) to the
# MAGIC Lakehouse. It's a Postgres-compatible database that bridges the gap between analytical
# MAGIC workloads (Delta Lake) and operational workloads (low-latency point lookups, app backends).
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | Why Lakebase? The Analytics-to-Operations Gap |
# MAGIC | **2** | Synced Tables: Delta -> Lakebase (Reverse ETL) |
# MAGIC | **3** | Querying Lakebase from a Notebook |
# MAGIC | **4** | Lakehouse Sync: Lakebase -> Delta (SCD Type 2) |
# MAGIC | **5** | Full-Loop Architecture |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~35 minutes
# MAGIC
# MAGIC **Instructor Note:** Lakebase is ideal for the Fleet Intelligence team's operational use cases — ops
# MAGIC dashboards that need sub-10ms point lookups, ticketing systems that write back operational
# MAGIC state, and API backends that serve GPU health data to internal tools.

# COMMAND ----------

dbutils.widgets.text("catalog", "anicholls", "Catalog")
dbutils.widgets.text("schema", "dgx", "Schema")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Why Lakebase? The Analytics-to-Operations Gap
# MAGIC
# MAGIC The Fleet Intelligence team's analytical pipeline produces gold-layer tables like:
# MAGIC - `gold_fleet_health_hourly` — hourly utilization and temperature metrics
# MAGIC - `gold_gpu_reliability` — per-GPU reliability scores
# MAGIC - `gold_anomaly_candidates` — GPUs flagged for investigation
# MAGIC
# MAGIC These live in Delta Lake, optimized for analytical queries (aggregations, scans, joins).
# MAGIC But operational tools need something different:
# MAGIC
# MAGIC | Need | Delta Lake | Lakebase |
# MAGIC |------|-----------|----------|
# MAGIC | "Get reliability score for GPU X" | Table scan or filter (100ms+) | **Point lookup by primary key (<10ms)** |
# MAGIC | "Show all critical GPUs for cluster Y" | Range scan (seconds) | **Indexed query (<10ms)** |
# MAGIC | "Write a maintenance note for GPU X" | Not designed for single-row writes | **Standard INSERT/UPDATE** |
# MAGIC | "API backend for ops dashboard" | Requires Spark cluster | **Standard Postgres connection** |
# MAGIC
# MAGIC Lakebase fills this gap: **serve analytical results operationally and capture operational
# MAGIC state back into the lakehouse.**

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Synced Tables: Delta -> Lakebase (Reverse ETL)
# MAGIC
# MAGIC Synced tables replicate Delta tables into Lakebase Postgres automatically. This is
# MAGIC **reverse ETL** — moving analytical results into an operational database for low-latency
# MAGIC serving.
# MAGIC
# MAGIC ### Prerequisites
# MAGIC
# MAGIC Enable Change Data Feed (CDF) on the source tables for incremental sync:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Enable CDF on the source tables you want to sync to Lakebase
# MAGIC -- This is required for Triggered and Continuous sync modes
# MAGIC ALTER TABLE anicholls.dgx.gpu_health_events
# MAGIC SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create a synced table via the Python SDK
# MAGIC
# MAGIC ```python
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC from databricks.sdk.service.postgres import (
# MAGIC     SyncedTable,
# MAGIC     SyncedTableSyncedTableSpec,
# MAGIC     SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy,
# MAGIC )
# MAGIC
# MAGIC w = WorkspaceClient()
# MAGIC
# MAGIC # Sync the GPU health events table to Lakebase
# MAGIC synced_table = w.postgres.create_synced_table(
# MAGIC     synced_table=SyncedTable(spec=SyncedTableSyncedTableSpec(
# MAGIC         source_table_full_name="anicholls.dgx.gpu_health_events",
# MAGIC         project="projects/gpu-fleet-ops",
# MAGIC         branch="projects/gpu-fleet-ops/branches/production",
# MAGIC         primary_key_columns=["event_id"],
# MAGIC         scheduling_policy=SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy.CONTINUOUS,
# MAGIC         postgres_database="gpu_fleet_db",
# MAGIC         create_database_objects_if_missing=True,
# MAGIC     )),
# MAGIC     synced_table_id="anicholls.dgx.gpu_health_events",
# MAGIC ).wait()
# MAGIC
# MAGIC print(f"Synced table created: {synced_table.synced_table_id}")
# MAGIC ```
# MAGIC
# MAGIC ### Sync modes
# MAGIC
# MAGIC | Mode | Latency | Best For |
# MAGIC |------|---------|----------|
# MAGIC | **Snapshot** | Minutes | Tables where >10% of rows change per sync cycle |
# MAGIC | **Triggered** | On-demand | Tables synced on a known schedule (after pipeline refresh) |
# MAGIC | **Continuous** | ~15 seconds | Near-real-time operational serving |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Querying Lakebase from a Notebook
# MAGIC
# MAGIC Once data is synced, connect to Lakebase using any Postgres-compatible client.
# MAGIC From a Databricks notebook, use `psycopg2` for point lookups and operational queries.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC import psycopg2
# MAGIC
# MAGIC # Connection details from Lakebase project settings
# MAGIC conn = psycopg2.connect(
# MAGIC     host="<lakebase-project-host>.databricks.com",
# MAGIC     port=5432,
# MAGIC     dbname="gpu_fleet_db",
# MAGIC     user=dbutils.secrets.get("lakebase", "username"),
# MAGIC     password=dbutils.secrets.get("lakebase", "password"),
# MAGIC     sslmode="require",
# MAGIC )
# MAGIC
# MAGIC cursor = conn.cursor()
# MAGIC
# MAGIC # --- Point lookup: Get all events for a specific GPU ---
# MAGIC cursor.execute("""
# MAGIC     SELECT event_id, event_type, severity, resolved_at
# MAGIC     FROM dgx.gpu_health_events
# MAGIC     WHERE gpu_id = %s
# MAGIC     ORDER BY timestamp DESC
# MAGIC     LIMIT 10
# MAGIC """, ("cls-001-node-00-gpu-0",))
# MAGIC
# MAGIC for row in cursor.fetchall():
# MAGIC     print(row)
# MAGIC
# MAGIC # --- Range query: All unresolved critical events ---
# MAGIC cursor.execute("""
# MAGIC     SELECT gpu_id, event_type, timestamp
# MAGIC     FROM dgx.gpu_health_events
# MAGIC     WHERE severity = 'critical' AND resolved_at IS NULL
# MAGIC     ORDER BY timestamp DESC
# MAGIC """)
# MAGIC
# MAGIC unresolved = cursor.fetchall()
# MAGIC print(f"Unresolved critical events: {len(unresolved)}")
# MAGIC
# MAGIC cursor.close()
# MAGIC conn.close()
# MAGIC ```
# MAGIC
# MAGIC **Key point:** These queries run against Postgres, not Spark. Sub-10ms response times
# MAGIC are typical for indexed lookups — exactly what an ops dashboard or API needs.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Lakehouse Sync: Lakebase -> Delta (SCD Type 2)
# MAGIC
# MAGIC Operational systems write data too — maintenance tickets, operator notes, manual
# MAGIC overrides. **Lakehouse Sync** replicates these writes back to Delta Lake as SCD Type 2
# MAGIC history tables, preserving a full audit trail.
# MAGIC
# MAGIC ### Setup in Lakebase
# MAGIC
# MAGIC ```sql
# MAGIC -- In the Lakebase SQL editor: create a table for operational state
# MAGIC CREATE TABLE public.gpu_maintenance_tickets (
# MAGIC   ticket_id    SERIAL PRIMARY KEY,
# MAGIC   gpu_id       TEXT NOT NULL,
# MAGIC   cluster_id   TEXT NOT NULL,
# MAGIC   created_at   TIMESTAMP DEFAULT now(),
# MAGIC   status       TEXT DEFAULT 'open',
# MAGIC   priority     TEXT,
# MAGIC   description  TEXT,
# MAGIC   assigned_to  TEXT,
# MAGIC   resolved_at  TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- Enable replica identity for Lakehouse Sync
# MAGIC ALTER TABLE public.gpu_maintenance_tickets REPLICA IDENTITY FULL;
# MAGIC ```
# MAGIC
# MAGIC ### How it works
# MAGIC
# MAGIC Lakehouse Sync uses the Postgres write-ahead log (WAL) to capture every INSERT,
# MAGIC UPDATE, and DELETE. These are written to a Delta history table with SCD Type 2 columns:
# MAGIC
# MAGIC | Column | Purpose |
# MAGIC |--------|---------|
# MAGIC | `_change_type` | `insert`, `update_preimage`, `update_postimage`, or `delete` |
# MAGIC | `_timestamp` | Transaction commit time |
# MAGIC | `_lsn` | Log Sequence Number (ordering key) |
# MAGIC | `_xid` | Transaction ID |
# MAGIC
# MAGIC The destination table is named `lb_<table_name>_history` in Unity Catalog.
# MAGIC
# MAGIC ### Start sync via the UI
# MAGIC
# MAGIC 1. Open Lakebase Postgres from the app switcher
# MAGIC 2. Select your project and branch
# MAGIC 3. Go to **Branch overview** -> **Lakehouse sync** tab
# MAGIC 4. Click **Start sync** and configure source/destination schemas

# COMMAND ----------

# MAGIC %md
# MAGIC ### Query the synced history table in Databricks SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- After Lakehouse Sync is running, the history table appears in Unity Catalog
# MAGIC -- View the full change history of maintenance tickets
# MAGIC -- SELECT * FROM anicholls.dgx.lb_gpu_maintenance_tickets_history
# MAGIC -- ORDER BY _lsn DESC
# MAGIC -- LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create a current-state mirror view
# MAGIC
# MAGIC The history table contains every change. To get the current state (latest version of
# MAGIC each row), deduplicate by primary key:
# MAGIC
# MAGIC ```sql
# MAGIC -- Current state of all maintenance tickets
# MAGIC CREATE OR REPLACE VIEW anicholls.dgx.gpu_maintenance_tickets_current AS
# MAGIC SELECT * EXCEPT(rn)
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY ticket_id ORDER BY _lsn DESC) AS rn
# MAGIC   FROM anicholls.dgx.lb_gpu_maintenance_tickets_history
# MAGIC   WHERE _change_type IN ('insert', 'update_postimage', 'delete')
# MAGIC )
# MAGIC WHERE rn = 1
# MAGIC   AND _change_type != 'delete';
# MAGIC ```
# MAGIC
# MAGIC Now you can join operational ticket data with analytical telemetry data in standard
# MAGIC Databricks SQL:
# MAGIC
# MAGIC ```sql
# MAGIC -- Which GPUs have open maintenance tickets AND active anomaly flags?
# MAGIC SELECT
# MAGIC   t.gpu_id,
# MAGIC   t.priority,
# MAGIC   t.description,
# MAGIC   t.assigned_to,
# MAGIC   h.event_type,
# MAGIC   h.severity
# MAGIC FROM anicholls.dgx.gpu_maintenance_tickets_current t
# MAGIC JOIN anicholls.dgx.gpu_health_events h
# MAGIC   ON t.gpu_id = h.gpu_id
# MAGIC WHERE t.status = 'open'
# MAGIC   AND h.resolved_at IS NULL
# MAGIC   AND h.severity = 'critical';
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Full-Loop Architecture
# MAGIC
# MAGIC ```
# MAGIC ┌───────────────────────────────────────────────────────────────┐
# MAGIC │                    ANALYTICS (Lakehouse)                      │
# MAGIC │                                                               │
# MAGIC │  GPU Telemetry ──▶ Bronze ──▶ Silver ──▶ Gold Tables         │
# MAGIC │  Health Events                          │                     │
# MAGIC │  Job Runs                               │                     │
# MAGIC │                                         ▼                     │
# MAGIC │                              ┌──────────────────┐            │
# MAGIC │                              │ Synced Tables     │            │
# MAGIC │                              │ (Delta -> Lakebase)│           │
# MAGIC │                              └────────┬─────────┘            │
# MAGIC │                                       │                      │
# MAGIC ├───────────────────────────────────────┼──────────────────────┤
# MAGIC │                    OPERATIONS (Lakebase)                      │
# MAGIC │                                       ▼                      │
# MAGIC │                              ┌──────────────────┐            │
# MAGIC │                              │ Lakebase Postgres │            │
# MAGIC │                              │ • Point lookups   │            │
# MAGIC │                              │ • API backend     │            │
# MAGIC │                              │ • Ops dashboard   │            │
# MAGIC │                              └────────┬─────────┘            │
# MAGIC │                                       │                      │
# MAGIC │                              ┌────────▼─────────┐            │
# MAGIC │                              │ Maintenance       │            │
# MAGIC │                              │ Tickets, Notes    │            │
# MAGIC │                              │ (writes)          │            │
# MAGIC │                              └────────┬─────────┘            │
# MAGIC │                                       │                      │
# MAGIC ├───────────────────────────────────────┼──────────────────────┤
# MAGIC │                    BACK TO LAKEHOUSE                          │
# MAGIC │                                       ▼                      │
# MAGIC │                              ┌──────────────────┐            │
# MAGIC │                              │ Lakehouse Sync    │            │
# MAGIC │                              │ (Lakebase -> Delta)│           │
# MAGIC │                              │ SCD Type 2 history │           │
# MAGIC │                              └──────────────────┘            │
# MAGIC └───────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC **The data flows in a loop:**
# MAGIC 1. **Analytics produces insights** — gold tables with reliability scores, anomaly flags
# MAGIC 2. **Synced tables serve them operationally** — sub-10ms lookups for dashboards and APIs
# MAGIC 3. **Operators act on insights** — create maintenance tickets, write notes, update status
# MAGIC 4. **Lakehouse Sync captures actions** — every write replicated back as SCD Type 2 Delta
# MAGIC 5. **Analytics incorporates operational context** — join tickets with telemetry for richer analysis

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** This full-loop architecture directly supports Fleet Intelligence's Reactor workflow:
# MAGIC
# MAGIC - **Surface** (analytics): Bronze -> Silver -> Gold pipeline produces fleet intelligence
# MAGIC - **Prove** (dashboards): Synced tables serve gold data to Databricks dashboards via
# MAGIC   low-latency Lakebase queries
# MAGIC - **Refine** (operations): Ops teams act on insights — create tickets, update assignments
# MAGIC - **Xpose** (feedback loop): Lakehouse Sync brings operational state back to Delta for
# MAGIC   the next cycle of analytics
# MAGIC
# MAGIC Lakebase is not a replacement for Delta Lake — it's the operational complement that
# MAGIC closes the loop between analytics and action.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Direction | Mechanism | Latency | Use Case |
# MAGIC |-----------|-----------|---------|----------|
# MAGIC | Delta -> Lakebase | Synced tables | ~15s (continuous) | Serve analytics operationally |
# MAGIC | Lakebase -> Delta | Lakehouse Sync | Near-real-time | Capture operational writes as SCD Type 2 |
# MAGIC | App -> Lakebase | Standard Postgres | <10ms | Point lookups, writes, API backends |
# MAGIC | Lakebase -> App | Standard Postgres | <10ms | Dashboard queries, operational reads |
