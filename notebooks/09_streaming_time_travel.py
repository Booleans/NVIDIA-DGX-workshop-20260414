# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming Time Travel: Pipeline Recovery with the Rewind API
# MAGIC
# MAGIC When a streaming pipeline ingests bad data or applies broken logic, the corruption
# MAGIC propagates downstream through every table in the DAG. Delta Lake time travel
# MAGIC (notebook 04) lets you query or restore a *single table* to a prior version — but it
# MAGIC cannot roll back the streaming offsets, checkpoints, and operator state that the
# MAGIC pipeline uses to track its position in the source data.
# MAGIC
# MAGIC **Streaming Time Travel** solves this. The Rewind API restores a Spark Declarative
# MAGIC Pipeline to a prior consistent state — coordinating Delta table versions, streaming
# MAGIC offsets, and operator state in a single operation. After rewinding, a normal pipeline
# MAGIC update replays only the affected data range.
# MAGIC
# MAGIC | Section | Topic | What You'll See |
# MAGIC |---------|-------|-----------------|
# MAGIC | **1** | The Problem | Why `RESTORE TABLE` is not enough for streaming |
# MAGIC | **2** | Batch vs. Streaming Time Travel | Read-time queries vs. pipeline-level state rollback |
# MAGIC | **3** | Core Concepts | Rewind, Rewind Point, Replay |
# MAGIC | **4** | Prerequisites & Limitations | PrPr-1 scope: what is and isn't supported |
# MAGIC | **5** | Scenario: Corrupted Telemetry | Bad firmware inflates temperatures in the fleet pipeline |
# MAGIC | **6** | Step 1: Stop the Pipeline | CLI command to halt before rewind |
# MAGIC | **7** | Step 2: Rewind via CLI | Full `rewind_spec` JSON targeting a timestamp |
# MAGIC | **8** | Step 3: Replay | Normal pipeline update reprocesses from the rewind point |
# MAGIC | **9** | CASCADE Behavior | How rewinding one table cascades through the DAG |
# MAGIC | **10** | Retention Considerations | Delta log and checkpoint retention limits |
# MAGIC | **11** | Rewind vs. Other Recovery Methods | When to use Rewind vs. RESTORE vs. full refresh |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~25 minutes &nbsp;|&nbsp; **Mode:** Demonstration (CLI commands shown inline)
# MAGIC
# MAGIC **Status:** This feature is in **Private Preview (PrPr-1)** as of January 2026. The Rewind API
# MAGIC is accessed via the Databricks CLI (v0.283.0+) or REST API. Contact your Databricks
# MAGIC account team to enroll your workspace.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. The Problem: Why RESTORE TABLE Is Not Enough
# MAGIC
# MAGIC Consider our GPU fleet pipeline (`pipelines/gpu_fleet_pipeline_sql.sql`). It streams
# MAGIC telemetry from `anicholls.dgx.gpu_telemetry` through bronze, silver, and gold layers.
# MAGIC Each pipeline run advances two things:
# MAGIC
# MAGIC 1. **Delta table versions** — new rows appended to bronze, silver, and gold tables
# MAGIC 2. **Streaming offsets** — the checkpoint that tracks which source records have been processed
# MAGIC
# MAGIC If bad data enters the pipeline and you run `RESTORE TABLE bronze_gpu_telemetry TO
# MAGIC VERSION AS OF 42`, the table data rolls back — but the streaming checkpoint still
# MAGIC points past the bad records. On the next pipeline run, those records are skipped
# MAGIC because the checkpoint says "already processed." The corrected data never flows
# MAGIC through.
# MAGIC
# MAGIC The inverse is also broken: if you delete the checkpoint but don't restore the table,
# MAGIC the pipeline reprocesses *everything* from the beginning, duplicating data and
# MAGIC potentially running for hours.
# MAGIC
# MAGIC **Streaming Time Travel solves this by rolling back table versions and streaming
# MAGIC offsets together**, so the next pipeline run reprocesses exactly the right data range.

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** This is the core "aha moment" for the audience. The distinction
# MAGIC between table state and streaming state is subtle but critical. Draw the analogy:
# MAGIC RESTORE TABLE is like rewinding a video but leaving the audio playing — they go out
# MAGIC of sync. Rewind rolls back both tracks together.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Batch vs. Streaming Time Travel
# MAGIC
# MAGIC | | Batch Time Travel (Notebook 04) | Streaming Time Travel (This Notebook) |
# MAGIC |---|---|---|
# MAGIC | **Scope** | Single Delta table | Entire pipeline branch (tables + offsets + state) |
# MAGIC | **Operation** | Read-time: query a historical version | Write-time: reset pipeline state so the next run starts from an earlier point |
# MAGIC | **Syntax** | `SELECT ... VERSION AS OF 5` | `databricks pipelines start-update ... --json '{rewind_spec: ...}'` |
# MAGIC | **What it restores** | Delta table data | Delta table versions + streaming source offsets + operator state |
# MAGIC | **Use case** | Debug, audit, recover a single table | Recover a streaming pipeline from bad data or logic bugs |
# MAGIC | **Downstream impact** | None — it's a read-only query | CASCADE: all downstream tables in the pipeline are also rewound |
# MAGIC | **Execution** | Immediate (query returns historical data) | Two-phase: rewind (metadata), then replay (pipeline update) |
# MAGIC
# MAGIC **Key insight:** Batch time travel answers "what did this table look like at that point?"
# MAGIC Streaming Time Travel answers "roll this pipeline back to that point and reprocess."

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Core Concepts
# MAGIC
# MAGIC ### Rewind
# MAGIC A rewind restores pipeline state to a point in time at or before a user-specified
# MAGIC timestamp. The system resolves this to the closest valid **rewind point** — the latest
# MAGIC internally consistent snapshot available before the requested time.
# MAGIC
# MAGIC Rewinding is a **metadata-only** operation. It restores Delta table versions, resets
# MAGIC streaming source offsets, and reconstructs operator state using checkpoint data.
# MAGIC No user code runs during a rewind. The operation is **non-destructive** — historical
# MAGIC Delta versions and checkpoint data are not deleted.
# MAGIC
# MAGIC ### Rewind Point
# MAGIC A rewind point captures a consistent view of pipeline state. It aligns Delta table
# MAGIC versions with streaming checkpoints and source offsets so that downstream replay can
# MAGIC proceed deterministically.
# MAGIC
# MAGIC The requested timestamp is an **upper bound**, not a guarantee. The system selects the
# MAGIC closest valid rewind point at or before that timestamp. If required metadata has been
# MAGIC vacuumed or expired, the rewind fails.
# MAGIC
# MAGIC ### Replay
# MAGIC Replay occurs when the pipeline is started after a rewind. The pipeline processes data
# MAGIC from the rewind point forward using the **current** pipeline definition. This means you
# MAGIC can fix your code or add an expectation *before* replaying.
# MAGIC
# MAGIC Replay follows normal pipeline execution: triggered pipelines replay on the next
# MAGIC update, materialized views recompute on the next refresh. Once caught up, the pipeline
# MAGIC resumes normal incremental processing of new data.
# MAGIC
# MAGIC ```
# MAGIC Timeline:
# MAGIC
# MAGIC   ──────────────────────────────────────────────────────► time
# MAGIC   │                    │                │
# MAGIC   │ good data          │ bad data        │ detected
# MAGIC   │ ingested           │ enters          │
# MAGIC   │                    │                │
# MAGIC   ▼                    ▼                ▼
# MAGIC   ┌────────────────────┐                ┌─────────────┐
# MAGIC   │ Rewind to here     │                │ Rewind      │
# MAGIC   │ (rewind point)     │                │ issued here │
# MAGIC   └────────────────────┘                └─────────────┘
# MAGIC
# MAGIC   After rewind + fix + replay:
# MAGIC   ──────────────────────────────────────────────────────► time
# MAGIC   │                    │                             │
# MAGIC   │ good data          │ corrected data replayed     │ new data
# MAGIC   │ (preserved)        │ with fixed logic            │ resumes
# MAGIC   ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Prerequisites & Limitations (Private Preview 1)
# MAGIC
# MAGIC Streaming Time Travel is in **Private Preview (PrPr-1)** as of January 2026. The
# MAGIC current preview has a constrained scope — here is what is and isn't supported:
# MAGIC
# MAGIC | Category | Supported | Not Yet Supported |
# MAGIC |----------|-----------|-------------------|
# MAGIC | **Pipeline types** | Lakeflow Spark Declarative Pipelines | Structured Streaming jobs outside SDP |
# MAGIC | **Trigger mode** | Triggered pipelines only | Continuous mode, Real-Time Mode |
# MAGIC | **Pipeline state** | Pipeline must be stopped before rewind | Online/in-place rewind |
# MAGIC | **Rewind target** | Timestamp-based (closest valid rewind point) | Explicit version-based rewind |
# MAGIC | **Rewind semantics** | CASCADE required (dataset + all downstream) | Partial DAG rewind without cascade |
# MAGIC | **Sources** | Kafka, Delta tables, Streaming Tables | Autoloader, cloud files, Kinesis |
# MAGIC | **Sinks** | Streaming Tables, Materialized Views | foreach, foreachBatch, Kafka sinks |
# MAGIC | **State restored** | Source offsets, Delta table versions (stateless queries only) | Operator state for stateful queries |
# MAGIC | **Replay** | Manual — normal pipeline update after rewind | Automatic replay as part of rewind |
# MAGIC | **Dry run** | Not available | Dry run, validate-only, preview tooling |
# MAGIC | **Interfaces** | REST API, CLI | UI, SQL |
# MAGIC
# MAGIC **Requirements:**
# MAGIC - Databricks CLI v0.283.0 or later (`databricks -v` to check)
# MAGIC - Workspace enrolled in the Streaming Time Travel Private Preview
# MAGIC - Pipeline using Spark Declarative Pipelines in triggered mode

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** Our fleet pipeline (`pipelines/gpu_fleet_pipeline_sql.sql`) checks
# MAGIC every box — it uses triggered SDP, reads from Delta sources via `STREAM()`, and writes
# MAGIC to Streaming Tables and Materialized Views. Real-Time Mode (notebook 15) is **not**
# MAGIC supported for Rewind in the current preview — call this out if the audience asks. The
# MAGIC feature targets the common case of triggered batch-style streaming pipelines, not
# MAGIC low-latency real-time workloads.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Scenario: Bad Firmware Corrupts Gold Aggregates
# MAGIC
# MAGIC A firmware update (`v2.1.3`) deployed to nodes in cluster `cls-007` introduces a
# MAGIC calibration bug — `temperature_celsius` values are reported **20 degrees too high**
# MAGIC for 4 hours before the operations team identifies the issue.
# MAGIC
# MAGIC **Timeline:**
# MAGIC - `2026-03-15 14:00 UTC` — Firmware v2.1.3 rolled out to `cls-007`
# MAGIC - `2026-03-15 14:00 – 18:00 UTC` — Pipeline runs twice (hourly triggered), ingesting inflated temperatures
# MAGIC - `2026-03-15 18:00 UTC` — Ops team notices `gold_anomaly_candidates` flagging healthy GPUs as having cooling issues
# MAGIC
# MAGIC The silver expectation (`BETWEEN -10 AND 100`) doesn't catch this — the inflated
# MAGIC values (85-95C) are within the valid range. But downstream, the gold layer is now
# MAGIC corrupted:
# MAGIC - `gold_fleet_health_hourly` shows inflated `avg_temp_c` and `max_temp_c`
# MAGIC - `gold_anomaly_candidates` flags GPUs with `anomaly_cooling_issue = true` and `anomaly_temp_instability = true` when they are actually healthy

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Demonstrate the corruption: GPUs in cls-007 are flagged as anomalous
# MAGIC -- due to inflated temperature readings from the firmware bug.
# MAGIC --
# MAGIC -- In a live demo, this query would show the false positives.
# MAGIC
# MAGIC SELECT
# MAGIC   gpu_id,
# MAGIC   cluster_id,
# MAGIC   gpu_model,
# MAGIC   avg_temp,
# MAGIC   avg_util,
# MAGIC   anomaly_cooling_issue,
# MAGIC   anomaly_temp_instability,
# MAGIC   anomaly_count
# MAGIC FROM anicholls.dgx_pipelines.gold_anomaly_candidates
# MAGIC WHERE cluster_id = 'cls-007'
# MAGIC ORDER BY anomaly_count DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** If the pipeline hasn't been run with corrupted data, you can
# MAGIC describe the scenario verbally and walk through the CLI commands as a code review.
# MAGIC The key teaching point is the *workflow*, not the specific query results.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Step 1: Stop the Pipeline
# MAGIC
# MAGIC The pipeline **must be stopped** before issuing a rewind. If the pipeline is running,
# MAGIC the rewind operation will fail.

# COMMAND ----------

# MAGIC %md
# MAGIC ```bash
# MAGIC # Stop the pipeline before rewinding
# MAGIC databricks pipelines stop <pipeline-id>
# MAGIC ```
# MAGIC
# MAGIC Replace `<pipeline-id>` with the pipeline's UUID. You can find this in the pipeline
# MAGIC UI or by running `databricks pipelines list-pipelines`.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Step 2: Rewind via the CLI
# MAGIC
# MAGIC Issue the rewind by calling `databricks pipelines start-update` with a `rewind_spec`.
# MAGIC We target 5 minutes before the bad data started flowing (13:55 UTC) to ensure we
# MAGIC land on a clean rewind point.

# COMMAND ----------

# MAGIC %md
# MAGIC ```bash
# MAGIC databricks pipelines start-update <pipeline-id> --json '{
# MAGIC   "cause": "API_CALL",
# MAGIC   "rewind_spec": {
# MAGIC     "rewind_timestamp": "2026-03-15T13:55:00Z",
# MAGIC     "dry_run": false,
# MAGIC     "datasets": [{
# MAGIC       "identifier": "anicholls.dgx_pipelines.bronze_gpu_telemetry"
# MAGIC     }]
# MAGIC   }
# MAGIC }'
# MAGIC ```
# MAGIC
# MAGIC **What happens:**
# MAGIC 1. The system finds the closest valid rewind point at or before `2026-03-15T13:55:00Z`
# MAGIC 2. `bronze_gpu_telemetry` is restored to its Delta version at that point
# MAGIC 3. The streaming checkpoint for `bronze_gpu_telemetry` is reset to match
# MAGIC 4. All downstream tables are **cascaded** (see section 9)
# MAGIC 5. The pipeline remains idle — no data is reprocessed yet
# MAGIC
# MAGIC **Parameters:**
# MAGIC - `rewind_timestamp` — Upper bound for the rewind point. Required.
# MAGIC - `dry_run` — Not functional in PrPr-1 (always pass `false`). Dry-run validation is planned for a future milestone.
# MAGIC - `datasets` — Optional list of specific datasets to rewind. Omit to rewind the entire pipeline. When specified, all downstream datasets are also rewound (CASCADE).

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** The `datasets` field is where you scope the blast radius. By
# MAGIC targeting `bronze_gpu_telemetry` specifically, only the telemetry branch of the DAG
# MAGIC is affected. The health events and job runs branches are untouched. If we omitted
# MAGIC `datasets`, the *entire* pipeline would be rewound — unnecessary in this scenario.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Step 3: Replay
# MAGIC
# MAGIC After the rewind completes, fix the upstream issue (correct the firmware data or add
# MAGIC a tighter expectation), then start a normal pipeline update. The pipeline picks up from
# MAGIC the rewind point and reprocesses forward.

# COMMAND ----------

# MAGIC %md
# MAGIC ```bash
# MAGIC # Optional: before replaying, add a tighter expectation to catch the firmware bug.
# MAGIC # For example, add to silver_telemetry in the pipeline SQL:
# MAGIC #   CONSTRAINT firmware_sanity EXPECT (temperature_celsius < 80 OR gpu_utilization_pct > 50)
# MAGIC #     ON VIOLATION DROP ROW
# MAGIC
# MAGIC # Replay — a normal pipeline update, no rewind_spec needed
# MAGIC databricks pipelines start-update <pipeline-id> --json '{
# MAGIC   "cause": "API_CALL"
# MAGIC }'
# MAGIC ```
# MAGIC
# MAGIC **What happens during replay:**
# MAGIC 1. The pipeline starts from the rewind point (the checkpoint now points to `2026-03-15T13:55:00Z`)
# MAGIC 2. Bronze reprocesses all telemetry from that timestamp forward
# MAGIC 3. Silver applies the current pipeline logic (including any new expectations you added)
# MAGIC 4. Gold aggregates are recomputed from the corrected silver data
# MAGIC 5. Once caught up to the present, the pipeline resumes normal incremental processing
# MAGIC
# MAGIC **Important:** The farther back you rewind, the longer replay takes. For a 4-hour
# MAGIC window in a triggered pipeline, this is typically fast. For rewinding days or weeks,
# MAGIC plan for longer replay times.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9. CASCADE Behavior
# MAGIC
# MAGIC When you rewind a dataset, **all downstream datasets in the same pipeline are
# MAGIC automatically rewound** to maintain consistency. In the current preview, CASCADE
# MAGIC is always applied — you cannot rewind a single table without also rewinding its
# MAGIC dependents.
# MAGIC
# MAGIC Our fleet pipeline DAG:
# MAGIC
# MAGIC ```
# MAGIC Telemetry branch (REWOUND):
# MAGIC   bronze_gpu_telemetry  ──►  silver_telemetry  ──►  silver_telemetry_enriched
# MAGIC       (streaming table)      (streaming table)      (materialized view)
# MAGIC                                                           │
# MAGIC                                                    ┌──────┴──────┐
# MAGIC                                                    ▼             ▼
# MAGIC                                          gold_fleet_health   gold_anomaly
# MAGIC                                          _hourly             _candidates
# MAGIC                                          (materialized view) (materialized view)
# MAGIC
# MAGIC Health events branch (NOT AFFECTED):
# MAGIC   bronze_health_events ──►  silver_health_enriched  ──►  gold_gpu_reliability
# MAGIC
# MAGIC Job runs branch (NOT AFFECTED):
# MAGIC   bronze_job_runs  ──►  silver_job_enriched  ──►  gold_customer_chargeback
# MAGIC ```
# MAGIC
# MAGIC By specifying `datasets: [{"identifier": "anicholls.dgx_pipelines.bronze_gpu_telemetry"}]`,
# MAGIC only the telemetry branch is rewound. The health events and job runs branches
# MAGIC continue uninterrupted.
# MAGIC
# MAGIC **Materialized views** in the cascade are restored to their prior Delta table version.
# MAGIC On the next refresh, they recompute from the restored upstream data. Note that
# MAGIC incremental recomputation is not guaranteed after rewind — a full recompute may occur.

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** CASCADE is the key design decision. Without it, you could end up
# MAGIC with `gold_fleet_health_hourly` still referencing data that was rolled back from
# MAGIC `silver_telemetry_enriched` — a consistency violation. CASCADE prevents this by
# MAGIC ensuring the entire branch is at a consistent point in time.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 10. Retention Considerations
# MAGIC
# MAGIC Rewind depends on Delta transaction logs and streaming checkpoints still existing at
# MAGIC the target timestamp. If they have been cleaned up, the rewind fails.
# MAGIC
# MAGIC | What | Default Retention | Impact |
# MAGIC |------|-------------------|--------|
# MAGIC | Delta transaction log | 30 days (`delta.logRetentionDuration`) | Limits how far back table versions can be resolved |
# MAGIC | Delta data files (VACUUM) | 7 days (`delta.deletedFileRetentionDuration`) | Old data files needed for replay may be gone |
# MAGIC | Streaming checkpoints | ~100 recent batches (approximate) | Offset history limits rewind granularity |
# MAGIC
# MAGIC **Recommendations for critical pipelines:**
# MAGIC - Increase `delta.logRetentionDuration` to cover your expected recovery window
# MAGIC - Align VACUUM schedules with your rewind requirements — aggressive vacuuming limits recovery
# MAGIC - Monitor checkpoint retention if your pipeline processes many micro-batches per day
# MAGIC
# MAGIC ```sql
# MAGIC -- Example: extend retention on a streaming table to support longer rewind windows
# MAGIC ALTER TABLE anicholls.dgx_pipelines.bronze_gpu_telemetry
# MAGIC SET TBLPROPERTIES (
# MAGIC   'delta.logRetentionDuration' = 'interval 60 days',
# MAGIC   'delta.deletedFileRetentionDuration' = 'interval 30 days'
# MAGIC );
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 11. Rewind vs. Other Recovery Methods
# MAGIC
# MAGIC | Method | Scope | What It Restores | Best For |
# MAGIC |--------|-------|------------------|----------|
# MAGIC | `RESTORE TABLE` (notebook 04) | Single Delta table | Delta table version only | Batch table corruption, accidental deletes |
# MAGIC | Full pipeline refresh | Entire pipeline from scratch | Drops all state, reprocesses everything | Total corruption, major schema changes |
# MAGIC | **Rewind API** (this notebook) | Pipeline branch | Delta versions + streaming offsets + operator state | Targeted recovery from bad data or logic bugs in a time window |
# MAGIC
# MAGIC **Rewind is the surgical option.** It preserves data before the corruption window and
# MAGIC avoids reprocessing the full history. Full refresh is the nuclear option — use it when
# MAGIC the pipeline is too corrupted to rewind. `RESTORE TABLE` is for batch tables and does
# MAGIC not reset streaming state.
# MAGIC
# MAGIC **When NOT to use Rewind:**
# MAGIC - The pipeline uses continuous or real-time mode (not supported in PrPr-1)
# MAGIC - The corruption is in a stateful operator like `mapGroupsWithState` (operator state rewind is not supported yet)
# MAGIC - The required Delta versions or checkpoints have been vacuumed — a full refresh is the only option
# MAGIC - You need to make incompatible schema changes (e.g., changing grouping keys) — replay will fail

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC | Concept | What We Covered | Why It Matters |
# MAGIC |---------|----------------|----------------|
# MAGIC | **The Problem** | `RESTORE TABLE` does not reset streaming offsets | Table state and streaming state must be rolled back together |
# MAGIC | **Rewind** | Metadata-only rollback of a pipeline to a timestamp | Fast, non-destructive, scoped to a pipeline branch |
# MAGIC | **Replay** | Normal pipeline update after rewind | Fix code first, then reprocess only the affected data range |
# MAGIC | **CASCADE** | Downstream tables are automatically rewound | Prevents consistency violations in the pipeline DAG |
# MAGIC | **Retention** | Depends on Delta logs and streaming checkpoints | Plan retention settings around your recovery requirements |
# MAGIC | **Rewind vs. Alternatives** | Surgical recovery between RESTORE and full refresh | Right tool for targeted streaming pipeline recovery |
# MAGIC
# MAGIC **Streaming Time Travel extends the reliability guarantees of Delta Lake from
# MAGIC individual tables to entire streaming pipelines.** As the DGX fleet grows and
# MAGIC pipeline complexity increases, the ability to precisely recover from data issues
# MAGIC without full reprocessing becomes critical for operational efficiency.
# MAGIC
# MAGIC **Next steps:** Contact your Databricks account team to enroll in the Streaming Time
# MAGIC Travel Private Preview. The Rewind API is available via CLI (v0.283.0+) and REST API.
