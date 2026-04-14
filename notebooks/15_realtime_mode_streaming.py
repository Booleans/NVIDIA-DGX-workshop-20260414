# Databricks notebook source
# MAGIC %md
# MAGIC # Real-Time Mode in Structured Streaming
# MAGIC
# MAGIC Real-time mode is a trigger type for Structured Streaming that enables ultra-low latency
# MAGIC data processing — end-to-end latency as low as **5 milliseconds**. It's designed for
# MAGIC use cases where micro-batch latency (seconds to minutes) isn't fast enough.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | What Is Real-Time Mode? |
# MAGIC | **2** | When to Use It (and When Not To) |
# MAGIC | **3** | Example: Real-Time GPU Anomaly Detection |
# MAGIC | **4** | Example: Windowed Aggregation |
# MAGIC | **5** | Trigger Comparison |
# MAGIC | **6** | Architecture: Autoloader + Real-Time Mode |
# MAGIC
# MAGIC **Runtime:** DBR 17.1+ on dedicated classic compute &nbsp;|&nbsp; **Duration:** ~30 minutes
# MAGIC
# MAGIC **Important:** Real-time mode requires dedicated (single-user) classic compute — not
# MAGIC serverless. It currently supports Kafka and Kinesis as sources, not Delta or Auto Loader
# MAGIC directly.

# COMMAND ----------

dbutils.widgets.text("catalog", "anicholls", "Catalog")
dbutils.widgets.text("schema", "dgx", "Schema")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. What Is Real-Time Mode?
# MAGIC
# MAGIC Standard Structured Streaming uses **micro-batch** processing: it accumulates records
# MAGIC over a configurable interval (e.g., 10 seconds), then processes them as a batch. This
# MAGIC gives good throughput but introduces latency.
# MAGIC
# MAGIC Real-time mode changes the execution model:
# MAGIC - Executes long-running batches (default 5 minutes) with **simultaneous stage scheduling**
# MAGIC - All stages of the pipeline run concurrently, not sequentially
# MAGIC - Records flow through the pipeline as soon as they arrive
# MAGIC - End-to-end latency drops from seconds/minutes to **milliseconds**
# MAGIC
# MAGIC | Characteristic | Micro-Batch | Real-Time Mode |
# MAGIC |---------------|-------------|----------------|
# MAGIC | **Latency** | Seconds to minutes | As low as 5ms |
# MAGIC | **Throughput** | High (batch amortization) | Lower (per-record processing) |
# MAGIC | **Output mode** | Append, Update, Complete | Update only |
# MAGIC | **Sources** | Delta, Kafka, Kinesis, Auto Loader, etc. | Kafka, Kinesis only |
# MAGIC | **Sinks** | Delta, Kafka, Kinesis, etc. | Kafka, foreach only |
# MAGIC | **Compute** | Any (serverless, shared, dedicated) | Dedicated classic only |
# MAGIC | **Cost** | Lower (batch efficiency) | Higher (dedicated resources) |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. When to Use It (and When Not To)
# MAGIC
# MAGIC **Use real-time mode when:**
# MAGIC - Sub-second latency is a hard requirement
# MAGIC - You need to act on individual events as they arrive
# MAGIC - The use case justifies dedicated compute costs
# MAGIC
# MAGIC **Examples for GPU telemetry:**
# MAGIC - Immediate GPU failure detection (XID error -> instant alert)
# MAGIC - Real-time thermal protection (throttle before damage)
# MAGIC - Live operational dashboards with millisecond refresh
# MAGIC
# MAGIC **Use standard micro-batch when:**
# MAGIC - Latency of seconds to minutes is acceptable
# MAGIC - You need to write to Delta Lake (real-time mode doesn't support Delta as a sink)
# MAGIC - Cost efficiency matters more than latency
# MAGIC - You're using Auto Loader for file-based ingestion
# MAGIC
# MAGIC **For most Fleet Intelligence pipeline work**, standard micro-batch with Auto Loader or Zerobus is the
# MAGIC right choice. Real-time mode is for the narrow set of cases where sub-second response
# MAGIC is critical — like triggering immediate GPU shutdown on a critical hardware fault.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Example: Real-Time GPU Anomaly Detection
# MAGIC
# MAGIC **Scenario:** GPU telemetry streams from Kafka. Detect thermal anomalies (high temp,
# MAGIC low utilization) in real time and push alerts to a Kafka topic for immediate action.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
# MAGIC
# MAGIC # Define the telemetry schema
# MAGIC telemetry_schema = StructType([
# MAGIC     StructField("timestamp", TimestampType()),
# MAGIC     StructField("gpu_id", StringType()),
# MAGIC     StructField("cluster_id", StringType()),
# MAGIC     StructField("gpu_utilization_pct", DoubleType()),
# MAGIC     StructField("temperature_celsius", DoubleType()),
# MAGIC     StructField("power_draw_watts", DoubleType()),
# MAGIC     StructField("ecc_errors_double_bit", IntegerType()),
# MAGIC     StructField("xid_error_code", IntegerType()),
# MAGIC ])
# MAGIC
# MAGIC # Read from Kafka in real-time mode
# MAGIC raw_stream = (
# MAGIC     spark.readStream
# MAGIC     .format("kafka")
# MAGIC     .option("kafka.bootstrap.servers", "<broker-host>:9092")
# MAGIC     .option("subscribe", "gpu-telemetry")
# MAGIC     .option("startingOffsets", "latest")
# MAGIC     .load()
# MAGIC )
# MAGIC
# MAGIC # Parse the JSON payload
# MAGIC telemetry_stream = (
# MAGIC     raw_stream
# MAGIC     .select(F.from_json(F.col("value").cast("string"), telemetry_schema).alias("data"))
# MAGIC     .select("data.*")
# MAGIC )
# MAGIC
# MAGIC # Detect anomalies in real time
# MAGIC anomalies = (
# MAGIC     telemetry_stream
# MAGIC     .filter(
# MAGIC         # Thermal anomaly: hot GPU with low utilization
# MAGIC         ((F.col("temperature_celsius") > 85) & (F.col("gpu_utilization_pct") < 30))
# MAGIC         # Hardware fault: double-bit ECC error
# MAGIC         | (F.col("ecc_errors_double_bit") > 0)
# MAGIC         # Critical XID error
# MAGIC         | (F.col("xid_error_code").isin(48, 63, 64, 74, 79, 119))
# MAGIC     )
# MAGIC     .withColumn("alert_type",
# MAGIC         F.when(F.col("ecc_errors_double_bit") > 0, "ecc_critical")
# MAGIC          .when(F.col("xid_error_code").isNotNull(), "xid_critical")
# MAGIC          .otherwise("thermal_anomaly")
# MAGIC     )
# MAGIC     .withColumn("detected_at", F.current_timestamp())
# MAGIC )
# MAGIC
# MAGIC # Display in real-time mode — records appear as they're detected
# MAGIC display(anomalies, realTime="5 minutes", outputMode="update")
# MAGIC ```
# MAGIC
# MAGIC The `realTime="5 minutes"` parameter tells Spark to use real-time mode with a 5-minute
# MAGIC batch interval. Within that interval, records flow through with millisecond latency.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Example: Windowed Aggregation
# MAGIC
# MAGIC **Scenario:** Count XID errors per GPU per minute in real-time. This uses tumbling window
# MAGIC aggregation — one of the supported operators in real-time mode.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC # Tumbling window: XID error count per GPU per minute
# MAGIC xid_counts = (
# MAGIC     telemetry_stream
# MAGIC     .filter(F.col("xid_error_code").isNotNull())
# MAGIC     .groupBy(
# MAGIC         F.window("timestamp", "1 minute"),
# MAGIC         "gpu_id",
# MAGIC         "cluster_id",
# MAGIC     )
# MAGIC     .agg(
# MAGIC         F.count("*").alias("xid_error_count"),
# MAGIC         F.collect_set("xid_error_code").alias("xid_codes"),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC # Display with real-time trigger
# MAGIC display(xid_counts, realTime="5 minutes", outputMode="update")
# MAGIC ```
# MAGIC
# MAGIC **Supported aggregation operators in real-time mode:**
# MAGIC - `count`, `sum`, `avg`, `min`, `max`
# MAGIC - Tumbling windows (`F.window()`)
# MAGIC - Sliding windows
# MAGIC - `dropDuplicates` (with unbounded state)
# MAGIC
# MAGIC **Not supported:** Session windows, stream-to-stream joins, `mapGroupsWithState`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Trigger Comparison
# MAGIC
# MAGIC | Trigger | Syntax | Latency | Use Case |
# MAGIC |---------|--------|---------|----------|
# MAGIC | **Default micro-batch** | `.trigger(processingTime="10 seconds")` | ~10s+ | Standard ETL, pipeline processing |
# MAGIC | **Available now** | `.trigger(availableNow=True)` | N/A (batch) | Incremental batch — process all new data, then stop |
# MAGIC | **Continuous (legacy)** | `.trigger(continuous="1 second")` | ~1s | Deprecated predecessor to real-time mode |
# MAGIC | **Real-Time Mode** | `display(df, realTime="5 minutes")` | ~5ms | Ultra-low latency event processing |
# MAGIC
# MAGIC ### Writing to a sink (non-display) with real-time mode
# MAGIC
# MAGIC ```python
# MAGIC # Write anomalies to a Kafka alert topic in real-time
# MAGIC query = (
# MAGIC     anomalies
# MAGIC     .select(
# MAGIC         F.col("gpu_id").alias("key"),
# MAGIC         F.to_json(F.struct("*")).alias("value"),
# MAGIC     )
# MAGIC     .writeStream
# MAGIC     .format("kafka")
# MAGIC     .option("kafka.bootstrap.servers", "<broker-host>:9092")
# MAGIC     .option("topic", "gpu-alerts")
# MAGIC     .option("checkpointLocation", f"/tmp/{catalog}/{schema}/rt_alerts_checkpoint")
# MAGIC     .outputMode("update")
# MAGIC     .trigger(realTime="5 minutes")
# MAGIC     .start()
# MAGIC )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Architecture: Auto Loader + Real-Time Mode
# MAGIC
# MAGIC Real-time mode doesn't support Auto Loader or Delta as direct sources. But you can
# MAGIC combine them in a two-stage architecture:
# MAGIC
# MAGIC ```
# MAGIC Stage 1: Auto Loader (file-based ingestion)
# MAGIC ┌──────────┐     ┌──────────────┐     ┌─────────────┐
# MAGIC │ GPU Agent │────▶│ Cloud Storage │────▶│ Auto Loader │──▶ Delta Table
# MAGIC │ (files)   │     │ (S3/ADLS/GCS)│     │ (micro-batch)│
# MAGIC └──────────┘     └──────────────┘     └─────────────┘
# MAGIC
# MAGIC Stage 2: Real-Time Mode (Kafka-based alerts)
# MAGIC ┌──────────┐     ┌───────┐     ┌─────────────┐     ┌───────┐
# MAGIC │ GPU Agent │────▶│ Kafka │────▶│ Real-Time   │────▶│ Kafka │──▶ Alerting
# MAGIC │ (events)  │     │       │     │ Mode Stream │     │ Alerts│    System
# MAGIC └──────────┘     └───────┘     └─────────────┘     └───────┘
# MAGIC ```
# MAGIC
# MAGIC **Stage 1** handles bulk telemetry ingestion into the lakehouse (high throughput, seconds
# MAGIC latency). **Stage 2** handles critical events that need sub-second response (lower
# MAGIC throughput, millisecond latency).
# MAGIC
# MAGIC **Instructor Note:** For the Fleet Intelligence team, the practical recommendation is:
# MAGIC - **Standard pipeline work** (bronze/silver/gold, dashboards, analytics): Use Auto Loader
# MAGIC   or Zerobus with micro-batch triggers. This covers 95% of their use cases.
# MAGIC - **Real-time alerting** (GPU fallen off bus, critical XID errors): If they have Kafka in
# MAGIC   their architecture, real-time mode can provide immediate detection and response.
# MAGIC - Real-time mode requires dedicated classic compute and currently doesn't write to Delta,
# MAGIC   so it's a complement to the lakehouse pipeline, not a replacement for it.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Aspect | Detail |
# MAGIC |--------|--------|
# MAGIC | **Latency** | As low as 5ms end-to-end |
# MAGIC | **Sources** | Kafka, Kinesis (not Delta, not Auto Loader) |
# MAGIC | **Sinks** | Kafka, foreach (not Delta) |
# MAGIC | **Output mode** | Update only |
# MAGIC | **Compute** | Dedicated classic cluster (DBR 17.1+) |
# MAGIC | **Trigger syntax** | `display(df, realTime="5 min")` or `.trigger(realTime="5 min")` |
# MAGIC | **Best for** | Critical alerting where sub-second response is required |
# MAGIC | **Not for** | Standard ETL, analytics pipelines, cost-sensitive workloads |
