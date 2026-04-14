# Databricks notebook source
# MAGIC %md
# MAGIC # GPU Fleet Observability Pipeline (Python)
# MAGIC A Spark Declarative Pipeline that transforms raw DGX Cloud GPU telemetry
# MAGIC into actionable fleet health insights using the medallion architecture.
# MAGIC
# MAGIC This pipeline uses the current `pyspark.pipelines` API (imported as `dp`).
# MAGIC
# MAGIC **Source tables:** `anicholls.dgx.*`

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer
# MAGIC Raw ingestion with data quality expectations. Streaming tables support
# MAGIC incremental ingestion; expectations surface data quality issues.

# COMMAND ----------

@dp.table(
    name="anicholls.dgx.bronze_gpu_telemetry",
    comment="Raw GPU telemetry readings with quality expectations applied",
    table_properties={"quality": "bronze"},
)
@dp.expect("valid_gpu_id", "gpu_id IS NOT NULL")
@dp.expect("valid_timestamp", "timestamp IS NOT NULL")
@dp.expect_or_drop("reasonable_utilization", "gpu_utilization_pct IS NULL OR (gpu_utilization_pct >= 0 AND gpu_utilization_pct <= 100)")
def bronze_gpu_telemetry():
    return spark.readStream.table("anicholls.dgx.gpu_telemetry")

# COMMAND ----------

@dp.table(
    name="anicholls.dgx.bronze_health_events",
    comment="Raw GPU health and alert events",
    table_properties={"quality": "bronze"},
)
@dp.expect("valid_event_id", "event_id IS NOT NULL")
@dp.expect("valid_severity", "severity IN ('info', 'warning', 'critical')")
def bronze_health_events():
    return spark.readStream.table("anicholls.dgx.gpu_health_events")

# COMMAND ----------

@dp.table(
    name="anicholls.dgx.bronze_job_runs",
    comment="Raw ML job execution records",
    table_properties={"quality": "bronze"},
)
@dp.expect("valid_job_id", "job_id IS NOT NULL")
@dp.expect("valid_times", "start_time < end_time")
def bronze_job_runs():
    return spark.readStream.table("anicholls.dgx.job_runs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer
# MAGIC Cleaned, deduplicated, and enriched data. Joins telemetry and events
# MAGIC with cluster inventory to add dimensional context.

# COMMAND ----------

@dp.table(
    name="anicholls.dgx.silver_telemetry",
    comment="Deduplicated and cleaned GPU telemetry",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_temperature", "temperature_celsius BETWEEN -10 AND 100")
@dp.expect_or_drop("valid_power", "power_draw_watts > 0")
def silver_telemetry():
    return (
        spark.readStream.table("anicholls.dgx.bronze_gpu_telemetry")
        .dropDuplicates(["gpu_id", "timestamp"])
        .filter(F.col("gpu_utilization_pct").isNotNull())
    )

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.silver_telemetry_enriched",
    comment="Telemetry joined with cluster inventory for dimensional context",
    table_properties={"quality": "silver"},
)
def silver_telemetry_enriched():
    inventory = spark.read.table("anicholls.dgx.cluster_inventory")
    telemetry = spark.read.table("anicholls.dgx.silver_telemetry")

    return telemetry.join(
        inventory.select(
            "cluster_id", "gpu_model", "region", "customer_id", "cloud_provider"
        ).withColumnRenamed("cloud_provider", "inv_cloud_provider"),
        on="cluster_id",
        how="left",
    ).drop("inv_cloud_provider")

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.silver_health_enriched",
    comment="Health events enriched with cluster metadata and resolution time",
    table_properties={"quality": "silver"},
)
def silver_health_enriched():
    inventory = spark.read.table("anicholls.dgx.cluster_inventory")
    events = spark.read.table("anicholls.dgx.bronze_health_events")

    return (
        events.join(
            inventory.select("cluster_id", "gpu_model", "region", "customer_id"),
            on="cluster_id",
            how="left",
        )
        .withColumn(
            "time_to_resolve_min",
            F.round(
                (F.unix_timestamp("resolved_at") - F.unix_timestamp("timestamp")) / 60, 2
            ),
        )
        .withColumn("is_resolved", F.col("resolved_at").isNotNull())
    )

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.silver_job_enriched",
    comment="Job runs enriched with cluster metadata and computed metrics",
    table_properties={"quality": "silver"},
)
def silver_job_enriched():
    inventory = spark.read.table("anicholls.dgx.cluster_inventory")
    jobs = spark.read.table("anicholls.dgx.bronze_job_runs")

    return (
        jobs.join(
            inventory.select(
                "cluster_id", "cloud_provider", "gpu_model", "region", "customer_id",
                "gpu_count_per_node", "node_count",
            ),
            on="cluster_id",
            how="left",
        )
        .withColumn(
            "job_duration_hrs",
            F.round(
                (F.unix_timestamp("end_time") - F.unix_timestamp("start_time")) / 3600, 2
            ),
        )
        .withColumn(
            "total_gpus",
            F.col("gpu_count_per_node") * F.col("node_count"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer
# MAGIC Business-level aggregates for dashboards, alerting, and reporting.

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.gold_fleet_health_hourly",
    comment="Hourly fleet health metrics per cluster and cloud provider",
    table_properties={"quality": "gold"},
)
def gold_fleet_health_hourly():
    return (
        spark.read.table("anicholls.dgx.silver_telemetry_enriched")
        .withColumn("hour", F.date_trunc("hour", "timestamp"))
        .groupBy("hour", "cluster_id", "cloud_provider", "gpu_model", "region")
        .agg(
            F.count("*").alias("reading_count"),
            F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_gpu_util"),
            F.round(F.percentile_approx("gpu_utilization_pct", 0.95), 2).alias("p95_gpu_util"),
            F.round(F.avg("memory_utilization_pct"), 2).alias("avg_mem_util"),
            F.round(F.avg("temperature_celsius"), 2).alias("avg_temp_c"),
            F.round(F.max("temperature_celsius"), 2).alias("max_temp_c"),
            F.round(F.sum("power_draw_watts"), 2).alias("total_power_watts"),
            F.sum("ecc_errors_single_bit").alias("total_ecc_single"),
            F.sum("ecc_errors_double_bit").alias("total_ecc_double"),
            F.sum(F.when(F.col("xid_error_code").isNotNull(), 1).otherwise(0)).alias("xid_error_count"),
        )
    )

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.gold_gpu_reliability",
    comment="Per-GPU reliability scores based on events and telemetry errors",
    table_properties={"quality": "gold"},
)
def gold_gpu_reliability():
    event_metrics = (
        spark.read.table("anicholls.dgx.silver_health_enriched")
        .groupBy("gpu_id", "gpu_model", "cluster_id", "customer_id")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("severity") == "critical", 1).otherwise(0)).alias("critical_events"),
            F.sum(F.when(F.col("severity") == "warning", 1).otherwise(0)).alias("warning_events"),
            F.round(F.avg("time_to_resolve_min"), 2).alias("avg_resolve_time_min"),
            F.sum(F.when(~F.col("is_resolved"), 1).otherwise(0)).alias("unresolved_events"),
        )
    )

    telemetry_metrics = (
        spark.read.table("anicholls.dgx.silver_telemetry_enriched")
        .groupBy("gpu_id")
        .agg(
            F.count("*").alias("total_readings"),
            F.sum("ecc_errors_single_bit").alias("total_ecc_single"),
            F.sum("ecc_errors_double_bit").alias("total_ecc_double"),
            F.sum(F.when(F.col("xid_error_code").isNotNull(), 1).otherwise(0)).alias("total_xid_errors"),
        )
    )

    return (
        event_metrics.join(telemetry_metrics, on="gpu_id", how="outer")
        .fillna(0)
        .withColumn(
            "reliability_score",
            F.round(
                F.lit(100)
                - (F.col("critical_events") * 10)
                - (F.col("warning_events") * 3)
                - (F.col("unresolved_events") * 5)
                - (F.col("total_ecc_double") * 15)
                - (F.col("total_xid_errors") * 2),
                2,
            ),
        )
        .withColumn("reliability_score", F.greatest(F.col("reliability_score"), F.lit(0)))
    )

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.gold_customer_chargeback",
    comment="Per-customer GPU usage summary for multi-cloud billing and chargeback",
    table_properties={"quality": "gold"},
)
def gold_customer_chargeback():
    return (
        spark.read.table("anicholls.dgx.silver_job_enriched")
        .groupBy("customer_id", "gpu_model", "cloud_provider")
        .agg(
            F.count("*").alias("total_jobs"),
            F.round(F.sum("gpu_hours_consumed"), 2).alias("total_gpu_hours"),
            F.round(F.avg("peak_gpu_utilization"), 2).alias("avg_peak_utilization"),
            F.round(F.avg("job_duration_hrs"), 2).alias("avg_job_duration_hrs"),
            F.round(
                F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)) / F.count("*") * 100, 2
            ).alias("job_success_rate_pct"),
            F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias("failed_jobs"),
            F.countDistinct("cluster_id").alias("clusters_used"),
        )
        .withColumn(
            "estimated_cost_usd",
            F.round(
                F.col("total_gpu_hours")
                * F.when(F.col("gpu_model") == "A100", 2.50)
                .when(F.col("gpu_model") == "H100", 4.00)
                .when(F.col("gpu_model") == "H200", 5.50)
                .when(F.col("gpu_model") == "B200", 7.00)
                .otherwise(3.00),
                2,
            ),
        )
    )

# COMMAND ----------

@dp.materialized_view(
    name="anicholls.dgx.gold_anomaly_candidates",
    comment="GPUs flagged for anomalous behavior requiring investigation",
    table_properties={"quality": "gold"},
)
def gold_anomaly_candidates():
    telemetry = spark.read.table("anicholls.dgx.silver_telemetry_enriched")

    gpu_stats = telemetry.groupBy("gpu_id", "cluster_id", "gpu_model", "customer_id", "cloud_provider").agg(
        F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_util"),
        F.round(F.avg("temperature_celsius"), 2).alias("avg_temp"),
        F.round(F.stddev("temperature_celsius"), 2).alias("stddev_temp"),
        F.sum("ecc_errors_single_bit").alias("total_ecc_single"),
        F.sum("ecc_errors_double_bit").alias("total_ecc_double"),
        F.sum(F.when(F.col("xid_error_code").isNotNull(), 1).otherwise(0)).alias("total_xid_errors"),
        F.count("*").alias("total_readings"),
    )

    return (
        gpu_stats
        .withColumn(
            "anomaly_cooling_issue",
            (F.col("avg_temp") > 75) & (F.col("avg_util") < 30),
        )
        .withColumn(
            "anomaly_ecc_degradation",
            F.col("total_ecc_double") > 0,
        )
        .withColumn(
            "anomaly_frequent_xid",
            (F.col("total_xid_errors") / F.col("total_readings") * 100) > 0.5,
        )
        .withColumn(
            "anomaly_temp_instability",
            F.col("stddev_temp") > 10,
        )
        .withColumn(
            "anomaly_count",
            F.col("anomaly_cooling_issue").cast("int")
            + F.col("anomaly_ecc_degradation").cast("int")
            + F.col("anomaly_frequent_xid").cast("int")
            + F.col("anomaly_temp_instability").cast("int"),
        )
        .filter(F.col("anomaly_count") > 0)
        .orderBy(F.col("anomaly_count").desc())
    )
