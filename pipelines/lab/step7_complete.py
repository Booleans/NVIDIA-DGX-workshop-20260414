# Databricks notebook source
# MAGIC %md
# MAGIC # GPU Fleet Lab Pipeline (Python)
# MAGIC Complete medallion pipeline using the `pyspark.pipelines` API.
# MAGIC This is the Python equivalent of `step6_complete.sql`.
# MAGIC
# MAGIC **Required pipeline configuration:**
# MAGIC - `source_catalog` — catalog containing the raw GPU data (e.g. `anicholls`)
# MAGIC - `source_schema` — schema containing the raw GPU data (e.g. `dgx`)

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Read source location from pipeline configuration
SOURCE_CATALOG = spark.conf.get("source_catalog")
SOURCE_SCHEMA = spark.conf.get("source_schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer

# COMMAND ----------

@dp.table(
    name="bronze_gpu_telemetry",
    comment="Raw GPU telemetry with quality expectations",
    table_properties={"quality": "bronze"},
)
@dp.expect("valid_gpu_id", "gpu_id IS NOT NULL")
@dp.expect("valid_timestamp", "timestamp IS NOT NULL")
@dp.expect_or_drop(
    "reasonable_utilization",
    "gpu_utilization_pct IS NULL OR (gpu_utilization_pct >= 0 AND gpu_utilization_pct <= 100)",
)
def bronze_gpu_telemetry():
    return spark.readStream.table(f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gpu_telemetry")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer

# COMMAND ----------

@dp.table(
    name="silver_telemetry",
    comment="Cleaned GPU telemetry — invalid temperature and power readings dropped",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_temperature", "temperature_celsius BETWEEN -10 AND 100")
@dp.expect_or_drop("valid_power", "power_draw_watts > 0")
def silver_telemetry():
    return (
        spark.readStream.table("bronze_gpu_telemetry")
        .filter(F.col("gpu_utilization_pct").isNotNull())
    )

# COMMAND ----------

@dp.materialized_view(
    name="silver_telemetry_enriched",
    comment="Telemetry enriched with cluster inventory: GPU model, region, customer",
    table_properties={"quality": "silver"},
)
def silver_telemetry_enriched():
    inventory = spark.read.table(f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.cluster_inventory")
    telemetry = spark.read.table("silver_telemetry")

    return telemetry.join(
        inventory.select("cluster_id", "gpu_model", "region", "customer_id"),
        on="cluster_id",
        how="left",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer

# COMMAND ----------

@dp.materialized_view(
    name="gold_fleet_health_hourly",
    comment="Hourly fleet health: utilization, temperature, power, and error counts",
    table_properties={"quality": "gold"},
)
def gold_fleet_health_hourly():
    return (
        spark.read.table("silver_telemetry_enriched")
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
    name="gold_anomaly_candidates",
    comment="GPUs flagged for anomalous behavior requiring investigation",
    table_properties={"quality": "gold"},
)
def gold_anomaly_candidates():
    gpu_stats = (
        spark.read.table("silver_telemetry_enriched")
        .groupBy("gpu_id", "cluster_id", "gpu_model", "customer_id", "cloud_provider")
        .agg(
            F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_util"),
            F.round(F.avg("temperature_celsius"), 2).alias("avg_temp"),
            F.round(F.stddev("temperature_celsius"), 2).alias("stddev_temp"),
            F.sum("ecc_errors_single_bit").alias("total_ecc_single"),
            F.sum("ecc_errors_double_bit").alias("total_ecc_double"),
            F.sum(F.when(F.col("xid_error_code").isNotNull(), 1).otherwise(0)).alias("total_xid_errors"),
            F.count("*").alias("total_readings"),
        )
    )

    return (
        gpu_stats
        .withColumn("anomaly_cooling_issue", (F.col("avg_temp") > 75) & (F.col("avg_util") < 30))
        .withColumn("anomaly_ecc_degradation", F.col("total_ecc_double") > 0)
        .withColumn("anomaly_temp_instability", F.col("stddev_temp") > 10)
        .withColumn(
            "anomaly_count",
            F.col("anomaly_cooling_issue").cast("int")
            + F.col("anomaly_ecc_degradation").cast("int")
            + F.col("anomaly_temp_instability").cast("int"),
        )
        .filter(F.col("anomaly_count") > 0)
        .orderBy(F.col("anomaly_count").desc())
    )
