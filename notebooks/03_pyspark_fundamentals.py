# Databricks notebook source
# MAGIC %md
# MAGIC # PySpark Fundamentals: GPU Fleet Analytics
# MAGIC
# MAGIC Learn the core PySpark DataFrame API through hands-on GPU fleet monitoring scenarios.
# MAGIC Every example uses real-world telemetry, health events, and job data from a DGX cluster fleet.
# MAGIC
# MAGIC | Section | Topic | Scenario |
# MAGIC |---------|-------|----------|
# MAGIC | **1** | Reading Tables | Load the four GPU fleet Delta tables |
# MAGIC | **2** | Inspecting DataFrames | Schema, row counts, and summary statistics |
# MAGIC | **3** | Selecting & Aliasing | Compute total GPUs per cluster |
# MAGIC | **4** | Filtering Rows | Find critical events and sensor glitches |
# MAGIC | **5** | Transforming Columns | Classify utilization, flag thermal anomalies |
# MAGIC | **6** | Aggregations | Fleet stats by cloud provider and GPU model |
# MAGIC | **7** | Sorting | Top-N hottest GPUs and most expensive jobs |
# MAGIC | **8** | Joins | Enrich telemetry with cluster metadata |
# MAGIC | **9** | Window Functions | Rolling averages and ranking |
# MAGIC | **10** | Data Quality | Nulls, duplicates, and sensor glitches |
# MAGIC | **11** | Writing Delta Tables | Persist cleaned data |
# MAGIC | **12** | SQL Interop | Move between PySpark and SQL |
# MAGIC | **13** | User-Defined Functions | Custom Python logic as Spark UDFs |
# MAGIC | **14** | Performance Tips | Caching, partitioning, and explain plans |
# MAGIC | **15** | Quick Reference | PySpark cheat sheet |
# MAGIC
# MAGIC **Runtime:** DBR 14.0+ &nbsp;|&nbsp; **Duration:** ~75 minutes &nbsp;|&nbsp; **Mode:** Read-only against source tables (writes go to a separate lab schema)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Reading Delta Tables
# MAGIC
# MAGIC `spark.table()` reads a Unity Catalog table into a DataFrame. This is **lazy** — Spark
# MAGIC builds an execution plan but doesn't read data until an **action** (like `display()` or
# MAGIC `count()`) triggers it.

# COMMAND ----------

inventory_df = spark.table("anicholls.dgx.cluster_inventory")
telemetry_df = spark.table("anicholls.dgx.gpu_telemetry")
health_df    = spark.table("anicholls.dgx.gpu_health_events")
jobs_df      = spark.table("anicholls.dgx.job_runs")

print("Tables loaded (no data read yet — Spark is lazy!)")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Inspecting DataFrames
# MAGIC
# MAGIC Before transforming data, inspect what you're working with:
# MAGIC
# MAGIC | Method | What it does |
# MAGIC |--------|-------------|
# MAGIC | `display(df)` | Databricks rich HTML table (up to 1000 rows) |
# MAGIC | `df.printSchema()` | Column names and data types |
# MAGIC | `df.count()` | Total number of rows (triggers a Spark job) |
# MAGIC | `df.describe()` | Summary statistics for numeric columns |

# COMMAND ----------

# The cluster inventory is small (50 rows) — display it fully
display(inventory_df)

# COMMAND ----------

# Inspect the schema of our largest table
telemetry_df.printSchema()

# COMMAND ----------

# count() is an action — watch the Spark job execute
print(f"Telemetry rows: {telemetry_df.count():,}")
print(f"Health events:  {health_df.count():,}")
print(f"Job runs:       {jobs_df.count():,}")

# COMMAND ----------

# Summary statistics for the telemetry table
telemetry_df.describe().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Selecting Columns & Aliasing
# MAGIC
# MAGIC `select()` picks specific columns. You can reference columns as strings or with `F.col()`.
# MAGIC Use `alias()` to rename columns, and build computed columns from expressions.

# COMMAND ----------

# Compute total GPUs per cluster
inventory_df.select(
    "cluster_id",
    "gpu_model",
    F.col("gpu_count_per_node").alias("gpus_per_node"),
    F.col("node_count").alias("nodes"),
    (F.col("gpu_count_per_node") * F.col("node_count")).alias("total_gpus"),
).display()

# COMMAND ----------

# Select and round telemetry readings
telemetry_df.select(
    "timestamp",
    "gpu_id",
    F.round("gpu_utilization_pct", 1).alias("gpu_util"),
    F.round("temperature_celsius", 1).alias("temp_c"),
    F.round("power_draw_watts", 0).alias("power_w"),
).limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Filtering Rows
# MAGIC
# MAGIC `filter()` and `where()` are identical — use whichever reads better.
# MAGIC
# MAGIC Common patterns:
# MAGIC - Comparison: `F.col("x") == "value"`, `F.col("x") > 100`
# MAGIC - Multiple values: `F.col("x").isin("a", "b")`
# MAGIC - Range: `F.col("x").between(lo, hi)`
# MAGIC - Null checks: `F.col("x").isNull()`, `F.col("x").isNotNull()`
# MAGIC - Combine with `&` (and), `|` (or), `~` (not) — each condition in parentheses

# COMMAND ----------

# Critical health events that are still unresolved
health_df.filter(
    (F.col("severity") == "critical") & F.col("resolved_at").isNull()
).display()

# COMMAND ----------

# H100 or H200 clusters on AWS
inventory_df.filter(
    F.col("gpu_model").isin("H100", "H200") & (F.col("cloud_provider") == "AWS")
).display()

# COMMAND ----------

# Sensor glitches: temperatures outside the physically plausible range
# (The dataset intentionally includes values like -40, 150, 200, 999)
telemetry_df.filter(
    ~F.col("temperature_celsius").between(-10, 100)
).select(
    "timestamp", "gpu_id", "temperature_celsius"
).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Adding & Transforming Columns
# MAGIC
# MAGIC `withColumn()` adds or replaces a column. DataFrames are **immutable** — each call returns
# MAGIC a new DataFrame.
# MAGIC
# MAGIC `F.when(condition, value).otherwise(default)` is PySpark's equivalent of
# MAGIC `CASE WHEN ... THEN ... ELSE ... END`.

# COMMAND ----------

# Classify GPU utilization into bands
(
    telemetry_df
    .select("timestamp", "gpu_id", "gpu_utilization_pct")
    .withColumn(
        "utilization_band",
        F.when(F.col("gpu_utilization_pct") < 25, "idle")
         .when(F.col("gpu_utilization_pct") < 50, "low")
         .when(F.col("gpu_utilization_pct") < 75, "moderate")
         .otherwise("high"),
    )
    .groupBy("utilization_band")
    .count()
    .display()
)

# COMMAND ----------

# Compute job duration in hours from start/end timestamps
(
    jobs_df
    .withColumn(
        "duration_hrs",
        F.round(
            (F.unix_timestamp("end_time") - F.unix_timestamp("start_time")) / 3600,
            2,
        ),
    )
    .select("job_id", "framework", "job_type", "status", "duration_hrs")
    .limit(10)
    .display()
)

# COMMAND ----------

# Flag thermal anomalies: high temperature despite low utilization
(
    telemetry_df
    .withColumn(
        "thermal_anomaly",
        (F.col("temperature_celsius") > 85) & (F.col("gpu_utilization_pct") < 30),
    )
    .filter("thermal_anomaly = true")
    .select("timestamp", "gpu_id", "temperature_celsius", "gpu_utilization_pct")
    .display()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Aggregations
# MAGIC
# MAGIC `groupBy().agg()` collapses rows into groups. Common aggregate functions:
# MAGIC
# MAGIC | Function | Purpose |
# MAGIC |----------|---------|
# MAGIC | `F.count("*")` | Row count |
# MAGIC | `F.avg(col)` | Mean |
# MAGIC | `F.sum(col)` | Total |
# MAGIC | `F.min(col)` / `F.max(col)` | Extremes |
# MAGIC | `F.countDistinct(col)` | Unique values |

# COMMAND ----------

# Fleet-wide averages by cloud provider
telemetry_df.groupBy("cloud_provider").agg(
    F.count("*").alias("readings"),
    F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_gpu_util"),
    F.round(F.avg("temperature_celsius"), 2).alias("avg_temp_c"),
    F.round(F.avg("power_draw_watts"), 0).alias("avg_power_w"),
).display()

# COMMAND ----------

# Job success rates by ML framework
jobs_df.groupBy("framework").agg(
    F.count("*").alias("total_jobs"),
    F.round(
        F.sum(F.when(F.col("status") == "completed", 1).otherwise(0))
        / F.count("*")
        * 100,
        1,
    ).alias("success_rate_pct"),
    F.round(F.avg("gpu_hours_consumed"), 1).alias("avg_gpu_hours"),
).display()

# COMMAND ----------

# Health events by type and severity
health_df.groupBy("event_type", "severity").count().orderBy(
    "event_type", "severity"
).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Sorting
# MAGIC
# MAGIC `orderBy()` (or its alias `sort()`) sorts the DataFrame. Use `.desc()` on a column for
# MAGIC descending order. Combine with `.limit(n)` for Top-N queries.

# COMMAND ----------

# Top 10 hottest legitimate GPU readings (excluding sensor glitches)
(
    telemetry_df
    .filter(F.col("temperature_celsius").between(-10, 100))
    .orderBy(F.col("temperature_celsius").desc())
    .select("timestamp", "gpu_id", "cluster_id", "temperature_celsius", "gpu_utilization_pct")
    .limit(10)
    .display()
)

# COMMAND ----------

# Top 10 most GPU-hungry jobs
(
    jobs_df
    .orderBy(F.col("gpu_hours_consumed").desc())
    .select("job_id", "cluster_id", "framework", "job_type", "gpu_hours_consumed", "status")
    .limit(10)
    .display()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Joins
# MAGIC
# MAGIC Joins combine two DataFrames on a shared key. Common types:
# MAGIC
# MAGIC | Type | Keeps |
# MAGIC |------|-------|
# MAGIC | `inner` | Only matching rows from both sides |
# MAGIC | `left` | All rows from the left + matches from the right |
# MAGIC | `left_anti` | Left rows with **no** match on the right |
# MAGIC
# MAGIC **Tip:** When joining a large table to a small one, Spark automatically broadcasts the
# MAGIC small table to every executor for speed.

# COMMAND ----------

# Enrich a sample of telemetry with GPU model info from the inventory
telemetry_sample = telemetry_df.sample(fraction=0.05, seed=42)

telemetry_enriched = telemetry_sample.join(
    inventory_df.select("cluster_id", "gpu_model", "region", "customer_id"),
    on="cluster_id",
    how="inner",
)

# Average utilization and temperature by GPU model
telemetry_enriched.groupBy("gpu_model").agg(
    F.round(F.avg("gpu_utilization_pct"), 2).alias("avg_util"),
    F.round(F.avg("temperature_celsius"), 2).alias("avg_temp"),
).display()

# COMMAND ----------

# Anti-join: find clusters that have had ZERO health events
clusters_with_events = health_df.select("cluster_id").distinct()

clean_clusters = inventory_df.join(
    clusters_with_events, on="cluster_id", how="left_anti"
)

print(f"Clusters with no health events: {clean_clusters.count()}")
clean_clusters.select("cluster_id", "gpu_model", "cloud_provider", "region").display()

# COMMAND ----------

# Jobs analysis by GPU model — join jobs with inventory
(
    jobs_df
    .join(
        inventory_df.select("cluster_id", "gpu_model", "gpu_count_per_node", "node_count"),
        on="cluster_id",
    )
    .groupBy("gpu_model")
    .agg(
        F.count("*").alias("total_jobs"),
        F.round(F.sum("gpu_hours_consumed"), 0).alias("total_gpu_hours"),
        F.round(F.avg("peak_gpu_utilization"), 1).alias("avg_peak_util"),
    )
    .orderBy("total_gpu_hours", ascending=False)
    .display()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9. Window Functions
# MAGIC
# MAGIC Window functions compute a value for each row based on a **window** of related rows —
# MAGIC without collapsing the DataFrame like `groupBy` does.
# MAGIC
# MAGIC ```
# MAGIC window_spec = Window.partitionBy("group_col").orderBy("sort_col")
# MAGIC df.withColumn("result", F.some_function().over(window_spec))
# MAGIC ```
# MAGIC
# MAGIC Common window functions: `lag`, `lead`, `row_number`, `rank`, `avg`, `sum`.

# COMMAND ----------

# Pick one GPU so the output is easy to read
sample_gpu = telemetry_df.select("gpu_id").first()["gpu_id"]
print(f"Demonstrating window functions on GPU: {sample_gpu}")

# COMMAND ----------

# Rolling 5-reading average temperature
rolling_window = (
    Window.partitionBy("gpu_id")
    .orderBy("timestamp")
    .rowsBetween(-4, 0)
)

(
    telemetry_df
    .filter(F.col("gpu_id") == sample_gpu)
    .select(
        "timestamp",
        "temperature_celsius",
        F.round(F.avg("temperature_celsius").over(rolling_window), 2).alias("rolling_avg_temp_5"),
    )
    .limit(20)
    .display()
)

# COMMAND ----------

# Temperature change from the previous reading using lag()
lag_window = Window.partitionBy("gpu_id").orderBy("timestamp")

(
    telemetry_df
    .filter(F.col("gpu_id") == sample_gpu)
    .select(
        "timestamp",
        "temperature_celsius",
        F.lag("temperature_celsius", 1).over(lag_window).alias("prev_temp"),
    )
    .withColumn(
        "temp_delta",
        F.round(F.col("temperature_celsius") - F.col("prev_temp"), 2),
    )
    .limit(20)
    .display()
)

# COMMAND ----------

# Rank clusters by total GPU hours consumed
cluster_hours = jobs_df.groupBy("cluster_id").agg(
    F.round(F.sum("gpu_hours_consumed"), 0).alias("total_gpu_hours")
)

rank_window = Window.orderBy(F.col("total_gpu_hours").desc())

(
    cluster_hours
    .withColumn("rank", F.row_number().over(rank_window))
    .limit(10)
    .display()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 10. Handling Nulls & Data Quality
# MAGIC
# MAGIC The GPU telemetry dataset has intentional quality issues to make it realistic:
# MAGIC - **Nulls** (~0.5% of utilization, temperature, and power readings)
# MAGIC - **Duplicates** (~0.2% of rows share the same `gpu_id` + `timestamp`)
# MAGIC - **Sensor glitches** (temperatures of -40, 150, 200, 999)
# MAGIC
# MAGIC Key methods: `isNull()`, `isNotNull()`, `fillna()`, `dropna()`, `dropDuplicates()`.

# COMMAND ----------

# Count nulls per column
telemetry_df.select([
    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in telemetry_df.columns
]).display()

# COMMAND ----------

# Count duplicate rows
total = telemetry_df.count()
distinct = telemetry_df.dropDuplicates(["gpu_id", "timestamp"]).count()

print(f"Total rows:    {total:,}")
print(f"Distinct rows: {distinct:,}")
print(f"Duplicates:    {total - distinct:,} ({(total - distinct) / total * 100:.2f}%)")

# COMMAND ----------

# Inspect the sensor glitches
glitch_df = telemetry_df.filter(
    F.col("temperature_celsius").isNotNull()
    & ~F.col("temperature_celsius").between(-10, 100)
)

print(f"Sensor glitches: {glitch_df.count()}")
glitch_df.groupBy("temperature_celsius").count().orderBy("count", ascending=False).display()

# COMMAND ----------

# Build a clean DataFrame: remove duplicates, nulls, and glitches
clean_telemetry = (
    telemetry_df
    .dropDuplicates(["gpu_id", "timestamp"])
    .filter(F.col("gpu_utilization_pct").isNotNull())
    .filter(
        F.col("temperature_celsius").between(-10, 100)
        | F.col("temperature_celsius").isNull()
    )
)

print(f"Rows after cleaning: {clean_telemetry.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 11. Writing Delta Tables
# MAGIC
# MAGIC `df.write.mode("overwrite").saveAsTable()` persists a DataFrame as a managed Delta table
# MAGIC in Unity Catalog. We write to a separate `_pyspark_lab` schema to keep the source data
# MAGIC untouched.
# MAGIC
# MAGIC Write modes: `overwrite`, `append`, `error` (default), `ignore`.

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS anicholls.dgx_pyspark_lab")

clean_telemetry.write.mode("overwrite").saveAsTable(
    "anicholls.dgx_pyspark_lab.clean_telemetry"
)

row_count = spark.table("anicholls.dgx_pyspark_lab.clean_telemetry").count()
print(f"Written {row_count:,} rows to anicholls.dgx_pyspark_lab.clean_telemetry")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 12. SQL Interop
# MAGIC
# MAGIC PySpark and SQL are fully interchangeable:
# MAGIC - `df.createOrReplaceTempView("name")` registers a DataFrame as a temporary SQL view
# MAGIC - `spark.sql("SELECT ...")` runs SQL and returns a DataFrame you can chain PySpark on
# MAGIC
# MAGIC Temp views are **session-scoped** — they disappear when the cluster detaches.

# COMMAND ----------

# Register DataFrames as temp views
inventory_df.createOrReplaceTempView("v_inventory")
jobs_df.createOrReplaceTempView("v_jobs")

# Run a SQL query that returns a PySpark DataFrame
result = spark.sql("""
    SELECT i.gpu_model,
           i.cloud_provider,
           COUNT(*)                              AS total_jobs,
           ROUND(AVG(j.peak_gpu_utilization), 2) AS avg_peak_util
    FROM   v_jobs j
    JOIN   v_inventory i ON j.cluster_id = i.cluster_id
    GROUP BY i.gpu_model, i.cloud_provider
    ORDER BY total_jobs DESC
""")

display(result)

# COMMAND ----------

# Chain PySpark operations on a SQL result
(
    spark.sql("SELECT * FROM v_jobs WHERE status = 'failed'")
    .groupBy("framework")
    .count()
    .orderBy("count", ascending=False)
    .display()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 13. User-Defined Functions (UDFs)
# MAGIC
# MAGIC When built-in functions aren't enough, wrap custom Python logic in a **UDF**.
# MAGIC
# MAGIC | UDF Type | Decorator | Speed | Use When |
# MAGIC |----------|-----------|-------|----------|
# MAGIC | Standard UDF | `@F.udf(returnType)` | Slow (row-by-row serialization) | Complex logic, external libraries |
# MAGIC | Pandas UDF | `@F.pandas_udf(returnType)` | Fast (vectorized with Arrow) | Numeric/string transforms at scale |
# MAGIC
# MAGIC **Rule of thumb:** Always check if a built-in function exists first. Use Pandas UDFs over
# MAGIC standard UDFs whenever possible — they avoid per-row Python/JVM serialization overhead.

# COMMAND ----------

from pyspark.sql.types import StringType, DoubleType
import pandas as pd

# --- Standard UDF: classify GPU health risk from XID error codes ---
# XID codes map to specific hardware/software failure modes in NVIDIA drivers

@F.udf(StringType())
def xid_risk_level(xid_code):
    """Classify NVIDIA XID error codes into risk levels."""
    if xid_code is None:
        return "none"
    high_risk = {48, 63, 64, 74, 79, 119}   # hardware failures, fallen off bus
    medium_risk = {13, 31, 43, 45, 61, 62}   # driver errors, memory issues
    if xid_code in high_risk:
        return "high"
    elif xid_code in medium_risk:
        return "medium"
    return "low"

(
    telemetry_df
    .filter(F.col("xid_error_code").isNotNull())
    .withColumn("risk_level", xid_risk_level(F.col("xid_error_code")))
    .groupBy("risk_level")
    .count()
    .display()
)

# COMMAND ----------

# --- Pandas UDF: vectorized power efficiency calculation ---
# Pandas UDFs process entire columns as pandas Series — much faster than row-by-row

@F.pandas_udf(DoubleType())
def power_efficiency(utilization: pd.Series, power: pd.Series) -> pd.Series:
    """Compute utilization-per-watt (higher = more efficient)."""
    return (utilization / power.replace(0, float("nan"))).round(4)

(
    telemetry_df
    .filter(
        F.col("gpu_utilization_pct").isNotNull()
        & F.col("power_draw_watts").isNotNull()
    )
    .withColumn(
        "efficiency",
        power_efficiency(F.col("gpu_utilization_pct"), F.col("power_draw_watts")),
    )
    .select("timestamp", "gpu_id", "gpu_utilization_pct", "power_draw_watts", "efficiency")
    .limit(10)
    .display()
)

# COMMAND ----------

# --- Pandas UDF for aggregation: compute the interquartile range (IQR) ---

@F.pandas_udf(DoubleType())
def iqr(values: pd.Series) -> float:
    """Interquartile range — a robust measure of spread."""
    return values.quantile(0.75) - values.quantile(0.25)

# Spark doesn't allow mixing Pandas UDF aggregations with built-in aggregations
# in the same .agg() call, so we compute them separately and join.
valid_temps = telemetry_df.filter(F.col("temperature_celsius").between(-10, 100))

avg_temps = valid_temps.groupBy("cloud_provider").agg(
    F.round(F.avg("temperature_celsius"), 2).alias("avg_temp"),
)

iqr_temps = valid_temps.groupBy("cloud_provider").agg(
    F.round(iqr(F.col("temperature_celsius")), 2).alias("temp_iqr"),
)

avg_temps.join(iqr_temps, on="cloud_provider").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 14. Performance Tips
# MAGIC
# MAGIC PySpark runs on a distributed engine — small habits can mean big speed differences.
# MAGIC
# MAGIC | Tip | Why |
# MAGIC |-----|-----|
# MAGIC | **Filter early** | Reduces data shuffled between stages |
# MAGIC | **Select only needed columns** | Less I/O and memory |
# MAGIC | **Avoid UDFs when a built-in exists** | Built-ins run in the JVM; UDFs serialize to Python |
# MAGIC | **Cache wisely** | `cache()` keeps a DataFrame in memory across multiple actions |
# MAGIC | **Repartition for skew** | Even partition sizes prevent straggler tasks |
# MAGIC | **Read the explain plan** | `df.explain(True)` shows what Spark will actually do |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 15. Quick Reference Cheat Sheet
# MAGIC
# MAGIC ### Reading & Writing
# MAGIC ```python
# MAGIC df = spark.table("catalog.schema.table")           # read Unity Catalog table
# MAGIC df = spark.read.parquet("/path/to/files")           # read Parquet files
# MAGIC df.write.mode("overwrite").saveAsTable("c.s.t")     # write managed Delta table
# MAGIC df.write.mode("append").parquet("/path")            # append to Parquet
# MAGIC ```
# MAGIC
# MAGIC ### Inspection
# MAGIC ```python
# MAGIC df.printSchema()                                    # column names & types
# MAGIC df.count()                                          # row count (triggers job)
# MAGIC df.describe("col1", "col2").display()               # summary stats
# MAGIC df.dtypes                                           # list of (name, type) tuples
# MAGIC df.columns                                          # list of column names
# MAGIC ```
# MAGIC
# MAGIC ### Selecting & Filtering
# MAGIC ```python
# MAGIC df.select("a", F.col("b").alias("B"))              # pick/rename columns
# MAGIC df.drop("x", "y")                                  # remove columns
# MAGIC df.filter(F.col("x") > 100)                        # keep matching rows
# MAGIC df.filter(F.col("x").isin("a", "b"))               # membership test
# MAGIC df.filter(F.col("x").between(lo, hi))              # range filter
# MAGIC df.filter(F.col("x").isNull())                     # null check
# MAGIC df.distinct()                                       # unique rows
# MAGIC df.dropDuplicates(["key1", "key2"])                 # deduplicate by keys
# MAGIC ```
# MAGIC
# MAGIC ### Transforming
# MAGIC ```python
# MAGIC df.withColumn("new", F.col("a") + F.col("b"))      # add/replace column
# MAGIC df.withColumnRenamed("old", "new")                  # rename column
# MAGIC F.when(cond, val).when(cond2, val2).otherwise(d)   # conditional logic
# MAGIC F.lit(42)                                           # constant column
# MAGIC F.coalesce("a", "b")                                # first non-null
# MAGIC df.fillna(0)                                        # replace nulls
# MAGIC df.na.drop(subset=["a", "b"])                       # drop rows with nulls
# MAGIC ```
# MAGIC
# MAGIC ### Aggregations
# MAGIC ```python
# MAGIC df.groupBy("g").agg(                                # group and aggregate
# MAGIC     F.count("*").alias("n"),
# MAGIC     F.avg("x").alias("avg_x"),
# MAGIC     F.sum("x").alias("total_x"),
# MAGIC     F.min("x"), F.max("x"),
# MAGIC     F.countDistinct("y").alias("unique_y"),
# MAGIC     F.percentile_approx("x", 0.95).alias("p95_x"),
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC ### Sorting & Limiting
# MAGIC ```python
# MAGIC df.orderBy("a")                                     # ascending
# MAGIC df.orderBy(F.col("a").desc())                       # descending
# MAGIC df.limit(10)                                        # first N rows
# MAGIC ```
# MAGIC
# MAGIC ### Joins
# MAGIC ```python
# MAGIC df1.join(df2, on="key", how="inner")                # inner join
# MAGIC df1.join(df2, on=["k1", "k2"], how="left")          # left join, composite key
# MAGIC df1.join(df2, on="key", how="left_anti")             # rows in df1 NOT in df2
# MAGIC df1.crossJoin(df2)                                   # cartesian product (caution!)
# MAGIC ```
# MAGIC
# MAGIC ### Window Functions
# MAGIC ```python
# MAGIC w = Window.partitionBy("g").orderBy("t")
# MAGIC F.row_number().over(w)                              # 1, 2, 3, ... per group
# MAGIC F.rank().over(w)                                    # rank with gaps for ties
# MAGIC F.lag("col", 1).over(w)                             # previous row's value
# MAGIC F.lead("col", 1).over(w)                            # next row's value
# MAGIC F.avg("col").over(w.rowsBetween(-4, 0))             # rolling average
# MAGIC ```
# MAGIC
# MAGIC ### UDFs
# MAGIC ```python
# MAGIC @F.udf(StringType())                                # standard UDF (slow)
# MAGIC def my_udf(x): return x.upper()
# MAGIC
# MAGIC @F.pandas_udf(DoubleType())                         # pandas UDF (fast)
# MAGIC def my_pandas_udf(s: pd.Series) -> pd.Series:
# MAGIC     return s * 2
# MAGIC ```
# MAGIC
# MAGIC ### Performance
# MAGIC ```python
# MAGIC df.cache()                                           # cache in memory
# MAGIC df.unpersist()                                       # release cache
# MAGIC spark.catalog.clearCache()                           # clear all caches
# MAGIC df.repartition(8, "key")                             # repartition by column
# MAGIC df.coalesce(4)                                       # reduce partitions (no shuffle)
# MAGIC df.explain(True)                                     # full execution plan
# MAGIC ```
# MAGIC
# MAGIC ### SQL Interop
# MAGIC ```python
# MAGIC df.createOrReplaceTempView("v")                      # register temp view
# MAGIC result = spark.sql("SELECT * FROM v WHERE x > 1")    # SQL → DataFrame
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Section | Concept | Key Methods |
# MAGIC |---------|---------|-------------|
# MAGIC | 1 | Reading tables | `spark.table()` |
# MAGIC | 2 | Inspecting data | `display()`, `printSchema()`, `count()`, `describe()` |
# MAGIC | 3 | Selecting columns | `select()`, `alias()`, `F.col()` |
# MAGIC | 4 | Filtering rows | `filter()`, `where()`, `isin()`, `between()`, `isNull()` |
# MAGIC | 5 | Transforming columns | `withColumn()`, `F.when().otherwise()` |
# MAGIC | 6 | Aggregations | `groupBy().agg()`, `F.avg()`, `F.sum()`, `F.count()` |
# MAGIC | 7 | Sorting | `orderBy()`, `.desc()`, `limit()` |
# MAGIC | 8 | Joins | `join()`, `inner`, `left`, `left_anti` |
# MAGIC | 9 | Window functions | `Window.partitionBy().orderBy()`, `lag()`, `row_number()` |
# MAGIC | 10 | Data quality | `dropDuplicates()`, `fillna()`, `dropna()` |
# MAGIC | 11 | Writing tables | `write.mode("overwrite").saveAsTable()` |
# MAGIC | 12 | SQL interop | `createOrReplaceTempView()`, `spark.sql()` |
# MAGIC | 13 | User-defined functions | `@F.udf()`, `@F.pandas_udf()` |
# MAGIC | 14 | Performance tips | `cache()`, `repartition()`, `explain()` |
# MAGIC | 15 | Quick reference | Cheat sheet for all key operations |

# COMMAND ----------

# Cleanup (uncomment to remove the lab schema)
# spark.sql("DROP SCHEMA IF EXISTS anicholls.dgx_pyspark_lab CASCADE")
