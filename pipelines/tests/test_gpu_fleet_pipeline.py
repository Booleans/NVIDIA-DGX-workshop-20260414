"""
Unit tests for the GPU Fleet Observability Pipeline.

Run these in the Lakeflow Editor (requires PREVIEW channel, DBR 18.x).
Place this file in a 'tests' folder within your pipeline assets.
Ensure this file is excluded from the pipeline source code.

Tests target the Python pipeline: pipelines/gpu_fleet_pipeline_python.py
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.pipelines.testing import TestPipeline

CATALOG = "anicholls"
SCHEMA = "dgx"
PIPELINE_SCHEMA = "dgx_pipelines"

test_pipeline = TestPipeline.active()


@pytest.fixture
def isolated_spark():
    """Creates an isolated SparkSession for pipeline testing."""
    pipeline_catalog = spark.conf.get("pipelines.catalog")
    session = (
        SparkSession.builder
        .config("spark.sql.redirectingSessionCatalog.enabled", "true")
        .config(
            "spark.sql.redirectingSessionCatalog.destinationCatalog",
            pipeline_catalog,
        )
        .create()
    )
    try:
        yield session
    finally:
        test_catalog = session.conf.get(
            "spark.sql.redirectingSessionCatalog.destinationCatalog", None
        )
        test_schema = session.conf.get(
            "spark.sql.redirectingSessionCatalog.destinationSchema", None
        )
        if test_catalog and test_schema:
            spark.sql(
                f"DROP SCHEMA IF EXISTS {test_catalog}.{test_schema} CASCADE"
            )


# ---------------------------------------------------------------------------
# Test 1: Expectation enforcement on silver_telemetry
# ---------------------------------------------------------------------------

def test_silver_telemetry_drops_invalid_rows(isolated_spark):
    """Verify expect_or_drop removes rows with out-of-range temperature and power."""

    # Mock bronze_gpu_telemetry — mix of valid and invalid rows
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{PIPELINE_SCHEMA}.bronze_gpu_telemetry AS
        SELECT * FROM VALUES
            -- Row 1: valid (65C, 450W, util present)
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row 2: bad temperature (150C — outside -10 to 100) -> DROPPED
            (TIMESTAMP '2026-03-01 10:01:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             80.0, 65.0, 150.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row 3: bad power (-10W — not > 0) -> DROPPED
            (TIMESTAMP '2026-03-01 10:02:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             70.0, 55.0, 55.0, -10.0, 1900, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row 4: null utilization -> DROPPED by WHERE filter
            (TIMESTAMP '2026-03-01 10:03:00', 'cls-001', 'node-001', 'gpu-002', 'AWS',
             NULL, NULL, 60.0, 400.0, 1950, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row 5: valid (72C, 500W, util present)
            (TIMESTAMP '2026-03-01 10:04:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             90.0, 75.0, 72.0, 500.0, 2300, 1400, 1200, 25.5, 0, 0, NULL)
        AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
             gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
             power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
             pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
             xid_error_code)
    """)

    test_pipeline.run(
        isolated_spark,
        set([f"{CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry"]),
    )

    result = isolated_spark.table(
        f"{CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry"
    )

    # Only rows 1 and 5 should survive
    assert result.count() == 2

    gpu_utils = sorted(
        [r["gpu_utilization_pct"] for r in result.collect()]
    )
    assert gpu_utils == [75.0, 90.0]


# ---------------------------------------------------------------------------
# Test 2: Join enrichment on silver_telemetry_enriched
# ---------------------------------------------------------------------------

def test_silver_telemetry_enriched_join(isolated_spark):
    """Verify telemetry is correctly enriched with cluster inventory metadata."""

    # Mock silver_telemetry (already cleaned)
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry AS
        SELECT * FROM VALUES
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL, false),
            (TIMESTAMP '2026-03-01 10:01:00', 'cls-999', 'node-999', 'gpu-999', 'AWS',
             80.0, 65.0, 68.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL, false)
        AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
             gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
             power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
             pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
             xid_error_code, is_late_arriving)
    """)

    # Mock cluster_inventory (the external source table)
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{SCHEMA}.cluster_inventory AS
        SELECT * FROM VALUES
            ('cls-001', 'AWS', 'us-east-1', 'H100', 8, 4, 'cust-1001', '2025-06-15')
        AS t(cluster_id, cloud_provider, region, gpu_model,
             gpu_count_per_node, node_count, customer_id, provisioned_date)
    """)

    test_pipeline.run(
        isolated_spark,
        set([f"{CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry_enriched"]),
    )

    result = isolated_spark.table(
        f"{CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry_enriched"
    )
    rows = result.collect()

    # Both rows present (LEFT JOIN keeps unmatched)
    assert result.count() == 2

    # cls-001 should get enriched metadata
    matched = [r for r in rows if r["cluster_id"] == "cls-001"][0]
    assert matched["gpu_model"] == "H100"
    assert matched["region"] == "us-east-1"
    assert matched["customer_id"] == "cust-1001"

    # cls-999 has no inventory match — fields should be NULL
    unmatched = [r for r in rows if r["cluster_id"] == "cls-999"][0]
    assert unmatched["gpu_model"] is None
    assert unmatched["region"] is None


# ---------------------------------------------------------------------------
# Test 3: Hourly aggregation in gold_fleet_health_hourly
# ---------------------------------------------------------------------------

def test_gold_fleet_health_hourly_aggregation(isolated_spark):
    """Verify hourly aggregation produces correct counts and averages."""

    # Mock silver_telemetry_enriched (the input to the gold table)
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry_enriched AS
        SELECT * FROM VALUES
            -- Three readings in the 10:00 hour
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             'H100', 'us-east-1', 'cust-1001',
             75.0, 60.0, 65.5, 450.0, 2000, 0, 0, NULL),
            (TIMESTAMP '2026-03-01 10:15:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             'H100', 'us-east-1', 'cust-1001',
             80.0, 65.0, 68.0, 460.0, 2100, 1, 0, NULL),
            (TIMESTAMP '2026-03-01 10:30:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             'H100', 'us-east-1', 'cust-1001',
             85.0, 70.0, 70.5, 470.0, 2200, 0, 0, NULL),
            -- One reading in the 11:00 hour with an XID error
            (TIMESTAMP '2026-03-01 11:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             'H100', 'us-east-1', 'cust-1001',
             50.0, 40.0, 55.0, 380.0, 1800, 0, 0, 43)
        AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
             gpu_model, region, customer_id,
             gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
             power_draw_watts, fan_speed_rpm, ecc_errors_single_bit,
             ecc_errors_double_bit, xid_error_code)
    """)

    test_pipeline.run(
        isolated_spark,
        set([f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"]),
    )

    result = isolated_spark.table(
        f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"
    )

    # Should produce 2 hourly buckets
    assert result.count() == 2

    # Check the 10:00 hour bucket
    hour_10 = result.filter("hour = '2026-03-01 10:00:00'").collect()[0]
    assert hour_10["reading_count"] == 3
    assert hour_10["avg_gpu_util"] == 80.0  # (75+80+85)/3
    assert hour_10["total_ecc_single"] == 1
    assert hour_10["xid_error_count"] == 0

    # Check the 11:00 hour bucket
    hour_11 = result.filter("hour = '2026-03-01 11:00:00'").collect()[0]
    assert hour_11["reading_count"] == 1
    assert hour_11["xid_error_count"] == 1


# ---------------------------------------------------------------------------
# Test 4: Multi-table chain (bronze -> silver -> gold)
# ---------------------------------------------------------------------------

def test_bronze_to_gold_chain(isolated_spark):
    """End-to-end: raw telemetry flows through bronze, silver, to gold."""

    # Mock the raw source table
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{SCHEMA}.gpu_telemetry AS
        SELECT * FROM VALUES
            -- Row A: valid
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row B: duplicate of Row A (same gpu_id + timestamp) -> deduped in silver
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             75.0, 60.0, 65.0, 450.0, 2000, 1400, 1200, 25.5, 0, 0, NULL),
            -- Row C: bad temperature (200C) -> dropped by expect_or_drop
            (TIMESTAMP '2026-03-01 10:01:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             80.0, 65.0, 200.0, 460.0, 2100, 1400, 1200, 25.5, 0, 0, NULL)
        AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
             gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
             power_draw_watts, fan_speed_rpm, clock_speed_mhz, memory_clock_mhz,
             pcie_throughput_gbps, ecc_errors_single_bit, ecc_errors_double_bit,
             xid_error_code)
    """)

    # Mock cluster_inventory for the enrichment join
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{SCHEMA}.cluster_inventory AS
        SELECT * FROM VALUES
            ('cls-001', 'AWS', 'us-east-1', 'H100', 8, 4, 'cust-1001', '2025-06-15')
        AS t(cluster_id, cloud_provider, region, gpu_model,
             gpu_count_per_node, node_count, customer_id, provisioned_date)
    """)

    # Run the full chain by requesting the gold table
    test_pipeline.run(
        isolated_spark,
        set([f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"]),
    )

    gold = isolated_spark.table(
        f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"
    )

    # 1 hourly bucket (Row A survives; Row B deduped; Row C dropped)
    assert gold.count() == 1

    row = gold.collect()[0]
    assert row["reading_count"] == 1
    assert row["avg_gpu_util"] == 75.0


# ---------------------------------------------------------------------------
# Test 5: Schema validation on gold_fleet_health_hourly
# ---------------------------------------------------------------------------

def test_gold_fleet_health_hourly_schema(isolated_spark):
    """Verify the gold table output has the expected columns."""

    # Minimal mock data to produce output
    isolated_spark.sql(f"""
        CREATE TABLE {CATALOG}.{PIPELINE_SCHEMA}.silver_telemetry_enriched AS
        SELECT * FROM VALUES
            (TIMESTAMP '2026-03-01 10:00:00', 'cls-001', 'node-001', 'gpu-001', 'AWS',
             'H100', 'us-east-1', 'cust-1001',
             75.0, 60.0, 65.0, 450.0, 2000, 0, 0, NULL)
        AS t(timestamp, cluster_id, node_id, gpu_id, cloud_provider,
             gpu_model, region, customer_id,
             gpu_utilization_pct, memory_utilization_pct, temperature_celsius,
             power_draw_watts, fan_speed_rpm, ecc_errors_single_bit,
             ecc_errors_double_bit, xid_error_code)
    """)

    test_pipeline.run(
        isolated_spark,
        set([f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"]),
    )

    result = isolated_spark.table(
        f"{CATALOG}.{PIPELINE_SCHEMA}.gold_fleet_health_hourly"
    )

    expected_columns = {
        "hour", "cluster_id", "cloud_provider", "gpu_model", "region",
        "reading_count", "avg_gpu_util", "p95_gpu_util", "avg_mem_util",
        "avg_temp_c", "max_temp_c", "total_power_watts",
        "total_ecc_single", "total_ecc_double", "xid_error_count",
    }
    actual_columns = set(result.columns)
    assert expected_columns == actual_columns
