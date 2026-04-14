"""Fleet overview endpoints: KPIs, heatmap, GPU distribution."""

from fastapi import APIRouter

from server.db import fetch_all, fetch_one, is_demo_mode, load_demo

router = APIRouter(prefix="/api/fleet", tags=["fleet"])


@router.get("/kpis")
async def get_fleet_kpis():
    if is_demo_mode():
        return load_demo("fleet_kpis")

    kpis = {}

    row = await fetch_one(
        """
        SELECT
            SUM(gpu_count_per_node * node_count) AS total_gpus,
            COUNT(*) AS total_clusters
        FROM cluster_inventory
        """
    )
    kpis["total_gpus"] = row["total_gpus"] if row else 0
    kpis["total_clusters"] = row["total_clusters"] if row else 0

    row = await fetch_one(
        "SELECT ROUND(AVG(avg_gpu_util), 1) AS avg FROM gold_fleet_health_hourly"
    )
    kpis["avg_gpu_utilization"] = row["avg"] if row else 0

    row = await fetch_one(
        """
        SELECT COUNT(*) AS cnt
        FROM gpu_health_events
        WHERE severity = 'critical' AND resolved_at IS NULL
        """
    )
    kpis["unresolved_critical_events"] = row["cnt"] if row else 0

    row = await fetch_one(
        """
        SELECT ROUND(AVG(EXTRACT(EPOCH FROM (resolved_at - timestamp)) / 60), 1) AS mttr
        FROM gpu_health_events
        WHERE resolved_at IS NOT NULL
        """
    )
    kpis["mean_time_to_resolve_min"] = row["mttr"] if row else 0

    return kpis


@router.get("/heatmap")
async def get_heatmap():
    if is_demo_mode():
        return load_demo("heatmap")

    rows = await fetch_all(
        """
        SELECT cluster_id, hour::text AS hour, avg_gpu_util, avg_temp_c,
               cloud_provider, gpu_model
        FROM gold_fleet_health_hourly
        ORDER BY cluster_id, hour
        """
    )
    return rows


@router.get("/gpu-distribution")
async def get_gpu_distribution():
    if is_demo_mode():
        return load_demo("gpu_distribution")

    rows = await fetch_all(
        """
        SELECT gpu_model, cloud_provider,
               SUM(gpu_count_per_node * node_count) AS total_gpus
        FROM cluster_inventory
        GROUP BY gpu_model, cloud_provider
        ORDER BY gpu_model, cloud_provider
        """
    )
    return rows
