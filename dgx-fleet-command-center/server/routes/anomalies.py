"""Anomaly investigation endpoints."""

from fastapi import APIRouter

from server.db import fetch_all, fetch_one, is_demo_mode, load_demo

router = APIRouter(prefix="/api/anomalies", tags=["anomalies"])


@router.get("")
async def list_anomalies():
    if is_demo_mode():
        return load_demo("anomalies")

    rows = await fetch_all(
        """
        SELECT gpu_id, cluster_id, gpu_model, customer_id, cloud_provider,
               avg_util, avg_temp, stddev_temp,
               total_ecc_single::int, total_ecc_double::int, total_xid_errors::int,
               total_readings::int,
               anomaly_cooling_issue, anomaly_ecc_degradation,
               anomaly_frequent_xid, anomaly_temp_instability,
               anomaly_count::int
        FROM gold_anomaly_candidates
        ORDER BY anomaly_count DESC
        """
    )
    return rows


@router.get("/{gpu_id}")
async def get_gpu_reliability(gpu_id: str):
    if is_demo_mode():
        data = load_demo("anomalies")
        for a in data:
            if a["gpu_id"] == gpu_id:
                return {
                    "gpu_id": a["gpu_id"],
                    "reliability_score": a.get("reliability_score", 50.0),
                }
        return {"gpu_id": gpu_id, "reliability_score": 50.0}

    row = await fetch_one(
        "SELECT gpu_id, reliability_score FROM gold_gpu_reliability WHERE gpu_id = $1",
        gpu_id,
    )
    return row or {"gpu_id": gpu_id, "reliability_score": None}
