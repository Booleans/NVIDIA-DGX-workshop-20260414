"""Customer chargeback / cost summary endpoint."""

from fastapi import APIRouter

from server.db import fetch_all, is_demo_mode, load_demo

router = APIRouter(prefix="/api/chargeback", tags=["chargeback"])


@router.get("")
async def get_chargeback():
    if is_demo_mode():
        return load_demo("chargeback")

    rows = await fetch_all(
        """
        SELECT customer_id, gpu_model, cloud_provider,
               total_jobs::int, total_gpu_hours, avg_peak_utilization,
               avg_job_duration_hrs, job_success_rate_pct,
               failed_jobs::int, clusters_used::int, estimated_cost_usd
        FROM gold_customer_chargeback
        ORDER BY estimated_cost_usd DESC
        """
    )
    return rows
