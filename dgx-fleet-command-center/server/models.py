"""Pydantic response models for the Fleet Command Center API."""

from pydantic import BaseModel


class FleetKpis(BaseModel):
    total_gpus: int
    total_clusters: int
    avg_gpu_utilization: float
    unresolved_critical_events: int
    mean_time_to_resolve_min: float


class HeatmapCell(BaseModel):
    cluster_id: str
    hour: str
    avg_gpu_util: float
    avg_temp_c: float
    cloud_provider: str
    gpu_model: str


class GpuDistribution(BaseModel):
    gpu_model: str
    cloud_provider: str
    total_gpus: int


class EventSummary(BaseModel):
    severity: str
    event_type: str
    count: int


class HealthEvent(BaseModel):
    event_id: str
    timestamp: str
    gpu_id: str
    node_id: str
    cluster_id: str
    cloud_provider: str
    event_type: str
    severity: str
    resolved_at: str | None
    root_cause: str | None


class AnomalyCandidate(BaseModel):
    gpu_id: str
    cluster_id: str
    gpu_model: str
    customer_id: str
    cloud_provider: str
    avg_util: float
    avg_temp: float
    stddev_temp: float
    total_ecc_single: int
    total_ecc_double: int
    total_xid_errors: int
    total_readings: int
    anomaly_cooling_issue: bool
    anomaly_ecc_degradation: bool
    anomaly_frequent_xid: bool
    anomaly_temp_instability: bool
    anomaly_count: int


class GpuReliability(BaseModel):
    gpu_id: str
    reliability_score: float


class Ticket(BaseModel):
    ticket_id: str
    gpu_id: str
    cluster_id: str
    priority: str
    description: str
    assigned_to: str | None
    status: str
    created_at: str
    resolved_at: str | None


class TicketCreate(BaseModel):
    gpu_id: str
    cluster_id: str
    priority: str = "medium"
    description: str
    assigned_to: str | None = None


class TicketUpdate(BaseModel):
    status: str | None = None
    assigned_to: str | None = None
    resolution_notes: str | None = None


class ChargebackRow(BaseModel):
    customer_id: str
    gpu_model: str
    cloud_provider: str
    total_jobs: int
    total_gpu_hours: float
    avg_peak_utilization: float
    avg_job_duration_hrs: float
    job_success_rate_pct: float
    failed_jobs: int
    clusters_used: int
    estimated_cost_usd: float
