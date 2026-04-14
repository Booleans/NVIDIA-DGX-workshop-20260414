export interface FleetKpis {
  total_gpus: number;
  total_clusters: number;
  avg_gpu_utilization: number;
  unresolved_critical_events: number;
  mean_time_to_resolve_min: number;
}

export interface HeatmapCell {
  cluster_id: string;
  hour: string;
  avg_gpu_util: number;
  avg_temp_c: number;
  cloud_provider: string;
  gpu_model: string;
}

export interface GpuDistribution {
  gpu_model: string;
  cloud_provider: string;
  total_gpus: number;
}

export interface EventSummary {
  severity: string;
  event_type: string;
  count: number;
}

export interface HealthEvent {
  event_id: string;
  timestamp: string;
  gpu_id: string;
  node_id: string;
  cluster_id: string;
  cloud_provider: string;
  event_type: string;
  severity: string;
  resolved_at: string | null;
  root_cause: string | null;
}

export interface AnomalyCandidate {
  gpu_id: string;
  cluster_id: string;
  gpu_model: string;
  customer_id: string;
  cloud_provider: string;
  avg_util: number;
  avg_temp: number;
  stddev_temp: number;
  total_ecc_single: number;
  total_ecc_double: number;
  total_xid_errors: number;
  total_readings: number;
  anomaly_cooling_issue: boolean;
  anomaly_ecc_degradation: boolean;
  anomaly_frequent_xid: boolean;
  anomaly_temp_instability: boolean;
  anomaly_count: number;
  reliability_score?: number;
}

export interface Ticket {
  ticket_id: string;
  gpu_id: string;
  cluster_id: string;
  priority: string;
  description: string;
  assigned_to: string | null;
  status: string;
  created_at: string;
  resolved_at: string | null;
}

export interface ChargebackRow {
  customer_id: string;
  gpu_model: string;
  cloud_provider: string;
  total_jobs: number;
  total_gpu_hours: number;
  avg_peak_utilization: number;
  avg_job_duration_hrs: number;
  job_success_rate_pct: number;
  failed_jobs: number;
  clusters_used: number;
  estimated_cost_usd: number;
}
