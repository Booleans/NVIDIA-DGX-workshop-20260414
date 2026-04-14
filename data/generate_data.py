#!/usr/bin/env python3
"""Generate synthetic DGX Cloud GPU monitoring data for Databricks training."""

import numpy as np
import polars as pl
from datetime import datetime, timedelta, timezone
import os

np.random.seed(42)
OUTPUT_DIR = os.path.expanduser("~/Desktop/DGX Workshop/data")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# --- Constants ---
CLOUD_PROVIDERS = ["AWS", "Azure", "GCP", "Oracle"]
CLOUD_WEIGHTS = [0.50, 0.25, 0.15, 0.10]
GPU_MODELS = ["A100", "H100", "H200", "B200"]
GPU_MODEL_WEIGHTS = [0.15, 0.45, 0.25, 0.15]
REGIONS = {
    "AWS": ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"],
    "Azure": ["eastus", "westus2", "westeurope", "southeastasia"],
    "GCP": ["us-central1", "us-east4", "europe-west1", "asia-southeast1"],
    "Oracle": ["us-ashburn-1", "us-phoenix-1", "eu-frankfurt-1", "ap-mumbai-1"],
}
GPU_SPECS = {
    "A100": {"tdp": 400, "max_temp": 83, "base_clock": 1410, "mem_clock": 1215, "max_pcie": 31.5},
    "H100": {"tdp": 700, "max_temp": 83, "base_clock": 1980, "mem_clock": 1593, "max_pcie": 63.0},
    "H200": {"tdp": 700, "max_temp": 83, "base_clock": 1980, "mem_clock": 2619, "max_pcie": 63.0},
    "B200": {"tdp": 1000, "max_temp": 85, "base_clock": 2100, "mem_clock": 4000, "max_pcie": 63.0},
}
EVENT_TYPES = ["thermal_throttle", "ecc_error", "gpu_fallen_off_bus", "nvlink_error", "driver_crash"]
EVENT_WEIGHTS = [0.35, 0.30, 0.05, 0.20, 0.10]
FRAMEWORKS = ["PyTorch", "JAX", "TensorFlow", "DeepSpeed"]
FRAMEWORK_WEIGHTS = [0.60, 0.20, 0.15, 0.05]
JOB_TYPES = ["training", "inference", "fine-tuning"]
JOB_TYPE_WEIGHTS = [0.50, 0.30, 0.20]

NUM_CLUSTERS = 50
TELEMETRY_DAYS = 3
TELEMETRY_INTERVAL_MIN = 1
START_TIME = datetime(2026, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
END_TIME = START_TIME + timedelta(days=TELEMETRY_DAYS)

print("Generating cluster_inventory...")

# --- 1. cluster_inventory ---
clouds = np.random.choice(CLOUD_PROVIDERS, size=NUM_CLUSTERS, p=CLOUD_WEIGHTS)
models = np.random.choice(GPU_MODELS, size=NUM_CLUSTERS, p=GPU_MODEL_WEIGHTS)
gpu_counts = np.random.choice([4, 8], size=NUM_CLUSTERS, p=[0.3, 0.7])
node_counts = np.random.choice([4, 8, 16, 32], size=NUM_CLUSTERS, p=[0.2, 0.35, 0.30, 0.15])

cluster_inventory = pl.DataFrame({
    "cluster_id": [f"cls-{i:03d}" for i in range(NUM_CLUSTERS)],
    "cloud_provider": clouds.tolist(),
    "region": [np.random.choice(REGIONS[c]) for c in clouds],
    "gpu_model": models.tolist(),
    "gpu_count_per_node": gpu_counts.tolist(),
    "node_count": node_counts.tolist(),
    "customer_id": [f"cust-{np.random.randint(1000, 9999)}" for _ in range(NUM_CLUSTERS)],
    "provisioned_date": [
        (START_TIME - timedelta(days=int(np.random.randint(30, 365)))).strftime("%Y-%m-%d")
        for _ in range(NUM_CLUSTERS)
    ],
})

cluster_inventory.write_parquet(os.path.join(OUTPUT_DIR, "cluster_inventory.parquet"))
print(f"  cluster_inventory: {cluster_inventory.height} rows")

# --- 2. gpu_telemetry ---
print("Generating gpu_telemetry (this may take a moment)...")

# Build GPU inventory from clusters
gpu_records = []
for row in cluster_inventory.iter_rows(named=True):
    for node in range(row["node_count"]):
        for gpu in range(row["gpu_count_per_node"]):
            gpu_records.append({
                "cluster_id": row["cluster_id"],
                "cloud_provider": row["cloud_provider"],
                "gpu_model": row["gpu_model"],
                "node_id": f"{row['cluster_id']}-node-{node:02d}",
                "gpu_id": f"{row['cluster_id']}-node-{node:02d}-gpu-{gpu}",
            })

total_gpus = len(gpu_records)
print(f"  Total GPUs across fleet: {total_gpus}")

# Sample ~500 GPUs to keep telemetry at ~2M rows
target_gpus = 500
if total_gpus > target_gpus:
    sampled_indices = np.random.choice(total_gpus, size=target_gpus, replace=False)
    gpu_records = [gpu_records[i] for i in sorted(sampled_indices)]
    total_gpus = target_gpus

num_timestamps = int(TELEMETRY_DAYS * 24 * 60 / TELEMETRY_INTERVAL_MIN)  # 4320
total_rows = total_gpus * num_timestamps
print(f"  Generating {total_rows:,} telemetry rows ({total_gpus} GPUs x {num_timestamps} timestamps)...")

# Generate timestamps for all GPUs
timestamps_base = [START_TIME + timedelta(minutes=m) for m in range(num_timestamps)]

# Repeat for each GPU
all_timestamps = np.tile(timestamps_base, total_gpus)

# Late-arriving: shift ~1% of timestamps back 5-30 min
late_mask = np.random.random(total_rows) < 0.01
late_offsets = np.random.randint(5, 31, size=total_rows)
for i in np.where(late_mask)[0]:
    all_timestamps[i] = all_timestamps[i] - timedelta(minutes=int(late_offsets[i]))

# Repeat GPU metadata
cluster_ids = np.repeat([r["cluster_id"] for r in gpu_records], num_timestamps)
node_ids = np.repeat([r["node_id"] for r in gpu_records], num_timestamps)
gpu_ids = np.repeat([r["gpu_id"] for r in gpu_records], num_timestamps)
cloud_providers = np.repeat([r["cloud_provider"] for r in gpu_records], num_timestamps)
gpu_models_arr = np.repeat([r["gpu_model"] for r in gpu_records], num_timestamps)

# Generate metrics with realistic distributions
gpu_util = np.clip(np.random.beta(5, 2, total_rows) * 100, 0, 100)
mem_util = np.clip(gpu_util * np.random.uniform(0.6, 1.0, total_rows), 0, 100)

# Temperature correlated with utilization
base_temp = 35 + gpu_util * 0.45 + np.random.normal(0, 3, total_rows)
temperature = np.clip(base_temp, 25, 95)

# Power draw based on GPU model TDP and utilization
tdp_map = {m: GPU_SPECS[m]["tdp"] for m in GPU_MODELS}
tdps = np.array([tdp_map[m] for m in gpu_models_arr])
power_draw = np.clip(tdps * (0.15 + 0.85 * gpu_util / 100) + np.random.normal(0, 10, total_rows), 50, tdps * 1.05)

fan_speed = np.clip(1000 + temperature * 30 + np.random.normal(0, 100, total_rows), 500, 5000).astype(int)

clock_map = {m: GPU_SPECS[m]["base_clock"] for m in GPU_MODELS}
base_clocks = np.array([clock_map[m] for m in gpu_models_arr])
clock_speed = np.clip(base_clocks * np.random.uniform(0.85, 1.05, total_rows), base_clocks * 0.7, base_clocks * 1.1).astype(int)

mem_clock_map = {m: GPU_SPECS[m]["mem_clock"] for m in GPU_MODELS}
base_mem_clocks = np.array([mem_clock_map[m] for m in gpu_models_arr])
memory_clock = np.clip(base_mem_clocks * np.random.uniform(0.95, 1.02, total_rows), base_mem_clocks * 0.9, base_mem_clocks * 1.05).astype(int)

pcie_map = {m: GPU_SPECS[m]["max_pcie"] for m in GPU_MODELS}
max_pcie = np.array([pcie_map[m] for m in gpu_models_arr])
pcie_throughput = np.round(max_pcie * np.random.beta(2, 3, total_rows), 2)

# ECC errors (rare)
ecc_single = np.zeros(total_rows, dtype=int)
ecc_single_mask = np.random.random(total_rows) < 0.002
ecc_single[ecc_single_mask] = np.random.randint(1, 5, size=ecc_single_mask.sum())
ecc_double = np.zeros(total_rows, dtype=int)
ecc_double_mask = np.random.random(total_rows) < 0.0005
ecc_double[ecc_double_mask] = 1

# XID errors (sparse)
xid_codes = np.full(total_rows, None, dtype=object)
xid_mask = np.random.random(total_rows) < 0.001
xid_values = np.random.choice([13, 31, 43, 45, 48, 61, 62, 63, 64, 74, 79, 119], size=int(xid_mask.sum()))
xid_codes[xid_mask] = xid_values

# Inject nulls (~0.5%)
null_mask_util = np.random.random(total_rows) < 0.005
null_mask_temp = np.random.random(total_rows) < 0.005
null_mask_power = np.random.random(total_rows) < 0.005

gpu_util_list = gpu_util.tolist()
mem_util_list = mem_util.tolist()
temp_list = temperature.tolist()
power_list = power_draw.tolist()

for i in np.where(null_mask_util)[0]:
    gpu_util_list[i] = None
    mem_util_list[i] = None
for i in np.where(null_mask_temp)[0]:
    temp_list[i] = None
for i in np.where(null_mask_power)[0]:
    power_list[i] = None

# Out-of-range temps (~0.1% - sensor glitches)
glitch_mask = np.random.random(total_rows) < 0.001
for i in np.where(glitch_mask)[0]:
    if temp_list[i] is not None:
        temp_list[i] = float(np.random.choice([-40, 150, 200, 999]))

telemetry = pl.DataFrame({
    "timestamp": all_timestamps.tolist(),
    "cluster_id": cluster_ids.tolist(),
    "node_id": node_ids.tolist(),
    "gpu_id": gpu_ids.tolist(),
    "cloud_provider": cloud_providers.tolist(),
    "gpu_utilization_pct": gpu_util_list,
    "memory_utilization_pct": mem_util_list,
    "temperature_celsius": temp_list,
    "power_draw_watts": power_list,
    "fan_speed_rpm": fan_speed.tolist(),
    "clock_speed_mhz": clock_speed.tolist(),
    "memory_clock_mhz": memory_clock.tolist(),
    "pcie_throughput_gbps": pcie_throughput.tolist(),
    "ecc_errors_single_bit": ecc_single.tolist(),
    "ecc_errors_double_bit": ecc_double.tolist(),
    "xid_error_code": [int(x) if x is not None else None for x in xid_codes.tolist()],
})

# Add ~0.2% duplicate rows
n_dupes = int(total_rows * 0.002)
dupe_indices = np.random.choice(total_rows, size=n_dupes, replace=False)
dupes = telemetry[dupe_indices.tolist()]
telemetry = pl.concat([telemetry, dupes])

telemetry.write_parquet(os.path.join(OUTPUT_DIR, "gpu_telemetry.parquet"))
print(f"  gpu_telemetry: {telemetry.height:,} rows (incl. {n_dupes} duplicates)")

# --- 3. gpu_health_events ---
print("Generating gpu_health_events...")

NUM_EVENTS = 5000
event_timestamps = [START_TIME + timedelta(seconds=int(np.random.uniform(0, TELEMETRY_DAYS * 86400))) for _ in range(NUM_EVENTS)]
event_gpu_records = [gpu_records[i] for i in np.random.choice(len(gpu_records), size=NUM_EVENTS)]
event_types = np.random.choice(EVENT_TYPES, size=NUM_EVENTS, p=EVENT_WEIGHTS)

severity_map = {
    "thermal_throttle": ["warning", "critical"],
    "ecc_error": ["info", "warning", "critical"],
    "gpu_fallen_off_bus": ["critical"],
    "nvlink_error": ["warning", "critical"],
    "driver_crash": ["critical"],
}
severities = [np.random.choice(severity_map[et]) for et in event_types]

# resolved_at: ~80% resolved, some unresolved (null)
resolved_at = []
for i, ts in enumerate(event_timestamps):
    if np.random.random() < 0.80:
        resolved_at.append(ts + timedelta(minutes=int(np.random.exponential(60))))
    else:
        resolved_at.append(None)

root_causes = {
    "thermal_throttle": ["inadequate cooling", "ambient temp spike", "fan failure", "dust buildup"],
    "ecc_error": ["memory wear", "cosmic ray", "voltage fluctuation", "manufacturing defect"],
    "gpu_fallen_off_bus": ["pcie link failure", "driver bug", "power supply issue", "hardware defect"],
    "nvlink_error": ["cable degradation", "connector issue", "firmware bug", "signal integrity"],
    "driver_crash": ["driver bug", "oom condition", "kernel panic", "incompatible workload"],
}

root_cause_values = []
for et in event_types:
    if np.random.random() < 0.70:
        root_cause_values.append(np.random.choice(root_causes[et]))
    else:
        root_cause_values.append(None)

health_events = pl.DataFrame({
    "event_id": [f"evt-{i:06d}" for i in range(NUM_EVENTS)],
    "timestamp": event_timestamps,
    "gpu_id": [r["gpu_id"] for r in event_gpu_records],
    "node_id": [r["node_id"] for r in event_gpu_records],
    "cluster_id": [r["cluster_id"] for r in event_gpu_records],
    "cloud_provider": [r["cloud_provider"] for r in event_gpu_records],
    "event_type": event_types.tolist(),
    "severity": severities,
    "resolved_at": resolved_at,
    "root_cause": root_cause_values,
})

health_events.write_parquet(os.path.join(OUTPUT_DIR, "gpu_health_events.parquet"))
print(f"  gpu_health_events: {health_events.height} rows")

# --- 4. job_runs ---
print("Generating job_runs...")

NUM_JOBS = 10000
job_starts = [START_TIME + timedelta(seconds=int(np.random.uniform(0, TELEMETRY_DAYS * 86400 - 3600))) for _ in range(NUM_JOBS)]
job_durations_hrs = np.random.exponential(4, NUM_JOBS)
job_durations_hrs = np.clip(job_durations_hrs, 0.1, 72)

job_clusters = [cluster_inventory.row(int(i), named=True) for i in np.random.choice(NUM_CLUSTERS, size=NUM_JOBS)]
statuses = np.random.choice(["completed", "failed", "killed"], size=NUM_JOBS, p=[0.82, 0.12, 0.06])
frameworks = np.random.choice(FRAMEWORKS, size=NUM_JOBS, p=FRAMEWORK_WEIGHTS)
job_types = np.random.choice(JOB_TYPES, size=NUM_JOBS, p=JOB_TYPE_WEIGHTS)

peak_utils = np.clip(np.random.beta(5, 2, NUM_JOBS) * 100, 5, 100)
# Failed jobs tend to have lower utilization
for i in range(NUM_JOBS):
    if statuses[i] == "failed":
        peak_utils[i] = min(peak_utils[i], np.random.uniform(5, 50))

gpu_hours = job_durations_hrs * np.array([c["gpu_count_per_node"] * c["node_count"] for c in job_clusters])

job_runs = pl.DataFrame({
    "job_id": [f"job-{i:06d}" for i in range(NUM_JOBS)],
    "cluster_id": [c["cluster_id"] for c in job_clusters],
    "start_time": job_starts,
    "end_time": [s + timedelta(hours=float(d)) for s, d in zip(job_starts, job_durations_hrs)],
    "framework": frameworks.tolist(),
    "job_type": job_types.tolist(),
    "gpu_hours_consumed": np.round(gpu_hours, 2).tolist(),
    "peak_gpu_utilization": np.round(peak_utils, 2).tolist(),
    "status": statuses.tolist(),
})

job_runs.write_parquet(os.path.join(OUTPUT_DIR, "job_runs.parquet"))
print(f"  job_runs: {job_runs.height} rows")

print(f"\nAll files saved to: {OUTPUT_DIR}")
for f in ["cluster_inventory.parquet", "gpu_telemetry.parquet", "gpu_health_events.parquet", "job_runs.parquet"]:
    size_mb = os.path.getsize(os.path.join(OUTPUT_DIR, f)) / (1024 * 1024)
    print(f"  {f}: {size_mb:.1f} MB")

print("\nDone!")
