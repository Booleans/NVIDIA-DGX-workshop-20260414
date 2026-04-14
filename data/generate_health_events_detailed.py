#!/usr/bin/env python3
"""Generate GPU health events with heterogeneous diagnostic payloads as JSONL.

Each event has a common envelope plus a 'diagnostics' object whose fields
vary by event_type — the exact pattern that VARIANT handles well.

Uses the same constants (cluster IDs, GPU IDs, event types, severity mappings)
as generate_data.py for consistency.
"""

import json
import numpy as np
import os
from datetime import datetime, timedelta

np.random.seed(99)

OUTPUT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "gpu_health_events_detailed.jsonl")

# --- Constants (matching generate_data.py) ---
CLOUD_PROVIDERS = ["AWS", "Azure", "GCP", "Oracle"]
CLOUD_WEIGHTS = [0.50, 0.25, 0.15, 0.10]
EVENT_TYPES = ["thermal_throttle", "ecc_error", "gpu_fallen_off_bus", "nvlink_error", "driver_crash"]
EVENT_WEIGHTS = [0.35, 0.30, 0.05, 0.20, 0.10]

SEVERITY_MAP = {
    "thermal_throttle": ["warning", "critical"],
    "ecc_error": ["info", "warning", "critical"],
    "gpu_fallen_off_bus": ["critical"],
    "nvlink_error": ["warning", "critical"],
    "driver_crash": ["critical"],
}

NUM_CLUSTERS = 50
NUM_EVENTS = 200
START_TIME = datetime(2026, 3, 1, 0, 0, 0)
TELEMETRY_DAYS = 3

# Build a simplified GPU inventory for event generation
gpu_records = []
for i in range(NUM_CLUSTERS):
    cloud = np.random.choice(CLOUD_PROVIDERS, p=CLOUD_WEIGHTS)
    node_count = np.random.choice([4, 8, 16, 32])
    gpu_per_node = np.random.choice([4, 8])
    node = np.random.randint(0, node_count)
    gpu = np.random.randint(0, gpu_per_node)
    gpu_records.append({
        "cluster_id": f"cls-{i:03d}",
        "cloud_provider": cloud,
        "node_id": f"cls-{i:03d}-node-{node:02d}",
        "gpu_id": f"cls-{i:03d}-node-{node:02d}-gpu-{gpu}",
    })


# --- Diagnostic payload generators ---

def gen_thermal_throttle():
    return {
        "throttle_reason": np.random.choice([
            "power_limit", "thermal_limit", "gpu_idle_limit", "sw_thermal_slowdown"
        ]),
        "ambient_temp_c": round(float(np.random.uniform(20, 45)), 1),
        "gpu_temp_c": round(float(np.random.uniform(78, 100)), 1),
        "cooling_status": np.random.choice(["normal", "degraded", "fan_failure"]),
        "fan_speeds": [
            int(np.random.randint(1500, 4500))
            for _ in range(np.random.choice([2, 4]))
        ],
    }


def gen_ecc_error():
    error_type = np.random.choice(["SBE", "DBE"], p=[0.85, 0.15])
    return {
        "error_type": error_type,
        "memory_location": np.random.choice(["HBM0", "HBM1", "HBM2", "HBM3", "SRAM", "L2_cache"]),
        "bit_position": int(np.random.randint(0, 256)),
        "correctable": error_type == "SBE",
        "row_remap_available": bool(np.random.choice([True, False], p=[0.7, 0.3])),
    }


def gen_nvlink_error():
    cluster = np.random.choice([r["cluster_id"] for r in gpu_records])
    return {
        "link_id": int(np.random.randint(0, 18)),
        "peer_gpu_id": f"{cluster}-node-00-gpu-{np.random.randint(0, 8)}",
        "error_count": int(np.random.randint(1, 500)),
        "replay_count": int(np.random.randint(0, 100)),
        "bandwidth_degraded_pct": round(float(np.random.uniform(0, 50)), 1),
    }


def gen_driver_crash():
    return {
        "driver_version": np.random.choice(["550.54.15", "550.90.07", "560.28.03", "560.35.03"]),
        "cuda_version": np.random.choice(["12.4", "12.5", "12.6"]),
        "xid_code": int(np.random.choice([13, 31, 43, 45, 48, 61, 62, 63, 64, 74, 79, 119])),
        "stack_trace_excerpt": np.random.choice([
            "NVRM: Xid: GPU has fallen off the bus",
            "NVRM: GPU at PCI:0000:3b:00: GPU-abc123",
            "kernel: NVRM: RmInitAdapter failed",
            "NVRM: os_schedule: Attempted to yield with lock held",
        ]),
        "recovery_action": np.random.choice(["driver_reload", "gpu_reset", "node_reboot", "none"]),
    }


def gen_gpu_fallen_off_bus():
    return {
        "pcie_slot": f"0000:{np.random.choice(['3b', '86', 'af', 'd8'])}:00.0",
        "last_known_state": np.random.choice(["active", "idle", "suspended"]),
        "recovery_attempted": bool(np.random.choice([True, False])),
        "bios_version": np.random.choice(["96.00.7E.00.01", "96.00.88.00.03", "96.00.9A.00.02"]),
        "pcie_gen": int(np.random.choice([4, 5])),
    }


DIAGNOSTIC_GENERATORS = {
    "thermal_throttle": gen_thermal_throttle,
    "ecc_error": gen_ecc_error,
    "nvlink_error": gen_nvlink_error,
    "driver_crash": gen_driver_crash,
    "gpu_fallen_off_bus": gen_gpu_fallen_off_bus,
}


# --- Generate events ---

events = []
for i in range(NUM_EVENTS):
    event_type = np.random.choice(EVENT_TYPES, p=EVENT_WEIGHTS)
    severity = np.random.choice(SEVERITY_MAP[event_type])
    gpu_rec = gpu_records[np.random.randint(0, len(gpu_records))]
    ts = START_TIME + timedelta(seconds=int(np.random.uniform(0, TELEMETRY_DAYS * 86400)))

    event = {
        "event_id": f"evt-d-{i:05d}",
        "timestamp": ts.isoformat(),
        "gpu_id": gpu_rec["gpu_id"],
        "node_id": gpu_rec["node_id"],
        "cluster_id": gpu_rec["cluster_id"],
        "cloud_provider": gpu_rec["cloud_provider"],
        "event_type": event_type,
        "severity": severity,
        "diagnostics": DIAGNOSTIC_GENERATORS[event_type](),
    }
    events.append(event)

# Sort by timestamp for realistic ordering
events.sort(key=lambda e: e["timestamp"])

# --- Write JSONL ---

with open(OUTPUT_FILE, "w") as f:
    for event in events:
        f.write(json.dumps(event) + "\n")

print(f"Generated {len(events)} events -> {OUTPUT_FILE}")

# Summary
from collections import Counter
type_counts = Counter(e["event_type"] for e in events)
for et, count in sorted(type_counts.items()):
    print(f"  {et}: {count}")
