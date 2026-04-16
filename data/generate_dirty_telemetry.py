#!/usr/bin/env python3
"""Generate a realistically dirty raw GPU telemetry dataset as JSONL files.

The clean `gpu_telemetry.parquet` is what telemetry looks like AFTER cleanup.
This script produces what telemetry looks like BEFORE cleanup — what the DGX
team's ingestion pipelines actually have to deal with.

Output: data/gpu_telemetry_raw/gpu_telemetry_raw_YYYY-MM-DD.jsonl
        (one file per day, simulating daily landing-zone files)

The three daily files use slightly different schemas to mimic an agent rollout
that happened mid-window — perfect for demonstrating Auto Loader schema
inference, the _rescued_data column, schema evolution modes, and DLT
expectations.

Dirty patterns injected (with approximate rates):
  - Schema drift across files          (whole-file: v1 / mixed / v2)
  - Renamed fields                     (gpu_util vs gpu_utilization_pct)
  - New fields appearing in v2         (hbm_temp_c, nvlink_bw_gbps)
  - Mixed types per field              (~2%  numbers stored as strings)
  - Embedded units in values           (~1%  "78.2 C", "350 W")
  - Inconsistent enum casing/spelling  (~5%  cloud_provider, gpu_model)
  - Mixed timestamp formats            (ISO Z, ISO offset, epoch s, epoch ms)
  - Unit drift (mW vs W, MiB vs MB)    (~1%  power, memory)
  - Stuck sensors                      (3 GPUs frozen for hours)
  - Out-of-order / late arrival        (~2%  shifted -5 to -120 min)
  - Duplicates with value drift        (~1%  near-dupes, not exact)
  - Partial records (missing fields)   (~3%  whole keys absent)
  - Impossible / sentinel values       (~0.3% -999, 9999, NaN, Inf)
  - Counter rollovers                  (~0.1% ECC counter resets to 0)
  - Free-text XID instead of code      (~50% of XID rows as strings)
  - Whitespace / case in IDs           (~1%  "  cls-001 ", "CLS-001")
  - Garbage rows                       (~0.1% malformed JSON-ish payloads)
"""

import json
import math
import numpy as np
import os
import polars as pl
from datetime import datetime, timedelta, timezone

np.random.seed(2026)

OUTPUT_DIR = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(OUTPUT_DIR, "gpu_telemetry_raw")
os.makedirs(RAW_DIR, exist_ok=True)

# --- Source inventory: read from existing cluster_inventory ---
inv = pl.read_parquet(os.path.join(OUTPUT_DIR, "cluster_inventory.parquet"))

# Build a small GPU pool (~60 GPUs) from real clusters so the messy data
# can be joined back to inventory in the workshop.
gpu_pool = []
for row in inv.iter_rows(named=True):
    for node in range(min(row["node_count"], 4)):
        for gpu in range(row["gpu_count_per_node"]):
            gpu_pool.append({
                "cluster_id": row["cluster_id"],
                "cloud_provider": row["cloud_provider"],
                "gpu_model": row["gpu_model"],
                "node_id": f"{row['cluster_id']}-node-{node:02d}",
                "gpu_id": f"{row['cluster_id']}-node-{node:02d}-gpu-{gpu}",
            })

sample_idx = np.random.choice(len(gpu_pool), size=60, replace=False)
gpus = [gpu_pool[i] for i in sample_idx]
print(f"Sampled {len(gpus)} GPUs from {inv.height} clusters")

# Pick 3 GPUs whose temperature sensor will get "stuck" for a window
stuck_gpu_ids = {gpus[0]["gpu_id"], gpus[7]["gpu_id"], gpus[19]["gpu_id"]}
stuck_window = (
    datetime(2026, 3, 2, 4, 0, tzinfo=timezone.utc),
    datetime(2026, 3, 2, 11, 30, tzinfo=timezone.utc),
)
stuck_value = 71.4

# Inconsistent enum lookups (real-world cloud/model name drift)
CLOUD_VARIANTS = {
    "AWS":    ["AWS", "aws", "Amazon", "amazon-web-services", "AWS "],
    "Azure":  ["Azure", "azure", "AZURE", "Microsoft Azure", "msft-azure"],
    "GCP":    ["GCP", "gcp", "Google Cloud", "google-cloud-platform"],
    "Oracle": ["Oracle", "oracle", "OCI", "oracle-cloud"],
}
MODEL_VARIANTS = {
    "A100": ["A100", "NVIDIA A100", "NVIDIA A100-SXM4-80GB", "a100"],
    "H100": ["H100", "NVIDIA H100", "NVIDIA H100 80GB HBM3", "h100"],
    "H200": ["H200", "NVIDIA H200", "NVIDIA H200 141GB HBM3e"],
    "B200": ["B200", "NVIDIA B200", "NVIDIA B200 192GB HBM3e"],
}

XID_FREE_TEXT = {
    13: "Xid 13: Graphics Engine Exception",
    31: "Xid 31: GPU memory page fault",
    43: "Xid 43: GPU stopped processing",
    45: "Xid 45: Preemptive cleanup",
    48: "Xid 48: Double Bit ECC Error",
    61: "Xid 61: PMU Breakpoint",
    62: "Xid 62: Internal micro-controller halt",
    63: "Xid 63: ECC page retirement",
    64: "Xid 64: ECC page retirement recording failure",
    74: "Xid 74: NVLink Error",
    79: "Xid 79: GPU has fallen off the bus",
    119: "Xid 119: GSP RPC timeout",
}

# Day-by-day schema versions:
#   day 0 = v1 (older agent)         — uses short field names, no HBM/NVLink
#   day 1 = mixed (rolling upgrade)  — half v1 / half v2
#   day 2 = v2 (newer agent)         — adds hbm_temp_c, nvlink_bw_gbps
DAYS = [
    (datetime(2026, 3, 1, tzinfo=timezone.utc), "v1"),
    (datetime(2026, 3, 2, tzinfo=timezone.utc), "mixed"),
    (datetime(2026, 3, 3, tzinfo=timezone.utc), "v2"),
]

# Telemetry every 2 minutes per GPU = 720 ticks/day
TICKS_PER_DAY = 720
INTERVAL = timedelta(minutes=2)


def maybe_string(value, p=0.02, fmt="{:.2f}"):
    """Sometimes return a numeric as a string. Real agents serialize floats inconsistently."""
    if value is None:
        return None
    if np.random.random() < p:
        return fmt.format(value) if isinstance(value, float) else str(value)
    return value


def maybe_with_unit(value, unit, p=0.01):
    """Sometimes embed the unit in the value. Causes downstream cast failures."""
    if value is None or np.random.random() >= p:
        return value
    if isinstance(value, str):
        return f"{value} {unit}"
    return f"{value:.1f} {unit}"


def fuzz_cloud(canonical):
    if np.random.random() < 0.05:
        return np.random.choice(CLOUD_VARIANTS[canonical])
    return canonical


def fuzz_model(canonical):
    if np.random.random() < 0.05:
        return np.random.choice(MODEL_VARIANTS[canonical])
    return canonical


def fuzz_id(node_id, p=0.01):
    if np.random.random() >= p:
        return node_id
    choice = np.random.random()
    if choice < 0.33:
        return f" {node_id} "
    if choice < 0.66:
        return node_id.upper()
    return node_id.replace("-", "_")


def fuzz_timestamp(ts):
    """Emit timestamps in one of several real-world formats."""
    fmt = np.random.choice(["iso_z", "iso_offset", "epoch_s", "epoch_ms", "naive"])
    if fmt == "iso_z":
        return ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    if fmt == "iso_offset":
        return ts.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    if fmt == "epoch_s":
        return int(ts.timestamp())
    if fmt == "epoch_ms":
        return int(ts.timestamp() * 1000)
    return ts.strftime("%Y-%m-%d %H:%M:%S")  # naive — no tz info


def base_metrics(gpu_model, ts, gpu_id):
    """Generate a clean (pre-corruption) metric record."""
    util = float(np.clip(np.random.beta(5, 2) * 100, 0, 100))
    mem_util = float(np.clip(util * np.random.uniform(0.6, 1.0), 0, 100))
    temp = float(np.clip(35 + util * 0.45 + np.random.normal(0, 3), 25, 95))

    # Stuck sensor window
    if gpu_id in stuck_gpu_ids and stuck_window[0] <= ts <= stuck_window[1]:
        temp = stuck_value

    tdp = {"A100": 400, "H100": 700, "H200": 700, "B200": 1000}[gpu_model]
    power = float(np.clip(tdp * (0.15 + 0.85 * util / 100) + np.random.normal(0, 10), 50, tdp * 1.05))
    fan = int(np.clip(1000 + temp * 30 + np.random.normal(0, 100), 500, 5000))
    return {
        "gpu_util_pct": round(util, 2),
        "mem_util_pct": round(mem_util, 2),
        "temperature_c": round(temp, 1),
        "power_w": round(power, 1),
        "fan_rpm": fan,
    }


def emit_v1(ts, gpu, ecc_state):
    """v1 schema (older agent): short field names, no HBM/NVLink."""
    m = base_metrics(gpu["gpu_model"], ts, gpu["gpu_id"])
    rec = {
        "ts": fuzz_timestamp(ts),
        "cluster": fuzz_id(gpu["cluster_id"]),
        "node": fuzz_id(gpu["node_id"]),
        "gpu_id": gpu["gpu_id"],
        "cloud": fuzz_cloud(gpu["cloud_provider"]),
        "model": fuzz_model(gpu["gpu_model"]),
        "gpu_util": maybe_string(m["gpu_util_pct"]),
        "mem_util": maybe_string(m["mem_util_pct"]),
        "temp_c": maybe_with_unit(maybe_string(m["temperature_c"]), "C"),
        "power_w": maybe_with_unit(maybe_string(m["power_w"]), "W"),
        "fan_rpm": m["fan_rpm"],
        "ecc_sbe_total": ecc_state["sbe"],
        "ecc_dbe_total": ecc_state["dbe"],
    }
    return rec


def emit_v2(ts, gpu, ecc_state):
    """v2 schema (newer agent): full field names + HBM temp + NVLink bandwidth."""
    m = base_metrics(gpu["gpu_model"], ts, gpu["gpu_id"])
    hbm_temp = round(m["temperature_c"] + np.random.uniform(2, 8), 1)
    nvlink_bw = round(np.random.uniform(0, 900), 1) if gpu["gpu_model"] in ("H100", "H200", "B200") else None
    rec = {
        "timestamp": fuzz_timestamp(ts),
        "cluster_id": fuzz_id(gpu["cluster_id"]),
        "node_id": fuzz_id(gpu["node_id"]),
        "gpu_id": gpu["gpu_id"],
        "cloud_provider": fuzz_cloud(gpu["cloud_provider"]),
        "gpu_model": fuzz_model(gpu["gpu_model"]),
        "gpu_utilization_pct": maybe_string(m["gpu_util_pct"]),
        "memory_utilization_pct": maybe_string(m["mem_util_pct"]),
        "temperature_celsius": maybe_with_unit(maybe_string(m["temperature_c"]), "C"),
        "hbm_temp_celsius": hbm_temp,
        "power_draw_watts": maybe_with_unit(maybe_string(m["power_w"]), "W"),
        "fan_speed_rpm": m["fan_rpm"],
        "nvlink_bandwidth_gbps": nvlink_bw,
        "ecc_errors_single_bit_total": ecc_state["sbe"],
        "ecc_errors_double_bit_total": ecc_state["dbe"],
        "agent_version": "2.4.1",
    }
    return rec


def inject_corruption(rec, schema_version):
    """Apply post-emission corruption: nulls, partial records, bad values."""
    # Pick the right field name set for this schema version
    if schema_version == "v1":
        util_key, temp_key, power_key, mem_key = "gpu_util", "temp_c", "power_w", "mem_util"
    else:
        util_key, temp_key, power_key, mem_key = (
            "gpu_utilization_pct", "temperature_celsius", "power_draw_watts", "memory_utilization_pct"
        )

    # Drop whole fields ~3% of the time (partial records — not just nulls)
    for key in [util_key, temp_key, power_key, mem_key]:
        if np.random.random() < 0.03 and key in rec:
            del rec[key]

    # Sentinel / impossible values ~0.3%
    if np.random.random() < 0.003 and temp_key in rec:
        rec[temp_key] = np.random.choice([-999, 9999, 0])
    if np.random.random() < 0.002 and util_key in rec:
        rec[util_key] = np.random.choice([-1, 150, 200])

    # NaN / Inf — these break naive casts
    if np.random.random() < 0.001 and power_key in rec:
        rec[power_key] = np.random.choice([float("nan"), float("inf")])

    # Unit drift: power reported in milliwatts (~1%) or memory in MiB
    if np.random.random() < 0.01 and power_key in rec and isinstance(rec.get(power_key), (int, float)):
        rec[power_key] = float(rec[power_key]) * 1000  # now in mW, no unit field
        rec["power_unit"] = "mW"

    # Free-text XID error instead of integer code (~0.5% of records get any XID)
    if np.random.random() < 0.005:
        code = int(np.random.choice(list(XID_FREE_TEXT.keys())))
        if np.random.random() < 0.5:
            rec["xid_error"] = XID_FREE_TEXT[code]  # free-text string
        else:
            rec["xid_error_code"] = code            # numeric
    return rec


def write_day(day_start, schema_version):
    """Write one daily JSONL file with the appropriate schema mix."""
    fname = f"gpu_telemetry_raw_{day_start.strftime('%Y-%m-%d')}.jsonl"
    fpath = os.path.join(RAW_DIR, fname)

    # Per-GPU ECC counter state — counters accumulate over the day
    ecc_state = {g["gpu_id"]: {"sbe": int(np.random.randint(0, 50)),
                                "dbe": int(np.random.randint(0, 3))}
                 for g in gpus}

    records = []
    for tick in range(TICKS_PER_DAY):
        ts = day_start + tick * INTERVAL
        for gpu in gpus:
            # Slowly accumulate ECC counters
            if np.random.random() < 0.002:
                ecc_state[gpu["gpu_id"]]["sbe"] += int(np.random.randint(1, 4))
            if np.random.random() < 0.0001:
                ecc_state[gpu["gpu_id"]]["dbe"] += 1
            # Counter rollover (~0.1%): firmware reset zeros the counter
            if np.random.random() < 0.001:
                ecc_state[gpu["gpu_id"]]["sbe"] = 0
                ecc_state[gpu["gpu_id"]]["dbe"] = 0

            # Pick schema for this record
            if schema_version == "v1":
                use_v2 = False
            elif schema_version == "v2":
                use_v2 = True
            else:  # mixed — rolling upgrade through the day
                progress = tick / TICKS_PER_DAY
                use_v2 = np.random.random() < progress

            rec = emit_v2(ts, gpu, ecc_state[gpu["gpu_id"]]) if use_v2 \
                  else emit_v1(ts, gpu, ecc_state[gpu["gpu_id"]])
            rec = inject_corruption(rec, "v2" if use_v2 else "v1")
            records.append(rec)

    # Late-arriving: shift ~2% of records back 5–120 min (still in the same day file)
    n_late = int(len(records) * 0.02)
    for idx in np.random.choice(len(records), size=n_late, replace=False):
        ts_key = "timestamp" if "timestamp" in records[idx] else "ts"
        ts_val = records[idx][ts_key]
        # Only shift if it's still a datetime-like ISO string
        if isinstance(ts_val, str) and "T" in ts_val:
            try:
                parsed = datetime.fromisoformat(ts_val.replace("Z", "+00:00"))
                shifted = parsed - timedelta(minutes=int(np.random.randint(5, 121)))
                records[idx][ts_key] = shifted.strftime("%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                pass

    # Near-duplicates: ~1% — same gpu_id+timestamp, slightly different metrics
    n_dupe = int(len(records) * 0.01)
    dupes = []
    for idx in np.random.choice(len(records), size=n_dupe, replace=False):
        d = dict(records[idx])
        for k in list(d.keys()):
            if isinstance(d[k], (int, float)) and "ecc" not in k and "rpm" not in k:
                d[k] = round(float(d[k]) * np.random.uniform(0.98, 1.02), 2)
        dupes.append(d)
    records.extend(dupes)

    # Shuffle so out-of-order is realistic
    np.random.shuffle(records)

    with open(fpath, "w") as f:
        for rec in records:
            # Use json.dumps with allow_nan=True so NaN/Inf survive (they're invalid JSON
            # but real agents emit them and Auto Loader has to handle the resulting
            # parse failures — exactly the kind of mess this dataset is meant to model).
            f.write(json.dumps(rec, default=str) + "\n")

        # Garbage rows (~0.1%): malformed lines that won't parse as JSON at all
        n_garbage = max(2, int(len(records) * 0.001))
        for _ in range(n_garbage):
            choice = np.random.random()
            if choice < 0.33:
                f.write('{"ts": "2026-03-0?T??:??:??Z", "gpu_id": "cls-???-node-??-gpu-?",,}\n')
            elif choice < 0.66:
                f.write("---- agent restart 2026-03-02 04:17:33 UTC ----\n")
            else:
                f.write('{"ts": "2026-03-02T05:00:00Z", "gpu_id": null, "temp_c": "ERR_SENSOR_DISCONNECTED"}\n')

    size_kb = os.path.getsize(fpath) / 1024
    print(f"  {fname}: {len(records):,} records (+garbage), {size_kb:.0f} KB, schema={schema_version}")


print(f"Writing dirty raw telemetry to {RAW_DIR}/")
for day_start, schema in DAYS:
    write_day(day_start, schema)

print("\nDone. Suggested ingestion target: anicholls.dgx.gpu_telemetry_raw")
print("These files are intentionally messy — pair with Auto Loader (rescued data column)")
print("and DLT expectations to demonstrate cleanup into a silver layer.")
