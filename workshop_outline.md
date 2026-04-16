# NVIDIA DGX Workshop Outline

Databricks training for the NVIDIA DGX GPU telemetry team (Fleet Intelligence). Demonstration-style
sessions with runnable examples — not hands-on labs.

## Audience

- Primary: Data engineers familiar with Databricks, using DABs and code-first workflows
- Secondary: ML engineers and data scientists
- Domain: GPU fleet telemetry across AWS, Azure, GCP, and Oracle

## Source Data

Four tables in `anicholls.dgx`:

| Table | Description | Approx Rows |
|-------|-------------|-------------|
| `cluster_inventory` | 50 clusters across 4 clouds with GPU specs | 50 |
| `gpu_telemetry` | Per-GPU metrics: utilization, temp, power, ECC, XID | ~2.2M |
| `gpu_health_events` | Alert events: throttle, ECC, NVLink, driver crash | 5,000 |
| `job_runs` | ML job executions: framework, duration, status | 10,000 |

Additional data file: `data/gpu_health_events_detailed.jsonl` — 200 health events with event-type-specific diagnostic payloads (JSONL, for Topic 16).

---

## Session Plan

### Session 1: The Big Picture (~50 min)

| # | Topic | Notebook | Duration | Key Concepts |
|---|-------|----------|----------|-------------|
| 1 | Fleet Command Center App | `01_fleet_command_center_app.py` | 20 min | Databricks Apps, React + FastAPI, Lakebase serving layer, write-back pattern |
| 2 | AI/BI Genie Room | `02_genie_room_demo.py` | 30 min | Natural language analytics, instructions, SQL expressions, curated questions, REST API deployment |

**Learning objectives:** See the end-to-end vision — a full-stack operational app and natural-language analytics over GPU fleet data. Understand what the rest of the workshop builds toward.

---

### Session 2: Foundations (3 hours)

| # | Topic | Notebook | Duration | Key Concepts |
|---|-------|----------|----------|-------------|
| 3 | PySpark Fundamentals | `03_pyspark_fundamentals.py` | 75 min | DataFrames, select, filter, aggregate, join, window, UDFs, performance |
| 4 | Delta Lake Deep Dive | `04_delta_lake_deep_dive.py` | 75 min | ACID transactions, time travel, multi-table txns, conflict detection, shallow clones |
| 16 | VARIANT & Semi-Structured Data | `16_variant_semi_structured.py` | 30 min | VARIANT type, PARSE_JSON, `:` path extraction, VARIANT_GET, SCHEMA_OF_VARIANT_AGG, bronze-to-silver patterns |

**Learning objectives:** Confident with PySpark DataFrame API; understand Delta Lake's reliability guarantees; model semi-structured telemetry payloads with VARIANT.

---

### Session 3: Pipelines & Orchestration (2.5 hours)

| # | Topic | Notebook | Duration | Key Concepts |
|---|-------|----------|----------|-------------|
| 6a | **Build Your First Pipeline (Hands-On Lab)** | `06a_build_your_first_pipeline.py` | 75 min | Streaming tables, materialized views, STREAM(), expectations, LEFT JOIN enrichment, gold aggregations, DABs deployment |
| 6 | Workflow to Pipeline | `06_workflow_to_pipeline.py` | 45 min | Multi-task job vs. declarative pipeline, DABs config, when to use which |
| 7 | Pipeline Expectations | `07_pipeline_expectations.py` | 30 min | EXPECT/DROP/FAIL in SQL and Python, grouped expectations, quarantine pattern |
| 5 | Alerts in Workflows | `05_alerts_in_workflows.py` | 30 min | SQL alerts as job tasks, DQ/anomaly/SLA/cost alerts, notifications |
| 8 | SDP Unit Testing | `08_sdp_unit_testing.py` | 30 min | pytest in Lakeflow Editor, isolated SparkSession, mock data, expectation verification |
| 9 | Streaming Time Travel | `09_streaming_time_travel.py` | 25 min | Rewind API, pipeline recovery, replay, CASCADE behavior |

**Dependencies:** Topic 6a is the hands-on lab with reference solutions in `pipelines/lab/`. Topic 6 references `pipelines/gpu_fleet_pipeline_sql.sql` and `pipelines/gpu_fleet_pipeline_python.py`. Topic 8 references `pipelines/tests/test_gpu_fleet_pipeline.py`. Topic 9 references `pipelines/gpu_fleet_pipeline_sql.sql` and builds on pipeline concepts from Topics 6/6a and 7.

**Learning objectives:** Build a pipeline hands-on from scratch; compare workflow vs. pipeline approaches; embed data quality; configure alerting; test pipeline logic; recover streaming pipelines with the Rewind API.

---

### Session 4: Ingestion & Operational Layer (~2.5 hours)

| # | Topic | Notebook | Duration | Key Concepts |
|---|-------|----------|----------|-------------|
| 11 | Zerobus Ingestion | `11_zerobus_ingestion.py` | 30 min | Push-based ingestion, Python SDK, REST API, OTEL/DCGM integration |
| 12 | Lakebase Operational | `12_lakebase_operational.py` | 35 min | Synced tables, psycopg2, Lakehouse Sync, SCD Type 2, full-loop architecture |
| 13 | Lakebase Branching & Recovery | `13_lakebase_branching.py` | 30 min | Copy-on-write branching, schema diff, snapshots, point-in-time restore, branch protection |
| 10 | DBSQL AI Functions | `10_dbsql_ai_functions.sql` | 30 min | ai_classify, ai_query, ai_extract, ai_similarity, ai_summarize |

**Learning objectives:** Push telemetry directly to Unity Catalog via Zerobus and OpenTelemetry; bridge analytics and operations with Lakebase; safely evolve database schemas with branching; enrich telemetry with LLM intelligence using pure SQL.

---

### Session 5: Streaming & Advanced Topics (~1.5 hours)

| # | Topic | Notebook | Duration | Key Concepts |
|---|-------|----------|----------|-------------|
| 15 | Real-Time Mode | `15_realtime_mode_streaming.py` | 30 min | Sub-5ms latency, Kafka sources, trigger comparison, architecture patterns |
| 14 | Custom Serverless Envs | `14_custom_serverless_environments.py` | 20 min | Environment YAML, DABs config, eliminate cold-start installs |
| 16 | VARIANT & Semi-Structured Data | `16_variant_semi_structured.py` | 30 min | VARIANT type, PARSE_JSON, `:` path extraction, bronze-to-silver patterns |

**Learning objectives:** Understand when real-time mode is appropriate; speed up serverless job startup; model semi-structured telemetry payloads with VARIANT.

---

## Total Duration

~10.5 hours across 5 sessions. Session 1 sets the vision; Sessions 2–5 are independent and can be reordered based on audience interest.

## Pipeline Files

| File | Description |
|------|-------------|
| `pipelines/gpu_fleet_pipeline_sql.sql` | SQL medallion pipeline with expectations |
| `pipelines/gpu_fleet_pipeline_python.py` | Python equivalent using `pyspark.pipelines` |
| `pipelines/tests/test_gpu_fleet_pipeline.py` | pytest unit tests for the Python pipeline (Lakeflow Editor) |
| `pipelines/lab/step2_bronze.sql` | Lab Step 2: bronze only (reference solution) |
| `pipelines/lab/step3_silver.sql` | Lab Step 3: bronze + silver with WHERE filters |
| `pipelines/lab/step4_expectations.sql` | Lab Step 4: bronze + silver with expectations |
| `pipelines/lab/step5_enrichment.sql` | Lab Step 5: adds enrichment join |
| `pipelines/lab/step6_complete.sql` | Lab Step 6: complete SQL pipeline with gold layer |
| `pipelines/lab/step7_complete.py` | Lab Step 7: complete Python pipeline equivalent |

## Requirements

- Databricks workspace with Unity Catalog enabled
- DBR 16.0+ (DBR 17.1+ for real-time mode; DBR 18.x for SDP unit testing)
- DBSQL Pro or Serverless warehouse (for AI functions)
- Tables loaded in `anicholls.dgx` schema
