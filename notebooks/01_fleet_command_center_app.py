# Databricks notebook source
# MAGIC %md
# MAGIC # DGX Fleet Command Center: Databricks App
# MAGIC
# MAGIC This notebook walks through the **DGX Fleet Command Center**, a full-stack Databricks App
# MAGIC that serves as an operational dashboard for GPU fleet management. It demonstrates how
# MAGIC Databricks Apps connect analytical pipeline outputs to operational tooling.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | What is the Fleet Command Center? |
# MAGIC | **2** | Architecture: How the App Connects to the Lakehouse |
# MAGIC | **3** | App Pages and API Endpoints |
# MAGIC | **4** | Lakebase as the Serving Layer |
# MAGIC | **5** | Deployment and Configuration |
# MAGIC | **6** | Production Considerations |
# MAGIC
# MAGIC **App location:** `dgx-fleet-command-center/` in this repo

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. What is the Fleet Command Center?
# MAGIC
# MAGIC The Fleet Command Center is a **React + FastAPI** application deployed as a Databricks App.
# MAGIC It gives the Fleet Intelligence ops team a single pane of glass for GPU fleet health, replacing the
# MAGIC workflow of running ad-hoc queries across multiple notebooks and dashboards.
# MAGIC
# MAGIC **What it does:**
# MAGIC - Displays fleet-wide KPIs (total GPUs, average utilization, unresolved critical events, mean time to resolve)
# MAGIC - Shows a cluster utilization heatmap across all cloud providers
# MAGIC - Lets operators browse and filter health events by severity and type
# MAGIC - Surfaces anomaly candidates flagged by the analytical pipeline (cooling issues, ECC degradation, XID errors, temperature instability)
# MAGIC - Provides per-customer GPU chargeback summaries with estimated costs
# MAGIC - Supports creating and managing maintenance tickets that write back to Lakebase
# MAGIC
# MAGIC **Why a Databricks App instead of a dashboard?**
# MAGIC - Dashboards are read-only — the Command Center needs **write-back** (maintenance tickets)
# MAGIC - Sub-10ms point lookups from Lakebase vs. warehouse query latency
# MAGIC - Custom UI interactions (ticket creation modals, anomaly drill-down, filtering)
# MAGIC - Runs inside the Databricks security perimeter with automatic authentication

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Architecture
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────┐
# MAGIC │                     Databricks Lakehouse                        │
# MAGIC │                                                                 │
# MAGIC │  Source Tables              Pipeline (SDP)          Gold Tables  │
# MAGIC │  ┌──────────────┐     ┌───────────────────┐    ┌─────────────┐ │
# MAGIC │  │ gpu_telemetry│──▶  │ bronze ▶ silver ▶  │──▶│ fleet_health│ │
# MAGIC │  │ health_events│──▶  │     gold           │──▶│ reliability │ │
# MAGIC │  │ job_runs     │──▶  │                    │──▶│ chargeback  │ │
# MAGIC │  │ cluster_inv  │     └───────────────────┘──▶│ anomalies   │ │
# MAGIC │  └──────────────┘                              └──────┬──────┘ │
# MAGIC │                                                       │        │
# MAGIC │                                            Synced Tables       │
# MAGIC │                                                       │        │
# MAGIC ├───────────────────────────────────────────────────────┼────────┤
# MAGIC │                     Lakebase Postgres                  │        │
# MAGIC │                                                       ▼        │
# MAGIC │  ┌─────────────────────────────────────────────────────┐       │
# MAGIC │  │ gold_fleet_health_hourly  │ gold_gpu_reliability    │       │
# MAGIC │  │ gold_anomaly_candidates   │ gold_customer_chargeback│       │
# MAGIC │  │ gpu_health_events         │ cluster_inventory       │       │
# MAGIC │  │ gpu_maintenance_tickets (read/write)                │       │
# MAGIC │  └─────────────────────────────┬───────────────────────┘       │
# MAGIC │                                │                               │
# MAGIC ├────────────────────────────────┼───────────────────────────────┤
# MAGIC │                     Databricks App                             │
# MAGIC │                                │                               │
# MAGIC │  ┌──────────────┐    ┌────────▼────────┐                      │
# MAGIC │  │ React Frontend│◀──│ FastAPI Backend  │                      │
# MAGIC │  │ (static SPA) │──▶│ /api/fleet/*     │                      │
# MAGIC │  │              │   │ /api/events/*    │                      │
# MAGIC │  │ • KPI cards  │   │ /api/anomalies/* │                      │
# MAGIC │  │ • Heatmap    │   │ /api/tickets/*   │                      │
# MAGIC │  │ • Tables     │   │ /api/chargeback/*│                      │
# MAGIC │  │ • Charts     │   └─────────────────┘                      │
# MAGIC │  └──────────────┘                                              │
# MAGIC └─────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC The key design choice: **the app reads from Lakebase, not directly from Delta Lake.**
# MAGIC Gold tables are synced to Lakebase via Synced Tables, giving the app sub-10ms reads.
# MAGIC Maintenance tickets are written directly to Lakebase and synced back to Delta via
# MAGIC Lakehouse Sync (see notebook 12).

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. App Pages and API Endpoints
# MAGIC
# MAGIC The app has four pages, each backed by FastAPI endpoints that query Lakebase.
# MAGIC
# MAGIC ### Fleet Overview (`/api/fleet/*`)
# MAGIC
# MAGIC | Endpoint | Source Table | What It Shows |
# MAGIC |----------|-------------|---------------|
# MAGIC | `GET /api/fleet/kpis` | `cluster_inventory`, `gold_fleet_health_hourly`, `gpu_health_events` | Total GPUs, avg utilization, critical events, MTTR |
# MAGIC | `GET /api/fleet/heatmap` | `gold_fleet_health_hourly` | Per-cluster, per-hour utilization and temperature grid |
# MAGIC | `GET /api/fleet/gpu-distribution` | `cluster_inventory` | GPU count by model and cloud provider |
# MAGIC
# MAGIC ### Health Events (`/api/events/*`)
# MAGIC
# MAGIC | Endpoint | Source Table | What It Shows |
# MAGIC |----------|-------------|---------------|
# MAGIC | `GET /api/events?severity=critical` | `gpu_health_events` | Filterable event list with severity and type |
# MAGIC | `GET /api/events/summary` | `gpu_health_events` | Aggregated counts by severity and event type |
# MAGIC | `GET /api/events/{event_id}` | `gpu_health_events` | Single event detail |
# MAGIC
# MAGIC ### Anomaly Investigation (`/api/anomalies/*`)
# MAGIC
# MAGIC | Endpoint | Source Table | What It Shows |
# MAGIC |----------|-------------|---------------|
# MAGIC | `GET /api/anomalies` | `gold_anomaly_candidates` | GPUs flagged for cooling issues, ECC degradation, XID errors, temp instability |
# MAGIC | `GET /api/anomalies/{gpu_id}` | `gold_gpu_reliability` | Per-GPU reliability score |
# MAGIC
# MAGIC ### Chargeback (`/api/chargeback/*`)
# MAGIC
# MAGIC | Endpoint | Source Table | What It Shows |
# MAGIC |----------|-------------|---------------|
# MAGIC | `GET /api/chargeback` | `gold_customer_chargeback` | Per-customer GPU hours, job success rates, estimated cost by GPU model |
# MAGIC
# MAGIC ### Maintenance Tickets (`/api/tickets/*`) — **Read/Write**
# MAGIC
# MAGIC | Endpoint | Operation | What It Does |
# MAGIC |----------|-----------|-------------|
# MAGIC | `GET /api/tickets` | Read | List all tickets, optionally filtered by status |
# MAGIC | `POST /api/tickets` | **Write** | Create a new maintenance ticket in Lakebase |
# MAGIC | `PATCH /api/tickets/{id}` | **Write** | Update ticket status or assignment |
# MAGIC
# MAGIC This is the **write-back pattern** — operators act on analytical insights by creating
# MAGIC tickets, which flow back to Delta Lake through Lakehouse Sync.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Lakebase as the Serving Layer
# MAGIC
# MAGIC The backend connects to Lakebase using `asyncpg` with connection parameters injected
# MAGIC by the Databricks App runtime via environment variables:
# MAGIC
# MAGIC ```yaml
# MAGIC # app.yaml
# MAGIC env:
# MAGIC   - name: PGHOST
# MAGIC     valueFrom: database
# MAGIC   - name: PGPORT
# MAGIC     valueFrom: database
# MAGIC   - name: PGDATABASE
# MAGIC     valueFrom: database
# MAGIC   - name: PGUSER
# MAGIC     valueFrom: database
# MAGIC ```
# MAGIC
# MAGIC When `valueFrom: database` is set, the Databricks App runtime automatically provisions
# MAGIC and injects Lakebase credentials — no secrets management needed.
# MAGIC
# MAGIC The app also supports a **demo mode** that serves static JSON when Lakebase isn't
# MAGIC configured, making it easy to develop and demo locally without a live database.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Deployment
# MAGIC
# MAGIC The app is deployed using the Databricks CLI:
# MAGIC
# MAGIC ```bash
# MAGIC # From the dgx-fleet-command-center/ directory
# MAGIC databricks apps deploy dgx-fleet-command-center \
# MAGIC   --source-code-path . \
# MAGIC   --profile e2-demo-field-eng
# MAGIC ```
# MAGIC
# MAGIC ### Project structure
# MAGIC
# MAGIC ```
# MAGIC dgx-fleet-command-center/
# MAGIC ├── app.yaml                    # Databricks App config (command, env vars)
# MAGIC ├── app.py                      # FastAPI entry point (lifespan, routes, static serving)
# MAGIC ├── requirements.txt            # Python dependencies (fastapi, uvicorn, asyncpg)
# MAGIC ├── server/
# MAGIC │   ├── config.py               # Lakebase connection config from env vars
# MAGIC │   ├── db.py                   # asyncpg pool with demo-mode fallback
# MAGIC │   ├── models.py               # Pydantic models for request validation
# MAGIC │   └── routes/
# MAGIC │       ├── fleet.py            # KPIs, heatmap, GPU distribution
# MAGIC │       ├── events.py           # Health event list, summary, detail
# MAGIC │       ├── anomalies.py        # Anomaly candidates, reliability scores
# MAGIC │       ├── tickets.py          # Maintenance ticket CRUD
# MAGIC │       └── chargeback.py       # Customer cost summaries
# MAGIC ├── frontend/
# MAGIC │   ├── src/
# MAGIC │   │   ├── App.tsx             # Router (fleet, events, anomalies, chargeback)
# MAGIC │   │   ├── pages/              # One page component per app section
# MAGIC │   │   └── components/         # KpiCard, Heatmap, EventsTable, etc.
# MAGIC │   └── package.json            # React, Recharts, Lucide icons
# MAGIC ├── demo_data/                  # Static JSON for offline/demo mode
# MAGIC └── static/index.html           # Built frontend served by FastAPI
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Production Considerations
# MAGIC
# MAGIC ### Keeping the data fresh
# MAGIC
# MAGIC The app's data is only as fresh as the Lakebase sync. In production:
# MAGIC
# MAGIC | Data | Refresh Strategy | Typical Latency |
# MAGIC |------|-----------------|-----------------|
# MAGIC | Gold tables (KPIs, anomalies, chargeback) | Synced Tables in **Continuous** mode | ~15 seconds |
# MAGIC | Health events | Synced Tables in **Continuous** mode | ~15 seconds |
# MAGIC | Cluster inventory | Synced Tables in **Triggered** mode (after pipeline refresh) | Minutes |
# MAGIC | Maintenance tickets | Written directly to Lakebase | Immediate |
# MAGIC
# MAGIC ### Scaling
# MAGIC
# MAGIC - **Lakebase autoscaling** handles read traffic automatically (0.5–32 CU)
# MAGIC - **Read replicas** can be added for the app's read-heavy endpoints while the primary
# MAGIC   handles ticket writes
# MAGIC - The app itself is stateless — Databricks Apps can scale horizontally
# MAGIC
# MAGIC ### Security
# MAGIC
# MAGIC - App runs inside the Databricks security perimeter
# MAGIC - Users authenticate via Databricks SSO automatically
# MAGIC - Lakebase credentials are injected by the runtime, not stored in code
# MAGIC - Parameterized queries (`$1`, `$2`) throughout — no SQL injection risk
# MAGIC
# MAGIC ### Extending the app
# MAGIC
# MAGIC Realistic next steps for a production deployment:
# MAGIC - **Alerting integration** — connect anomaly detections to PagerDuty or Slack
# MAGIC - **Historical trends** — add time-series charts for utilization and temperature over days/weeks
# MAGIC - **Drill-down from heatmap** — click a cluster cell to see per-GPU detail
# MAGIC - **Ticket workflow** — add escalation paths, SLA tracking, and auto-assignment rules
# MAGIC - **Role-based views** — different layouts for NOC operators vs. capacity planners vs. finance

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Component | Role |
# MAGIC |-----------|------|
# MAGIC | **SDP Pipeline** | Transforms raw telemetry into gold-layer analytics |
# MAGIC | **Lakebase** | Serves gold data at low latency + stores operational writes |
# MAGIC | **Synced Tables** | Keeps Lakebase in sync with Delta (reverse ETL) |
# MAGIC | **FastAPI Backend** | Queries Lakebase, serves API endpoints |
# MAGIC | **React Frontend** | Interactive dashboard with charts, tables, ticket management |
# MAGIC | **Databricks Apps** | Hosts and secures the full-stack application |
# MAGIC
# MAGIC The Fleet Command Center demonstrates the **full loop**: analytical insights flow from
# MAGIC the pipeline through Lakebase to the app, and operational actions (tickets) flow back
# MAGIC from the app through Lakebase to Delta Lake — closing the gap between analytics and operations.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # When is it appropriate to build an app in Databricks instead of a dashboard?
# MAGIC
# MAGIC **A dashboard presents information for consumption. An app embeds information alongside workflows to drive action**. Dashboards let you *look*; apps let you *do*. Both can display the same charts and metrics — the difference is what happens *next*.[^1_1]
# MAGIC
# MAGIC ## Build a Dashboard When...
# MAGIC
# MAGIC Databricks AI/BI Dashboards are the right tool for read-only, reporting-oriented use cases:
# MAGIC
# MAGIC - **Executive or stakeholder reporting** — tracking KPIs, business metrics, and operational performance across departments
# MAGIC - **Sales, marketing, or financial reporting** — pipeline tracking, campaign performance, budget analysis with drill-down capabilities
# MAGIC - **Broad distribution** — dashboards can be published account-wide and shared with users who don't even have workspace access
# MAGIC - **Self-service exploration** — your audience needs natural language queries, filters, and on-the-fly exploration without needing to write code
# MAGIC - **No custom logic or input needed** — the insights are fully derivable from existing data without user interaction
# MAGIC
# MAGIC
# MAGIC ## Build a Databricks App When...
# MAGIC
# MAGIC Databricks Apps (built with Streamlit, Dash, Gradio, Flask, Shiny, etc.) are appropriate when the use case goes beyond passive consumption:
# MAGIC
# MAGIC - **Users need to write back to data** — e.g., a sales rep inputs a new lead and sees their pipeline metrics update immediately, with data flowing into the underlying tables
# MAGIC - **Custom role-specific workflows** — tailored experiences for specific teams (e.g., a data cleaning tool, an anomaly reviewer, a model inference UI) that go beyond what a BI layout can handle
# MAGIC - **AI/ML model interaction** — calling LLMs, running sentiment analysis, or surfacing predictive model outputs in an interactive interface
# MAGIC - **Multi-step processes or forms** — onboarding flows, parameter configurators, or any multi-screen workflow where state is passed between steps
# MAGIC - **Triggering downstream actions** — when insights need to kick off a Databricks Workflow, update a system, or assign tasks rather than just display data
# MAGIC - **Complex interactivity that BI tools can't handle** — e.g., deep drill-downs into individual records, dynamic parameter builders, or custom UI components
# MAGIC
# MAGIC
# MAGIC ## Quick Decision Heuristic
# MAGIC
# MAGIC | Signal | Dashboard | App |
# MAGIC | :-- | :-- | :-- |
# MAGIC | Audience reads data, no input needed | ✅ |  |
# MAGIC | Audience needs to submit or edit data |  | ✅ |
# MAGIC | Sharing broadly across the org | ✅ |  |
# MAGIC | Custom per-role or per-user workflow |  | ✅ |
# MAGIC | Visualization + filters are sufficient | ✅ |  |
# MAGIC | Needs to call a model or trigger a job |  | ✅ |
# MAGIC | No-code/low-code authoring desired | ✅ |  |
# MAGIC | Requires Python frameworks (Streamlit, etc.) |  | ✅ |
# MAGIC
# MAGIC A practical rule of thumb: if a stakeholder's next step after viewing the dashboard would require switching to *another tool* to act on what they saw, that's a strong signal to build an app instead.
# MAGIC
