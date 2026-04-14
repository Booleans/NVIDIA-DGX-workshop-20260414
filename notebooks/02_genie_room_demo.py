# Databricks notebook source
# MAGIC %md
# MAGIC # AI/BI Genie Room: Natural Language Fleet Analytics
# MAGIC
# MAGIC A Genie Room gives analysts a natural-language interface to query data — no SQL required.
# MAGIC Users type questions like "Which GPUs had ECC errors yesterday?" and Genie generates
# MAGIC and runs the SQL behind the scenes, returning results in a conversational format.
# MAGIC
# MAGIC This notebook walks through the design and deployment of a **DGX GPU Fleet Health & Analytics** Genie
# MAGIC Room that queries the same four telemetry tables used throughout the workshop.
# MAGIC
# MAGIC | Section | Topic | What You'll See |
# MAGIC |---------|-------|-----------------|
# MAGIC | **1** | Why a Genie Room for GPU Fleet Data? | The case for natural-language analytics |
# MAGIC | **2** | Genie Room Anatomy | The components that make a room effective |
# MAGIC | **3** | Tables & Join Relationships | Connecting the four fleet tables |
# MAGIC | **4** | Instructions | Business context, terminology, formatting, and edge cases |
# MAGIC | **5** | SQL Expressions | Reusable named metrics Genie can reference |
# MAGIC | **6** | Curated Questions | Starter questions shown to users |
# MAGIC | **7** | Example SQL Queries | Pre-built queries that teach Genie the expected patterns |
# MAGIC | **8** | Deploy via REST API | Programmatic creation using the Genie Spaces API |
# MAGIC | **9** | Testing the Room | Verifying Genie answers correctly |
# MAGIC
# MAGIC **Runtime:** Any &nbsp;|&nbsp; **Duration:** ~30 minutes &nbsp;|&nbsp; **Requires:** DBSQL Pro or Serverless warehouse

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Why a Genie Room for GPU Fleet Data?
# MAGIC
# MAGIC The DGX fleet generates telemetry across 50 clusters, 4 cloud providers, and ~500 GPUs.
# MAGIC Today, answering questions about fleet health requires writing SQL or asking an engineer
# MAGIC to run a query. This creates bottlenecks:
# MAGIC
# MAGIC | Who Needs Answers | What They Ask | Why SQL Is a Barrier |
# MAGIC |-------------------|---------------|---------------------|
# MAGIC | **NOC operators** | "Which GPUs are overheating right now?" | On-call during incidents — no time to write queries |
# MAGIC | **Capacity planners** | "What's utilization by cloud provider this week?" | Know the business question but not the table schema |
# MAGIC | **Finance / chargeback** | "How much GPU time did customer X consume?" | Need cost estimates using model-specific pricing they don't know |
# MAGIC | **Engineering managers** | "What's our job success rate by framework?" | Want a quick answer, not a 20-minute query session |
# MAGIC | **Executives** | "How healthy is the fleet?" | Need a high-level summary, not raw data |
# MAGIC
# MAGIC A Genie Room solves this by letting anyone ask these questions in plain English. The
# MAGIC room encodes the team's domain knowledge — join relationships, pricing formulas,
# MAGIC terminology definitions, data quality filters — so Genie generates correct SQL every time.
# MAGIC
# MAGIC ### What makes GPU fleet data a good fit for Genie?
# MAGIC
# MAGIC - **Star schema with clear joins** — one dimension table (`cluster_inventory`) joined to
# MAGIC   three fact tables on `cluster_id`. Genie handles this pattern well.
# MAGIC - **Domain-specific terminology** — "unhealthy", "idle", "MTTR", "ECC errors" all have
# MAGIC   precise definitions that vary by team. Instructions encode these once.
# MAGIC - **Recurring questions** — the same 15-20 questions get asked weekly (utilization by
# MAGIC   cloud, unresolved events, cost by customer). Curated questions make these one-click.
# MAGIC - **Data quality caveats** — sensor glitches, NULL readings, and duplicates need to be
# MAGIC   filtered consistently. Instructions ensure Genie always applies the right filters.
# MAGIC - **Cross-functional audience** — operators, engineers, finance, and leadership all need
# MAGIC   answers from the same data but at different levels of detail.
# MAGIC
# MAGIC ### What a Genie Room does NOT replace
# MAGIC
# MAGIC - **Dashboards** — Genie is for ad-hoc questions. Recurring KPIs still belong on a
# MAGIC   dashboard (or the Fleet Command Center app).
# MAGIC - **Alerting** — Genie doesn't monitor or page. Use workflow alerts (notebook 05) for that.
# MAGIC - **Complex analysis** — Multi-step investigations, ML feature engineering, and pipeline
# MAGIC   development still need notebooks and SQL editors.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Genie Room Anatomy
# MAGIC
# MAGIC A well-configured Genie Room has six components. Skipping any of them leads to
# MAGIC inaccurate or confusing answers.
# MAGIC
# MAGIC | Component | Purpose | What Happens If You Skip It |
# MAGIC |-----------|---------|---------------------------|
# MAGIC | **Tables** | Data sources Genie can query | Genie has nothing to query |
# MAGIC | **Description** | High-level room purpose shown to users | Users don't know what to ask |
# MAGIC | **Instructions** | Business context, terminology, formatting rules | Genie misinterprets questions and returns wrong aggregations |
# MAGIC | **SQL Expressions** | Named reusable metrics (reliability score, cost estimate) | Genie invents its own formulas, which may be wrong |
# MAGIC | **Curated Questions** | Clickable starter questions | Users stare at a blank prompt with no idea where to begin |
# MAGIC | **Example SQL Queries** | Reference queries Genie learns from | Genie generates suboptimal SQL or misses join conditions |
# MAGIC
# MAGIC **The most important component is instructions.** A Genie Room with great instructions
# MAGIC and no example queries will outperform a room with many example queries but poor
# MAGIC instructions.

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** This is worth emphasizing. Most teams create a Genie Room by
# MAGIC selecting tables and writing 2-3 curated questions, then wonder why Genie gets things
# MAGIC wrong. The instructions are where you encode business logic, terminology, data quality
# MAGIC caveats, and join relationships — everything Genie needs to generate correct SQL.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Tables & Join Relationships
# MAGIC
# MAGIC The room includes all four workshop tables:
# MAGIC
# MAGIC | Table | Rows | Role |
# MAGIC |-------|------|------|
# MAGIC | `anicholls.dgx.cluster_inventory` | 50 | Dimension table — cloud, region, GPU model, customer |
# MAGIC | `anicholls.dgx.gpu_telemetry` | ~2.2M | Fact table — per-GPU metrics every minute |
# MAGIC | `anicholls.dgx.gpu_health_events` | 5,000 | Fact table — alerts, failures, resolutions |
# MAGIC | `anicholls.dgx.job_runs` | 10,000 | Fact table — ML job executions |
# MAGIC
# MAGIC **Join relationships** (all on `cluster_id`):
# MAGIC
# MAGIC ```
# MAGIC                         ┌──────────────────────┐
# MAGIC                         │  cluster_inventory    │
# MAGIC                         │  (dimension table)    │
# MAGIC                         │  cluster_id (PK)      │
# MAGIC                         └──────┬───┬───┬────────┘
# MAGIC                                │   │   │
# MAGIC               ┌────────────────┘   │   └────────────────┐
# MAGIC               ▼                    ▼                    ▼
# MAGIC   ┌───────────────────┐ ┌────────────────────┐ ┌───────────────┐
# MAGIC   │  gpu_telemetry    │ │  gpu_health_events │ │  job_runs     │
# MAGIC   │  cluster_id (FK)  │ │  cluster_id (FK)   │ │  cluster_id   │
# MAGIC   │  gpu_id           │ │  gpu_id            │ │  (FK)         │
# MAGIC   └───────────────────┘ └────────────────────┘ └───────────────┘
# MAGIC
# MAGIC   telemetry ↔ health_events also joinable on gpu_id
# MAGIC ```
# MAGIC
# MAGIC **Why this matters for Genie:** Without explicit join hints in the instructions, Genie
# MAGIC may attempt a CROSS JOIN or pick the wrong join key. The instructions tell Genie
# MAGIC "always join to `cluster_inventory` on `cluster_id` to get GPU model, region, and cloud
# MAGIC provider."

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Instructions
# MAGIC
# MAGIC Instructions are free-text guidance that Genie references when generating SQL. They
# MAGIC should cover:
# MAGIC
# MAGIC ### 4a. Business Context
# MAGIC Tell Genie what the data represents and who is asking questions:
# MAGIC
# MAGIC > *"This room serves the DGX Cloud fleet operations team. The fleet consists of ~500 GPUs
# MAGIC > across 50 clusters spanning four cloud providers (AWS, Azure, GCP, Oracle). Users ask
# MAGIC > about GPU health, utilization trends, hardware failures, job performance, and cost."*
# MAGIC
# MAGIC ### 4b. Terminology Definitions
# MAGIC Define every term that could be ambiguous:
# MAGIC
# MAGIC > - *"Utilization" without qualification means `gpu_utilization_pct`*
# MAGIC > - *"ECC errors" means `ecc_errors_single_bit + ecc_errors_double_bit`*
# MAGIC > - *"Unhealthy" GPU = double-bit ECC errors, frequent XID errors, or unresolved critical events*
# MAGIC > - *"Idle" GPU = `gpu_utilization_pct < 5`*
# MAGIC > - *"MTTR" = Mean Time to Resolution = `AVG(resolved_at - timestamp)` for resolved events*
# MAGIC
# MAGIC ### 4c. Data Quality Caveats
# MAGIC Tell Genie about known data issues so it filters them:
# MAGIC
# MAGIC > - *"~0.5% of telemetry rows have NULL utilization, temperature, or power — filter these"*
# MAGIC > - *"~0.1% of temperature readings are sensor glitches (-40, 150, 200, 999) — use `BETWEEN -10 AND 100`"*
# MAGIC > - *"~20% of health events have NULL resolved_at (still unresolved)"*
# MAGIC
# MAGIC ### 4d. Join Relationships
# MAGIC Explicitly state how tables connect:
# MAGIC
# MAGIC > - *"cluster_inventory.cluster_id = gpu_telemetry.cluster_id"*
# MAGIC > - *"cluster_inventory.cluster_id = gpu_health_events.cluster_id"*
# MAGIC > - *"cluster_inventory.cluster_id = job_runs.cluster_id"*
# MAGIC > - *"gpu_telemetry.gpu_id = gpu_health_events.gpu_id (for per-GPU correlation)"*
# MAGIC
# MAGIC ### 4e. Formatting Preferences
# MAGIC Keep output consistent:
# MAGIC
# MAGIC > - *"Round percentages to 2 decimal places, temperatures to 1"*
# MAGIC > - *"Use LIMIT 20 by default; 'top' or 'worst' without a number means 10"*
# MAGIC > - *"All timestamps are UTC"*
# MAGIC
# MAGIC ### 4f. Cost Estimation Formula
# MAGIC Encode the business-specific pricing:
# MAGIC
# MAGIC > - *"A100 = $2.50/GPU-hr, H100 = $4.00/GPU-hr, H200 = $5.50/GPU-hr, B200 = $7.00/GPU-hr"*
# MAGIC
# MAGIC ### 4g. Edge Cases
# MAGIC Prevent bad answers:
# MAGIC
# MAGIC > - *"Telemetry data covers March 1–3, 2026 only"*
# MAGIC > - *"Fleet GPU models are A100, H100, H200, B200 only"*
# MAGIC > - *"If a requested cluster doesn't exist, say so rather than returning empty results"*

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** Walk through 3-4 of these instruction categories and explain *why*
# MAGIC each matters. The best demo: ask the room a question with and without a key instruction
# MAGIC to show the difference. For example, ask "what is the average temperature?" — without
# MAGIC the sensor glitch filter instruction, Genie includes the 999-degree readings.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. SQL Expressions (Named Metrics)
# MAGIC
# MAGIC SQL expressions define reusable formulas that Genie can reference by name. Instead
# MAGIC of Genie inventing its own reliability formula, it uses the one you define.
# MAGIC
# MAGIC | Expression Name | Description | Formula |
# MAGIC |----------------|-------------|---------|
# MAGIC | `reliability_score` | GPU reliability 0-100, penalizes critical events, ECC, XID | `100 - (critical*10) - (warning*3) - (unresolved*5) - (ecc_double*15) - (xid*2)` |
# MAGIC | `estimated_cost_usd` | GPU-hour cost by model | `gpu_hours * CASE model WHEN 'A100' THEN 2.50 ... END` |
# MAGIC | `utilization_tier` | Categorize: Idle/Low/Medium/High/Saturated | `CASE WHEN < 5 THEN 'Idle' ... END` |
# MAGIC | `time_to_resolve_min` | Event resolution time in minutes | `(unix_timestamp(resolved_at) - unix_timestamp(timestamp)) / 60` |
# MAGIC | `is_sensor_valid` | Filter for clean telemetry readings | `utilization IS NOT NULL AND temp BETWEEN -10 AND 100 AND power IS NOT NULL` |
# MAGIC | `job_duration_hrs` | Job duration from start/end timestamps | `(unix_timestamp(end_time) - unix_timestamp(start_time)) / 3600` |
# MAGIC | `total_fleet_gpus` | GPU count for a cluster | `gpu_count_per_node * node_count` |
# MAGIC
# MAGIC **Why this matters:** When a user asks "what is the reliability score for cluster cls-007?",
# MAGIC Genie uses your `reliability_score` formula rather than guessing. This is especially
# MAGIC important for complex metrics where the exact weighting is a business decision.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Curated Questions
# MAGIC
# MAGIC Curated questions are displayed as clickable suggestions when users open the room.
# MAGIC They serve two purposes: helping users get started AND teaching Genie the types of
# MAGIC questions this room is designed for.
# MAGIC
# MAGIC **Design guidelines:**
# MAGIC - Mix simple (single table) and complex (multi-table join) questions
# MAGIC - Cover each table at least once
# MAGIC - Include at least one question that uses a named SQL expression
# MAGIC - Include at least one time-based analysis
# MAGIC - Keep questions conversational, not SQL-like
# MAGIC
# MAGIC **Our curated questions:**
# MAGIC
# MAGIC | Question | Tables Involved | Complexity |
# MAGIC |----------|----------------|------------|
# MAGIC | What is the average GPU utilization by cloud provider? | telemetry + inventory | Simple join + GROUP BY |
# MAGIC | Which GPUs had double-bit ECC errors in the last 24 hours? | telemetry | Simple filter |
# MAGIC | Show me the top 10 hottest GPUs by average temperature | telemetry | Aggregation + sort |
# MAGIC | What is the job success rate by framework? | job_runs | Simple GROUP BY |
# MAGIC | How many critical health events are still unresolved? | health_events | Filter + count |
# MAGIC | Which clusters have the most XID errors? | telemetry + inventory | Join + GROUP BY |
# MAGIC | What is the estimated cost per customer this month? | job_runs + inventory | Join + SQL expression |
# MAGIC | Compare average utilization between H100 and B200 GPUs by hour | telemetry + inventory | Join + time series |
# MAGIC | What is the mean time to resolution for each event type? | health_events | Aggregation + SQL expression |
# MAGIC | Show me GPUs that are idle but drawing high power | telemetry + inventory | CTE + filter |
# MAGIC | Which cloud provider has the best GPU reliability? | telemetry + events + inventory | Multi-table |
# MAGIC | How does temperature correlate with utilization across GPU models? | telemetry + inventory | Analytical |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Example SQL Queries
# MAGIC
# MAGIC Example queries teach Genie the SQL patterns you expect. They are not shown to
# MAGIC users — they are reference material for the model. Include queries that demonstrate:
# MAGIC
# MAGIC - How to join tables correctly
# MAGIC - How to filter out data quality issues
# MAGIC - How to use named SQL expressions
# MAGIC - Complex patterns (CTEs, window functions, CASE expressions)
# MAGIC
# MAGIC Here are three representative examples from our room configuration:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Example 1: Average utilization by cloud provider (simple join + aggregation)
# MAGIC -- Demonstrates: cluster_inventory join, NULL filtering, GROUP BY
# MAGIC
# MAGIC SELECT
# MAGIC   c.cloud_provider,
# MAGIC   ROUND(AVG(t.gpu_utilization_pct), 2) AS avg_utilization,
# MAGIC   ROUND(AVG(t.memory_utilization_pct), 2) AS avg_memory_util,
# MAGIC   COUNT(*) AS reading_count
# MAGIC FROM anicholls.dgx.gpu_telemetry t
# MAGIC JOIN anicholls.dgx.cluster_inventory c ON t.cluster_id = c.cluster_id
# MAGIC WHERE t.gpu_utilization_pct IS NOT NULL
# MAGIC GROUP BY c.cloud_provider
# MAGIC ORDER BY avg_utilization DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Example 2: Mean time to resolution by event type and severity
# MAGIC -- Demonstrates: conditional aggregation, PERCENTILE_APPROX, health_events table
# MAGIC
# MAGIC SELECT
# MAGIC   event_type,
# MAGIC   severity,
# MAGIC   COUNT(*) AS total_events,
# MAGIC   SUM(CASE WHEN resolved_at IS NOT NULL THEN 1 ELSE 0 END) AS resolved_count,
# MAGIC   ROUND(AVG(
# MAGIC     CASE WHEN resolved_at IS NOT NULL
# MAGIC     THEN (unix_timestamp(resolved_at) - unix_timestamp(timestamp)) / 60
# MAGIC     END
# MAGIC   ), 2) AS avg_mttr_min,
# MAGIC   ROUND(PERCENTILE_APPROX(
# MAGIC     CASE WHEN resolved_at IS NOT NULL
# MAGIC     THEN (unix_timestamp(resolved_at) - unix_timestamp(timestamp)) / 60
# MAGIC     END, 0.5
# MAGIC   ), 2) AS median_mttr_min
# MAGIC FROM anicholls.dgx.gpu_health_events
# MAGIC GROUP BY event_type, severity
# MAGIC ORDER BY event_type, severity

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Example 3: Idle GPUs drawing high power (CTE + multi-table join)
# MAGIC -- Demonstrates: CTE pattern, sensor filtering, join for model info
# MAGIC
# MAGIC WITH gpu_avg AS (
# MAGIC   SELECT
# MAGIC     gpu_id,
# MAGIC     cluster_id,
# MAGIC     ROUND(AVG(gpu_utilization_pct), 2) AS avg_util,
# MAGIC     ROUND(AVG(power_draw_watts), 2) AS avg_power,
# MAGIC     ROUND(AVG(temperature_celsius), 1) AS avg_temp
# MAGIC   FROM anicholls.dgx.gpu_telemetry
# MAGIC   WHERE gpu_utilization_pct IS NOT NULL
# MAGIC     AND power_draw_watts IS NOT NULL
# MAGIC     AND temperature_celsius BETWEEN -10 AND 100
# MAGIC   GROUP BY gpu_id, cluster_id
# MAGIC )
# MAGIC SELECT
# MAGIC   g.gpu_id,
# MAGIC   g.cluster_id,
# MAGIC   c.gpu_model,
# MAGIC   c.cloud_provider,
# MAGIC   g.avg_util,
# MAGIC   g.avg_power,
# MAGIC   g.avg_temp
# MAGIC FROM gpu_avg g
# MAGIC JOIN anicholls.dgx.cluster_inventory c ON g.cluster_id = c.cluster_id
# MAGIC WHERE g.avg_util < 5
# MAGIC   AND g.avg_power > 200
# MAGIC ORDER BY g.avg_power DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Deploying a Genie Room
# MAGIC
# MAGIC Genie Rooms are deployed in two steps: **create** the room with the REST API (which
# MAGIC sets up the title, description, warehouse, and tables), then **configure** the
# MAGIC instructions, curated questions, SQL expressions, and example queries through the
# MAGIC Settings panel in the UI.
# MAGIC
# MAGIC The full configuration for this room is stored in `genie_room/gpu_fleet_genie_room.json`.
# MAGIC
# MAGIC ### Step 1: Create the room via Databricks CLI
# MAGIC
# MAGIC The `databricks genie create-space` command creates the room and attaches tables.
# MAGIC Tables are passed inside a `serialized_space` JSON string with `version: 2` and a
# MAGIC `data_sources.tables` array. Table identifiers must be sorted alphabetically.
# MAGIC
# MAGIC ```bash
# MAGIC # Create the Genie Room with all 4 tables
# MAGIC databricks genie create-space <warehouse-id> \
# MAGIC   '{"version":2,"data_sources":{"tables":[
# MAGIC     {"identifier":"anicholls.dgx.cluster_inventory"},
# MAGIC     {"identifier":"anicholls.dgx.gpu_health_events"},
# MAGIC     {"identifier":"anicholls.dgx.gpu_telemetry"},
# MAGIC     {"identifier":"anicholls.dgx.job_runs"}
# MAGIC   ]}}' \
# MAGIC   --title "DGX GPU Fleet Health & Analytics" \
# MAGIC   --description "Ask natural-language questions about GPU fleet health, utilization, job performance, and operational events."
# MAGIC ```
# MAGIC
# MAGIC This returns a `space_id` you'll use to open the room in the UI.
# MAGIC
# MAGIC ### Step 2: Configure instructions, questions, and expressions in the UI
# MAGIC
# MAGIC Open the room in the Databricks workspace and click the **Settings** (gear) icon.
# MAGIC The API supports creating rooms and attaching tables, but instructions, curated
# MAGIC questions, SQL expressions, and example queries are configured through the UI.
# MAGIC All values to add are in `genie_room/gpu_fleet_genie_room.json`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8a. General Instructions
# MAGIC
# MAGIC In Settings > **General Instructions**, paste the full instructions text from the
# MAGIC `instructions` field in the JSON config. This is the single most impactful
# MAGIC configuration — it covers:
# MAGIC
# MAGIC - Business context (what the fleet is, who asks questions)
# MAGIC - Table descriptions (row counts, column meanings, data quality caveats)
# MAGIC - Terminology (13 defined terms: "utilization", "ECC errors", "unhealthy", "MTTR", etc.)
# MAGIC - Join relationships (all 4 join conditions on `cluster_id` and `gpu_id`)
# MAGIC - Formatting preferences (rounding, LIMIT defaults, sort order)
# MAGIC - Cost estimation formula (per-model GPU-hour pricing)
# MAGIC - Edge cases (data date range, valid GPU models, missing clusters)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8b. Sample Questions
# MAGIC
# MAGIC In Settings > **Sample Questions**, add each question from the `curated_questions`
# MAGIC array. These appear as clickable suggestions when users open the room. Our 12
# MAGIC questions span all 4 tables and range from simple filters to multi-table analytics:
# MAGIC
# MAGIC 1. What is the average GPU utilization by cloud provider?
# MAGIC 2. Which GPUs had double-bit ECC errors in the last 24 hours?
# MAGIC 3. Show me the top 10 hottest GPUs by average temperature
# MAGIC 4. What is the job success rate by framework?
# MAGIC 5. How many critical health events are still unresolved?
# MAGIC 6. Which clusters have the most XID errors?
# MAGIC 7. What is the estimated cost per customer this month?
# MAGIC 8. Compare average utilization between H100 and B200 GPUs by hour
# MAGIC 9. What is the mean time to resolution for each event type?
# MAGIC 10. Show me GPUs that are idle but drawing high power
# MAGIC 11. Which cloud provider has the best GPU reliability?
# MAGIC 12. How does temperature correlate with utilization across GPU models?

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8c. SQL Expressions
# MAGIC
# MAGIC In Settings > **SQL Expressions**, add each expression from the `sql_expressions`
# MAGIC array. Each needs a name, description, and the SQL expression itself. Our 7
# MAGIC expressions:
# MAGIC
# MAGIC | Name | What It Computes |
# MAGIC |------|-----------------|
# MAGIC | `reliability_score` | GPU reliability 0-100, weighted penalties for events and errors |
# MAGIC | `estimated_cost_usd` | GPU-hour cost using per-model pricing |
# MAGIC | `utilization_tier` | Categorizes into Idle/Low/Medium/High/Saturated |
# MAGIC | `time_to_resolve_min` | Event resolution time in minutes |
# MAGIC | `is_sensor_valid` | Boolean filter excluding NULL and out-of-range readings |
# MAGIC | `job_duration_hrs` | Job duration computed from start/end timestamps |
# MAGIC | `total_fleet_gpus` | Total GPU count for a cluster |

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8d. Example SQL Queries
# MAGIC
# MAGIC In Settings > **Example SQL Queries**, add each query from the `example_sql_queries`
# MAGIC array. Each has a natural-language question paired with the SQL Genie should
# MAGIC generate. Our 8 queries demonstrate joins, CTEs, conditional aggregation,
# MAGIC PERCENTILE_APPROX, and CASE expressions — teaching Genie the patterns it should
# MAGIC follow for this dataset.

# COMMAND ----------

# MAGIC %md
# MAGIC **Instructor Note:** The key teaching point is the two-step deployment model. The REST
# MAGIC API handles the structural setup (room, warehouse, tables). The UI handles the
# MAGIC intelligence layer (instructions, expressions, queries). Emphasize that the JSON config
# MAGIC file is the source of truth — it makes the room reproducible even though configuration
# MAGIC is manual today.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9. Testing the Room
# MAGIC
# MAGIC After configuring the room, test it with questions of increasing complexity:
# MAGIC
# MAGIC **Level 1 — Single table, no joins:**
# MAGIC > "How many health events are unresolved?"
# MAGIC >
# MAGIC > Expected: count where `resolved_at IS NULL` (~1,000 events)
# MAGIC
# MAGIC **Level 2 — Join required:**
# MAGIC > "What is the average GPU temperature by GPU model?"
# MAGIC >
# MAGIC > Expected: joins telemetry to inventory, filters sensor glitches, groups by `gpu_model`
# MAGIC
# MAGIC **Level 3 — Named SQL expression:**
# MAGIC > "What is the estimated cost for customer cust-1234?"
# MAGIC >
# MAGIC > Expected: uses the `estimated_cost_usd` formula with correct per-model pricing
# MAGIC
# MAGIC **Level 4 — Terminology test:**
# MAGIC > "Show me unhealthy GPUs"
# MAGIC >
# MAGIC > Expected: interprets "unhealthy" using the definition from instructions (ECC, XID, unresolved critical)
# MAGIC
# MAGIC **Level 5 — Edge case:**
# MAGIC > "What was the utilization last week?"
# MAGIC >
# MAGIC > Expected: notes that data only covers March 1–3, 2026
# MAGIC
# MAGIC If Genie gets any of these wrong, refine the instructions — the fix is almost always
# MAGIC better instructions, not more example queries.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC | Component | What Makes It Good | Common Mistake |
# MAGIC |-----------|-------------------|----------------|
# MAGIC | **Instructions** | Business context, terminology, joins, formatting, edge cases | Writing 2 sentences and hoping Genie figures it out |
# MAGIC | **SQL Expressions** | Named metrics with exact formulas (reliability, cost) | Letting Genie invent formulas that don't match business logic |
# MAGIC | **Curated Questions** | Mix of simple and complex, covering all tables | Only including simple single-table questions |
# MAGIC | **Example Queries** | Demonstrate joins, CTEs, filters, and aggregation patterns | Skipping this because "Genie should figure it out" |
# MAGIC | **Tables** | Include dimension tables for enrichment, not just fact tables | Only adding the main fact table without the dimension table |
# MAGIC | **Testing** | Progressive difficulty from single-table to terminology to edge cases | Trying one question and declaring it done |
# MAGIC
# MAGIC **The quality of a Genie Room is determined by the quality of its instructions.** Invest
# MAGIC time in writing thorough instructions and you'll spend less time fixing bad answers.
