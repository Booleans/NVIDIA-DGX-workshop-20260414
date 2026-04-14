# Databricks notebook source
# MAGIC %md
# MAGIC # Custom Serverless Environments for Faster Workflows
# MAGIC
# MAGIC Serverless compute eliminates cluster management overhead, but installing custom
# MAGIC Python libraries on every job run adds startup latency. **Custom serverless environments**
# MAGIC solve this by pre-baking dependencies into a reusable environment spec — eliminating
# MAGIC cold-start library installation entirely.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | The Problem: Library Installation Overhead |
# MAGIC | **2** | Creating a Custom Environment Spec |
# MAGIC | **3** | Applying to Notebooks |
# MAGIC | **4** | Applying to Job Tasks |
# MAGIC | **5** | DABs Configuration |
# MAGIC | **6** | Comparison: Environments vs. Other Approaches |
# MAGIC
# MAGIC **Runtime:** Serverless compute &nbsp;|&nbsp; **Duration:** ~20 minutes

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. The Problem: Library Installation Overhead
# MAGIC
# MAGIC Consider a GPU telemetry analysis job that needs specialized libraries:
# MAGIC
# MAGIC ```python
# MAGIC # These get installed on EVERY serverless job run
# MAGIC %pip install polars==1.0.0 numpy>=1.26 scikit-learn plotly
# MAGIC ```
# MAGIC
# MAGIC **The cost:**
# MAGIC - Each `%pip install` takes 15-60 seconds depending on package size
# MAGIC - A job with 5 tasks, each needing the same libraries, pays that cost 5 times
# MAGIC - For hourly jobs, that's ~5 minutes per day of pure installation overhead
# MAGIC
# MAGIC Custom environments fix this by pre-resolving and caching dependencies at the
# MAGIC environment level, not the job level.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Creating a Custom Environment Spec
# MAGIC
# MAGIC An environment specification is a YAML file that defines the base runtime and additional
# MAGIC dependencies. Save it to workspace files or a Unity Catalog volume.
# MAGIC
# MAGIC ### GPU Telemetry Analysis Environment
# MAGIC
# MAGIC ```yaml
# MAGIC # /Workspace/environments/gpu_telemetry_env.yml
# MAGIC client: "1"
# MAGIC dependencies:
# MAGIC   - polars==1.0.0
# MAGIC   - numpy>=1.26,<2.0
# MAGIC   - scikit-learn==1.5.0
# MAGIC   - plotly>=5.18
# MAGIC   - great-expectations>=0.18
# MAGIC ```
# MAGIC
# MAGIC ### Creating via the notebook UI
# MAGIC
# MAGIC 1. Open any notebook attached to serverless compute
# MAGIC 2. Open the **Environment** side panel
# MAGIC 3. Select **Custom** from the **Base environment** dropdown
# MAGIC 4. Add your pip dependencies one at a time
# MAGIC 5. Click the kebab menu (three dots) > **Export environment** to save the YAML
# MAGIC 6. Save to `/Workspace/environments/` or a Unity Catalog volume

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Applying to Notebooks
# MAGIC
# MAGIC Once you've saved an environment spec, any notebook on serverless compute can use it:
# MAGIC
# MAGIC 1. Open the **Environment** side panel in your notebook
# MAGIC 2. Select **Custom** from the **Base environment** dropdown
# MAGIC 3. Click the folder icon and select your environment YAML file
# MAGIC 4. Click **Apply**
# MAGIC
# MAGIC The notebook now uses the pre-resolved dependencies — no `%pip install` needed.
# MAGIC
# MAGIC ```python
# MAGIC # With the custom environment applied, these imports work immediately
# MAGIC # No %pip install, no installation delay
# MAGIC import polars as pl
# MAGIC import numpy as np
# MAGIC from sklearn.ensemble import IsolationForest
# MAGIC import plotly.express as px
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Applying to Job Tasks
# MAGIC
# MAGIC For Lakeflow Jobs, specify the environment at the task level. Each task can use a
# MAGIC different environment or share the same one.
# MAGIC
# MAGIC In the **Jobs UI**:
# MAGIC 1. Edit your job and select a task
# MAGIC 2. Open the **Environment and Libraries** dropdown
# MAGIC 3. Click the edit icon next to the **Default** environment
# MAGIC 4. Select your custom environment version from the dropdown
# MAGIC 5. Optionally add additional libraries (wheel files, JARs) specific to this task

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. DABs Configuration
# MAGIC
# MAGIC In a `databricks.yml` bundle, reference environments at the task level using the
# MAGIC `environment_key` field that points to a named environment definition.
# MAGIC
# MAGIC ```yaml
# MAGIC # databricks.yml
# MAGIC resources:
# MAGIC   jobs:
# MAGIC     gpu_telemetry_analysis:
# MAGIC       name: "GPU Telemetry Analysis"
# MAGIC       tasks:
# MAGIC         - task_key: anomaly_detection
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/anomaly_detection
# MAGIC           environment_key: gpu_analysis_env
# MAGIC
# MAGIC         - task_key: fleet_report
# MAGIC           depends_on:
# MAGIC             - task_key: anomaly_detection
# MAGIC           notebook_task:
# MAGIC             notebook_path: notebooks/fleet_report
# MAGIC           environment_key: gpu_analysis_env
# MAGIC
# MAGIC       environments:
# MAGIC         - environment_key: gpu_analysis_env
# MAGIC           spec:
# MAGIC             client: "1"
# MAGIC             dependencies:
# MAGIC               - polars==1.0.0
# MAGIC               - numpy>=1.26,<2.0
# MAGIC               - scikit-learn==1.5.0
# MAGIC               - plotly>=5.18
# MAGIC ```
# MAGIC
# MAGIC **Key points:**
# MAGIC - `environment_key` on each task references a named environment
# MAGIC - `environments` at the job level defines the available environments
# MAGIC - Multiple tasks can share the same `environment_key`
# MAGIC - Dependencies are resolved once and cached across task runs

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Comparison: Environments vs. Other Approaches
# MAGIC
# MAGIC | Approach | Setup | Cold Start | Consistency | Best For |
# MAGIC |----------|-------|------------|-------------|----------|
# MAGIC | `%pip install` in notebook | None | Slow (installs every run) | Per-notebook | Prototyping, ad hoc |
# MAGIC | Cluster libraries | Cluster config | Slow (cluster start) | Per-cluster | Classic compute |
# MAGIC | Init scripts | Shell script | Slow (runs at startup) | Per-cluster | Complex installs, apt packages |
# MAGIC | **Custom environments** | YAML file | **Fast (pre-cached)** | **Per-environment** | **Serverless jobs, shared deps** |
# MAGIC | Unity Catalog volumes | Upload wheel | Medium | Per-wheel | Private packages |
# MAGIC
# MAGIC **Custom environments win when:**
# MAGIC - You're on serverless compute (no cluster to configure)
# MAGIC - Multiple tasks or notebooks need the same libraries
# MAGIC - Startup latency matters (hourly or more frequent jobs)
# MAGIC - You want reproducible dependency versions across environments
# MAGIC
# MAGIC **Instructor Note:** For the Fleet Intelligence team's use case — hourly pipeline jobs running on
# MAGIC serverless compute — custom environments eliminate the most common complaint about
# MAGIC serverless: "it takes forever to install my libraries." The YAML spec is version-controlled
# MAGIC alongside the DABs bundle, so dependency changes go through the same PR review
# MAGIC process as code changes. This is especially valuable for data science dependencies
# MAGIC (scikit-learn, pandas, plotly) that are large and slow to install.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Step | Action |
# MAGIC |------|--------|
# MAGIC | 1 | Create an environment YAML (via UI export or manual authoring) |
# MAGIC | 2 | Save to workspace files or UC volumes |
# MAGIC | 3 | Reference from notebooks (Environment panel) or jobs (`environment_key` in DABs) |
# MAGIC | 4 | Dependencies are pre-resolved and cached — no per-run installation |
