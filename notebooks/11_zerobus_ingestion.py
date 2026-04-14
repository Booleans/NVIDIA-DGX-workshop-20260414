# Databricks notebook source
# MAGIC %md
# MAGIC # Ingesting GPU Telemetry with Zerobus
# MAGIC
# MAGIC Zerobus Ingest is Databricks' push-based ingestion connector for writing data directly
# MAGIC into Unity Catalog tables. Unlike Auto Loader (which polls cloud storage), Zerobus
# MAGIC accepts data pushed from producers — ideal for IoT devices, GPU agents, and real-time
# MAGIC telemetry streams.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | Architecture: Push vs. Pull Ingestion |
# MAGIC | **2** | Setup: Table, Service Principal, Endpoint |
# MAGIC | **3** | Python SDK: Send GPU Telemetry Records |
# MAGIC | **4** | REST API: Send Records via HTTP |
# MAGIC | **5** | Verify Ingestion |
# MAGIC | **6** | Production Considerations |
# MAGIC | **7** | OpenTelemetry Integration: DCGM to Zerobus |
# MAGIC
# MAGIC **Runtime:** DBR 16.0+ &nbsp;|&nbsp; **Duration:** ~30 minutes
# MAGIC
# MAGIC **Instructor Note:** Zerobus is the natural ingestion path for GPU telemetry agents
# MAGIC running on DGX nodes. Each node pushes its metrics directly to a Zerobus endpoint —
# MAGIC no intermediate file storage, no polling delay.

# COMMAND ----------

dbutils.widgets.text("catalog", "anicholls", "Catalog")
dbutils.widgets.text("schema", "dgx", "Schema")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Architecture: Push vs. Pull Ingestion
# MAGIC
# MAGIC | | Auto Loader (Pull) | Zerobus (Push) |
# MAGIC |-|-------------------|----------------|
# MAGIC | **Flow** | Files land in cloud storage -> Auto Loader detects and ingests | Producer pushes records directly to Zerobus endpoint |
# MAGIC | **Latency** | Seconds to minutes (polling interval) | Sub-second (persistent gRPC connection) |
# MAGIC | **Best for** | Batch files, log archives, partner data drops | IoT sensors, GPU agents, real-time events |
# MAGIC | **Protocol** | Cloud storage APIs (S3, ADLS, GCS) | gRPC (high throughput) or REST (stateless) |
# MAGIC | **Schema** | Inferred or specified at reader | Must match target table schema |
# MAGIC
# MAGIC **For the Fleet Intelligence team:** GPU telemetry agents on each DGX node can push metrics via the
# MAGIC Zerobus gRPC SDK for high-throughput, low-latency ingestion. Edge devices or lightweight
# MAGIC collectors can use the REST API when gRPC isn't available.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Setup: Table, Service Principal, Endpoint
# MAGIC
# MAGIC Before sending data, you need three things:
# MAGIC
# MAGIC ### 2a. Target table in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the target table for Zerobus ingestion
# MAGIC CREATE TABLE IF NOT EXISTS anicholls.dgx.zerobus_gpu_telemetry (
# MAGIC   timestamp       TIMESTAMP,
# MAGIC   cluster_id      STRING,
# MAGIC   node_id         STRING,
# MAGIC   gpu_id          STRING,
# MAGIC   cloud_provider  STRING,
# MAGIC   gpu_utilization_pct   DOUBLE,
# MAGIC   temperature_celsius   DOUBLE,
# MAGIC   power_draw_watts      DOUBLE,
# MAGIC   fan_speed_rpm         INT,
# MAGIC   ecc_errors_single_bit INT,
# MAGIC   ecc_errors_double_bit INT
# MAGIC )
# MAGIC COMMENT 'GPU telemetry ingested via Zerobus push'

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2b. Service principal (workspace admin)
# MAGIC
# MAGIC ```sql
# MAGIC -- Grant the service principal access to the target table
# MAGIC GRANT USE CATALOG ON CATALOG anicholls TO `<service-principal-uuid>`;
# MAGIC GRANT USE SCHEMA ON SCHEMA anicholls.dgx TO `<service-principal-uuid>`;
# MAGIC GRANT MODIFY, SELECT ON TABLE anicholls.dgx.zerobus_gpu_telemetry TO `<service-principal-uuid>`;
# MAGIC ```
# MAGIC
# MAGIC ### 2c. Zerobus endpoint
# MAGIC
# MAGIC The endpoint follows this pattern:
# MAGIC ```
# MAGIC https://<workspace-id>.zerobus.<region>.cloud.databricks.com
# MAGIC ```
# MAGIC
# MAGIC Get your workspace ID from the browser URL (the numeric value after `o=`).

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Python SDK: Send GPU Telemetry Records
# MAGIC
# MAGIC Install the SDK:
# MAGIC ```
# MAGIC pip install databricks-zerobus-ingest-sdk
# MAGIC ```
# MAGIC
# MAGIC The SDK provides both synchronous and asynchronous clients. The synchronous version
# MAGIC is shown here for clarity.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from zerobus.sdk.sync import ZerobusSdk
# MAGIC from zerobus.sdk.shared import RecordType, StreamConfigurationOptions, TableProperties
# MAGIC from datetime import datetime
# MAGIC import random
# MAGIC
# MAGIC # --- Configuration ---
# MAGIC SERVER_ENDPOINT = "https://1234567890123456.zerobus.us-west-2.cloud.databricks.com"
# MAGIC WORKSPACE_URL = "https://dbc-a1b2c3d4-e5f6.cloud.databricks.com"
# MAGIC TABLE_NAME = "anicholls.dgx.zerobus_gpu_telemetry"
# MAGIC CLIENT_ID = dbutils.secrets.get("zerobus", "client_id")
# MAGIC CLIENT_SECRET = dbutils.secrets.get("zerobus", "client_secret")
# MAGIC
# MAGIC # --- Create SDK client and stream ---
# MAGIC sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL)
# MAGIC table_props = TableProperties(TABLE_NAME)
# MAGIC options = StreamConfigurationOptions(record_type=RecordType.JSON)
# MAGIC stream = sdk.create_stream(CLIENT_ID, CLIENT_SECRET, table_props, options)
# MAGIC
# MAGIC try:
# MAGIC     # Simulate a GPU agent pushing 10 telemetry readings
# MAGIC     for i in range(10):
# MAGIC         record = {
# MAGIC             "timestamp": datetime.utcnow().isoformat(),
# MAGIC             "cluster_id": "cls-001",
# MAGIC             "node_id": "cls-001-node-00",
# MAGIC             "gpu_id": f"cls-001-node-00-gpu-{i % 4}",
# MAGIC             "cloud_provider": "AWS",
# MAGIC             "gpu_utilization_pct": round(random.uniform(40, 95), 1),
# MAGIC             "temperature_celsius": round(random.uniform(55, 80), 1),
# MAGIC             "power_draw_watts": round(random.uniform(300, 650), 1),
# MAGIC             "fan_speed_rpm": random.randint(2000, 4000),
# MAGIC             "ecc_errors_single_bit": 0,
# MAGIC             "ecc_errors_double_bit": 0,
# MAGIC         }
# MAGIC
# MAGIC         # ingest_record_offset returns an offset for tracking
# MAGIC         offset = stream.ingest_record_offset(record)
# MAGIC
# MAGIC     # Wait for the last record to be durably committed
# MAGIC     stream.wait_for_offset(offset)
# MAGIC     print(f"Ingested 10 records. Last offset: {offset}")
# MAGIC
# MAGIC finally:
# MAGIC     stream.close()
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Async variant for high-throughput agents
# MAGIC
# MAGIC ```python
# MAGIC from zerobus.sdk.shared import AckCallback
# MAGIC
# MAGIC class TelemetryAckHandler(AckCallback):
# MAGIC     """Track acknowledgments from Zerobus."""
# MAGIC     def __init__(self):
# MAGIC         self.acked = 0
# MAGIC         self.errors = 0
# MAGIC
# MAGIC     def on_ack(self, offset: int) -> None:
# MAGIC         self.acked += 1
# MAGIC
# MAGIC     def on_error(self, offset: int, error_message: str) -> None:
# MAGIC         self.errors += 1
# MAGIC         print(f"Error at offset {offset}: {error_message}")
# MAGIC
# MAGIC ack_handler = TelemetryAckHandler()
# MAGIC options = StreamConfigurationOptions(
# MAGIC     record_type=RecordType.JSON,
# MAGIC     ack_callback=ack_handler,
# MAGIC )
# MAGIC
# MAGIC # With the callback, ingest_record() is fire-and-forget
# MAGIC # The callback fires asynchronously when the server acknowledges
# MAGIC stream = sdk.create_stream(CLIENT_ID, CLIENT_SECRET, table_props, options)
# MAGIC for record in generate_telemetry():  # your telemetry generator
# MAGIC     stream.ingest_record(record)
# MAGIC stream.close()
# MAGIC print(f"Acked: {ack_handler.acked}, Errors: {ack_handler.errors}")
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. REST API: Send Records via HTTP
# MAGIC
# MAGIC For lightweight collectors or environments where the gRPC SDK isn't available, use the
# MAGIC REST API. Each request is stateless — no persistent connection required.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Obtain an OAuth token
# MAGIC
# MAGIC ```bash
# MAGIC # Fetch a scoped OAuth token for the Zerobus endpoint
# MAGIC export WORKSPACE_URL="https://dbc-a1b2c3d4-e5f6.cloud.databricks.com"
# MAGIC export WORKSPACE_ID="1234567890123456"
# MAGIC export DATABRICKS_CLIENT_ID="your-client-id"
# MAGIC export DATABRICKS_CLIENT_SECRET="your-client-secret"
# MAGIC
# MAGIC authorization_details='[{
# MAGIC   "type": "unity_catalog_privileges",
# MAGIC   "privileges": ["USE CATALOG"],
# MAGIC   "object_type": "CATALOG",
# MAGIC   "object_full_path": "anicholls"
# MAGIC }, {
# MAGIC   "type": "unity_catalog_privileges",
# MAGIC   "privileges": ["USE SCHEMA"],
# MAGIC   "object_type": "SCHEMA",
# MAGIC   "object_full_path": "anicholls.dgx"
# MAGIC }, {
# MAGIC   "type": "unity_catalog_privileges",
# MAGIC   "privileges": ["SELECT", "MODIFY"],
# MAGIC   "object_type": "TABLE",
# MAGIC   "object_full_path": "anicholls.dgx.zerobus_gpu_telemetry"
# MAGIC }]'
# MAGIC
# MAGIC export OAUTH_TOKEN=$(curl -s -X POST \
# MAGIC   -u "$DATABRICKS_CLIENT_ID:$DATABRICKS_CLIENT_SECRET" \
# MAGIC   -d "grant_type=client_credentials" \
# MAGIC   -d "scope=all-apis" \
# MAGIC   -d "resource=api://databricks/workspaces/$WORKSPACE_ID/zerobusDirectWriteApi" \
# MAGIC   --data-urlencode "authorization_details=$authorization_details" \
# MAGIC   "$WORKSPACE_URL/oidc/v1/token" | jq -r '.access_token')
# MAGIC ```
# MAGIC
# MAGIC ### Step 2: POST telemetry records
# MAGIC
# MAGIC ```bash
# MAGIC export ZEROBUS_ENDPOINT="https://$WORKSPACE_ID.zerobus.us-west-2.cloud.databricks.com"
# MAGIC
# MAGIC curl -X POST \
# MAGIC   "$ZEROBUS_ENDPOINT/zerobus/v1/tables/anicholls.dgx.zerobus_gpu_telemetry/insert" \
# MAGIC   -H "Content-Type: application/json" \
# MAGIC   -H "Authorization: Bearer $OAUTH_TOKEN" \
# MAGIC   -d '[
# MAGIC     {
# MAGIC       "timestamp": "2026-04-08T12:00:00Z",
# MAGIC       "cluster_id": "cls-001",
# MAGIC       "node_id": "cls-001-node-00",
# MAGIC       "gpu_id": "cls-001-node-00-gpu-0",
# MAGIC       "cloud_provider": "AWS",
# MAGIC       "gpu_utilization_pct": 78.5,
# MAGIC       "temperature_celsius": 72.3,
# MAGIC       "power_draw_watts": 485.0,
# MAGIC       "fan_speed_rpm": 3200,
# MAGIC       "ecc_errors_single_bit": 0,
# MAGIC       "ecc_errors_double_bit": 0
# MAGIC     },
# MAGIC     {
# MAGIC       "timestamp": "2026-04-08T12:00:00Z",
# MAGIC       "cluster_id": "cls-001",
# MAGIC       "node_id": "cls-001-node-00",
# MAGIC       "gpu_id": "cls-001-node-00-gpu-1",
# MAGIC       "cloud_provider": "AWS",
# MAGIC       "gpu_utilization_pct": 91.2,
# MAGIC       "temperature_celsius": 76.8,
# MAGIC       "power_draw_watts": 612.0,
# MAGIC       "fan_speed_rpm": 3800,
# MAGIC       "ecc_errors_single_bit": 1,
# MAGIC       "ecc_errors_double_bit": 0
# MAGIC     }
# MAGIC   ]'
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Verify Ingestion

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check records ingested via Zerobus
# MAGIC SELECT *
# MAGIC FROM anicholls.dgx.zerobus_gpu_telemetry
# MAGIC ORDER BY timestamp DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quick ingestion stats
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_records,
# MAGIC   MIN(timestamp) AS earliest,
# MAGIC   MAX(timestamp) AS latest,
# MAGIC   COUNT(DISTINCT gpu_id) AS distinct_gpus
# MAGIC FROM anicholls.dgx.zerobus_gpu_telemetry

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Production Considerations
# MAGIC
# MAGIC | Factor | gRPC (Python SDK) | REST API |
# MAGIC |--------|-------------------|----------|
# MAGIC | **Throughput** | High (persistent connection, batching) | Lower (per-request handshake) |
# MAGIC | **Latency** | Sub-second | Higher per-record |
# MAGIC | **Connection model** | Persistent — counts against concurrency quota | Stateless — no connection limits |
# MAGIC | **Best for** | GPU agents running continuously on nodes | Edge devices, infrequent senders, scripts |
# MAGIC | **Error handling** | Async callbacks, offset tracking | HTTP status codes, retry on 429/503 |
# MAGIC | **Protocol support** | JSON, Protobuf | JSON only |
# MAGIC | **SDK languages** | Python, Rust, Java, Go, TypeScript | Any HTTP client |
# MAGIC
# MAGIC **For production GPU telemetry ingestion:**
# MAGIC - Use the gRPC SDK on each DGX node agent for high-throughput, low-latency push
# MAGIC - Use Protobuf (`RecordType.PROTO`) for bandwidth efficiency at scale
# MAGIC - Implement the `AckCallback` for at-least-once delivery guarantees
# MAGIC - Use `dbutils.secrets` (or a vault) for client credentials — never hardcode
# MAGIC
# MAGIC **Instructor Note:** Zerobus fills the gap between batch file ingestion (Auto Loader) and
# MAGIC real-time streaming (Kafka). For GPU telemetry where each node pushes metrics every
# MAGIC few seconds, Zerobus eliminates the need for an intermediate message bus. The data
# MAGIC lands directly in a Delta table in Unity Catalog — ready for pipeline processing.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. OpenTelemetry Integration: DCGM to Zerobus
# MAGIC
# MAGIC The DGX fleet likely already runs **NVIDIA DCGM** (Data Center GPU Manager) on every
# MAGIC node to collect GPU metrics. Zerobus now **natively supports the OpenTelemetry Protocol
# MAGIC (OTLP)** — meaning you can point a standard OTEL Collector directly at Zerobus and
# MAGIC stream traces, logs, and metrics into Unity Catalog Delta tables with no custom code.
# MAGIC
# MAGIC > **Status:** Zerobus OTLP ingestion is in **Beta**. It supports gRPC transport and
# MAGIC > accepts all three OTEL signal types (metrics, traces, logs). Each signal is routed
# MAGIC > to its own Delta table via the `x-databricks-zerobus-table-name` header. The OTEL
# MAGIC > Collector's `oauth2clientauthextension` handles automatic token refresh — no manual
# MAGIC > token management needed.
# MAGIC
# MAGIC ### The pipeline
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────┐     ┌──────────────────┐     ┌─────────────────────┐     ┌──────────────┐
# MAGIC │ NVIDIA DCGM  │────▶│ DCGM Exporter    │────▶│ OpenTelemetry       │────▶│ Zerobus OTLP │
# MAGIC │ (on each GPU │     │ (Prometheus fmt)  │     │ Collector            │     │ endpoint     │
# MAGIC │  node)       │     │ :9400/metrics     │     │ (scrape + transform  │     │ (native gRPC)│
# MAGIC └─────────────┘     └──────────────────┘     │  + OTLP export)      │     │ ──▶ Delta    │
# MAGIC                                               └─────────────────────┘     │    tables    │
# MAGIC                                                                           └──────────────┘
# MAGIC ```
# MAGIC
# MAGIC | Component | Role | Already in Place? |
# MAGIC |-----------|------|-------------------|
# MAGIC | **DCGM** | Collects GPU metrics from the driver | Yes — standard on DGX nodes |
# MAGIC | **DCGM Exporter** | Exposes metrics as Prometheus endpoint on `:9400` | Yes — standard in GPU k8s clusters |
# MAGIC | **OTEL Collector** | Scrapes Prometheus, transforms, exports OTLP to Zerobus | New — config-only, no custom code |
# MAGIC | **Zerobus** | Accepts OTLP gRPC, writes to Delta tables | Databricks-native |
# MAGIC
# MAGIC No bridge scripts, no custom agents, no intermediate storage. The Collector scrapes
# MAGIC DCGM Exporter and exports directly to Zerobus over OTLP gRPC.
# MAGIC
# MAGIC ### Why this matters for the DGX fleet
# MAGIC
# MAGIC - **Zero custom code** — the OTEL Collector handles scraping, transformation, and export via YAML config
# MAGIC - **Your telemetry lives in Delta** — queryable by your data team, trainable by ML models, retained as long as you need
# MAGIC - **Vendor-neutral** — the same Collector can fan out to Databricks, Grafana, Datadog, or all three simultaneously
# MAGIC - **No 30-day retention walls** — unlike proprietary observability backends, Delta tables retain data on your terms
# MAGIC - **Battle-tested** — the OTEL Collector handles retries, batching, backpressure, and token refresh out of the box

# COMMAND ----------

# MAGIC %md
# MAGIC ### DCGM metrics that map to our telemetry table
# MAGIC
# MAGIC DCGM Exporter exposes GPU metrics in Prometheus format. Here's how the standard
# MAGIC DCGM metric names map to our `gpu_telemetry` schema:
# MAGIC
# MAGIC | DCGM Metric | Prometheus Name | Our Column |
# MAGIC |-------------|----------------|------------|
# MAGIC | GPU utilization | `DCGM_FI_DEV_GPU_UTIL` | `gpu_utilization_pct` |
# MAGIC | Memory utilization | `DCGM_FI_DEV_MEM_COPY_UTIL` | `memory_utilization_pct` |
# MAGIC | GPU temperature | `DCGM_FI_DEV_GPU_TEMP` | `temperature_celsius` |
# MAGIC | Power draw | `DCGM_FI_DEV_POWER_USAGE` | `power_draw_watts` |
# MAGIC | Fan speed | `DCGM_FI_DEV_FAN_SPEED` | `fan_speed_rpm` |
# MAGIC | SM clock | `DCGM_FI_DEV_SM_CLOCK` | `clock_speed_mhz` |
# MAGIC | Memory clock | `DCGM_FI_DEV_MEM_CLOCK` | `memory_clock_mhz` |
# MAGIC | Single-bit ECC | `DCGM_FI_DEV_ECC_SBE_VOL_TOTAL` | `ecc_errors_single_bit` |
# MAGIC | Double-bit ECC | `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL` | `ecc_errors_double_bit` |
# MAGIC | XID errors | `DCGM_FI_DEV_XID_ERRORS` | `xid_error_code` |
# MAGIC | PCIe throughput (tx) | `DCGM_FI_DEV_PCIE_TX_THROUGHPUT` | `pcie_throughput_gbps` |
# MAGIC
# MAGIC The OTEL Collector scrapes these Prometheus metrics and exports them as OTLP metrics
# MAGIC to Zerobus, which writes them into a Delta table with the standard `_otel_metrics`
# MAGIC schema.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Target table setup
# MAGIC
# MAGIC Zerobus OTLP writes to pre-created Delta tables with a specific schema. For GPU
# MAGIC metrics, create the metrics table (the schema matches the OTEL metrics data model):

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the OTEL metrics table for GPU telemetry
# MAGIC -- Schema follows the OpenTelemetry metrics data model
# MAGIC CREATE TABLE IF NOT EXISTS anicholls.dgx.gpu_otel_metrics (
# MAGIC   `time`                    TIMESTAMP,
# MAGIC   `observed_time`           TIMESTAMP,
# MAGIC   `metric_name`             STRING,
# MAGIC   `metric_description`      STRING,
# MAGIC   `metric_unit`             STRING,
# MAGIC   `start_time`              TIMESTAMP,
# MAGIC   `type`                    STRING,
# MAGIC   `is_monotonic`            BOOLEAN,
# MAGIC   `aggregation_temporality` STRING,
# MAGIC   `value_double`            DOUBLE,
# MAGIC   `value_int`               BIGINT,
# MAGIC   `exemplars`               VARIANT,
# MAGIC   `attributes`              VARIANT,
# MAGIC   `service_name`            STRING,
# MAGIC   `resource`                VARIANT,
# MAGIC   `scope`                   VARIANT,
# MAGIC   `histogram`               VARIANT,
# MAGIC   `exp_histogram`           VARIANT
# MAGIC )
# MAGIC CLUSTER BY (`time`, `service_name`)
# MAGIC COMMENT 'GPU telemetry via DCGM Exporter -> OTEL Collector -> Zerobus OTLP'

# COMMAND ----------

# MAGIC %md
# MAGIC ### OTEL Collector configuration (recommended)
# MAGIC
# MAGIC This is the **recommended production approach**. The Collector scrapes DCGM Exporter,
# MAGIC filters to the GPU metrics we need, and exports directly to Zerobus over OTLP gRPC.
# MAGIC The `oauth2clientauthextension` handles token minting and automatic refresh from
# MAGIC service principal credentials.
# MAGIC
# MAGIC ```yaml
# MAGIC # otel-collector-config.yaml
# MAGIC # Deploy as a DaemonSet or sidecar alongside DCGM Exporter on each DGX node.
# MAGIC
# MAGIC extensions:
# MAGIC   # OAuth2 extension mints and refreshes tokens automatically
# MAGIC   oauth2client/metrics:
# MAGIC     client_id: ${DATABRICKS_CLIENT_ID}
# MAGIC     client_secret: ${DATABRICKS_CLIENT_SECRET}
# MAGIC     token_url: "https://${WORKSPACE_URL}/oidc/v1/token"
# MAGIC     scopes: ["all-apis"]
# MAGIC     endpoint_params:
# MAGIC       resource: "api://databricks/workspaces/${WORKSPACE_ID}/zerobusDirectWriteApi"
# MAGIC       authorization_details: >-
# MAGIC         [{"type":"unity_catalog_privileges","privileges":["USE CATALOG"],
# MAGIC           "object_type":"CATALOG","object_full_path":"anicholls"},
# MAGIC          {"type":"unity_catalog_privileges","privileges":["USE SCHEMA"],
# MAGIC           "object_type":"SCHEMA","object_full_path":"anicholls.dgx"},
# MAGIC          {"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],
# MAGIC           "object_type":"TABLE","object_full_path":"anicholls.dgx.gpu_otel_metrics"}]
# MAGIC
# MAGIC receivers:
# MAGIC   prometheus:
# MAGIC     config:
# MAGIC       scrape_configs:
# MAGIC         - job_name: 'dcgm-exporter'
# MAGIC           scrape_interval: 15s
# MAGIC           static_configs:
# MAGIC             - targets: ['localhost:9400']
# MAGIC           metric_relabel_configs:
# MAGIC             - source_labels: [__name__]
# MAGIC               regex: 'DCGM_FI_DEV_(GPU_UTIL|MEM_COPY_UTIL|GPU_TEMP|POWER_USAGE|FAN_SPEED|SM_CLOCK|MEM_CLOCK|ECC_SBE_VOL_TOTAL|ECC_DBE_VOL_TOTAL|XID_ERRORS|PCIE_TX_THROUGHPUT)'
# MAGIC               action: keep
# MAGIC
# MAGIC processors:
# MAGIC   batch:
# MAGIC     send_batch_size: 100
# MAGIC     timeout: 10s
# MAGIC
# MAGIC exporters:
# MAGIC   otlp/zerobus:
# MAGIC     endpoint: "https://${WORKSPACE_ID}.zerobus.${REGION}.cloud.databricks.com:443"
# MAGIC     auth:
# MAGIC       authenticator: oauth2client/metrics
# MAGIC     headers:
# MAGIC       x-databricks-zerobus-table-name: "anicholls.dgx.gpu_otel_metrics"
# MAGIC
# MAGIC   # Optional: fan out to your existing observability stack simultaneously
# MAGIC   # otlphttp/grafana:
# MAGIC   #   endpoint: "https://grafana.internal/otlp"
# MAGIC
# MAGIC service:
# MAGIC   extensions: [oauth2client/metrics]
# MAGIC   pipelines:
# MAGIC     metrics:
# MAGIC       receivers: [prometheus]
# MAGIC       processors: [batch]
# MAGIC       exporters: [otlp/zerobus]
# MAGIC ```
# MAGIC
# MAGIC Run the Collector:
# MAGIC ```bash
# MAGIC ./otelcol-contrib --config otel-collector-config.yaml
# MAGIC ```
# MAGIC
# MAGIC That's it. DCGM metrics flow directly into `anicholls.dgx.gpu_otel_metrics` as Delta
# MAGIC records — no bridge scripts, no custom agents.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fan-out: Databricks + existing observability stack
# MAGIC
# MAGIC A key advantage of the OTEL Collector is **multi-destination export**. If the fleet team
# MAGIC already uses Grafana or Datadog for real-time GPU dashboards, the Collector can send
# MAGIC the same DCGM metrics to both Databricks (for analytics and ML) and the existing stack
# MAGIC (for operational alerting) — from a single scrape.
# MAGIC
# MAGIC ```yaml
# MAGIC # Add a second exporter to the config above:
# MAGIC exporters:
# MAGIC   otlp/zerobus:
# MAGIC     endpoint: "https://${WORKSPACE_ID}.zerobus.${REGION}.cloud.databricks.com:443"
# MAGIC     auth:
# MAGIC       authenticator: oauth2client/metrics
# MAGIC     headers:
# MAGIC       x-databricks-zerobus-table-name: "anicholls.dgx.gpu_otel_metrics"
# MAGIC
# MAGIC   otlphttp/grafana:
# MAGIC     endpoint: "https://grafana.internal/otlp"
# MAGIC
# MAGIC service:
# MAGIC   pipelines:
# MAGIC     metrics:
# MAGIC       receivers: [prometheus]
# MAGIC       processors: [batch]
# MAGIC       exporters: [otlp/zerobus, otlphttp/grafana]  # fan out to both
# MAGIC ```
# MAGIC
# MAGIC The telemetry is no longer trapped in a proprietary system with a 30-day retention
# MAGIC window. It lives in Delta, alongside your business data, queryable by your data teams,
# MAGIC trainable by your ML models, and retained for as long as you need.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Querying OTEL metrics in Databricks SQL
# MAGIC
# MAGIC Once metrics are flowing, you can query them with standard SQL. The OTEL metrics
# MAGIC schema uses `VARIANT` columns for attributes, which you extract with `:` path syntax:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Average GPU temperature by node over the last hour (from OTEL metrics table)
# MAGIC -- SELECT
# MAGIC --   attributes:gpu::string AS gpu_id,
# MAGIC --   attributes:Hostname::string AS node,
# MAGIC --   ROUND(AVG(value_double), 1) AS avg_temp_c
# MAGIC -- FROM anicholls.dgx.gpu_otel_metrics
# MAGIC -- WHERE metric_name = 'DCGM_FI_DEV_GPU_TEMP'
# MAGIC --   AND time > current_timestamp() - INTERVAL 1 HOUR
# MAGIC -- GROUP BY gpu_id, node
# MAGIC -- ORDER BY avg_temp_c DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Alternative: Python bridge (without OTEL Collector)
# MAGIC
# MAGIC If the team isn't ready to deploy the OTEL Collector, a lightweight Python script
# MAGIC can scrape DCGM Exporter directly and push to Zerobus via the REST API. This is a
# MAGIC valid starting point for a proof-of-concept, but the OTEL Collector is preferred for
# MAGIC production because it handles token refresh, retries, batching, and multi-destination
# MAGIC export automatically.
# MAGIC
# MAGIC ```python
# MAGIC """Minimal DCGM-to-Zerobus bridge using prometheus_client parser."""
# MAGIC
# MAGIC import os, requests, time
# MAGIC from datetime import datetime, timezone
# MAGIC from prometheus_client.parser import text_string_to_metric_families
# MAGIC
# MAGIC DCGM_EXPORTER_URL = "http://localhost:9400/metrics"
# MAGIC ZEROBUS_URL = "https://{workspace_id}.zerobus.us-west-2.cloud.databricks.com"
# MAGIC TABLE = "anicholls.dgx.zerobus_gpu_telemetry"
# MAGIC
# MAGIC METRIC_MAP = {
# MAGIC     "DCGM_FI_DEV_GPU_UTIL": "gpu_utilization_pct",
# MAGIC     "DCGM_FI_DEV_GPU_TEMP": "temperature_celsius",
# MAGIC     "DCGM_FI_DEV_POWER_USAGE": "power_draw_watts",
# MAGIC     "DCGM_FI_DEV_FAN_SPEED": "fan_speed_rpm",
# MAGIC     "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL": "ecc_errors_single_bit",
# MAGIC     "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL": "ecc_errors_double_bit",
# MAGIC }
# MAGIC
# MAGIC def scrape_and_push(token: str):
# MAGIC     resp = requests.get(DCGM_EXPORTER_URL)
# MAGIC     gpus = {}
# MAGIC     for family in text_string_to_metric_families(resp.text):
# MAGIC         if family.name not in METRIC_MAP:
# MAGIC             continue
# MAGIC         col = METRIC_MAP[family.name]
# MAGIC         for sample in family.samples:
# MAGIC             gpu = sample.labels.get("gpu", "0")
# MAGIC             hostname = sample.labels.get("Hostname", "unknown")
# MAGIC             gpu_id = f"{hostname}-gpu-{gpu}"
# MAGIC             if gpu_id not in gpus:
# MAGIC                 gpus[gpu_id] = {
# MAGIC                     "timestamp": datetime.now(timezone.utc).isoformat(),
# MAGIC                     "gpu_id": gpu_id,
# MAGIC                     "node_id": hostname,
# MAGIC                     "cluster_id": os.environ.get("CLUSTER_ID", "unknown"),
# MAGIC                     "cloud_provider": os.environ.get("CLOUD_PROVIDER", "unknown"),
# MAGIC                 }
# MAGIC             gpus[gpu_id][col] = sample.value
# MAGIC
# MAGIC     requests.post(
# MAGIC         f"{ZEROBUS_URL}/zerobus/v1/tables/{TABLE}/insert",
# MAGIC         json=list(gpus.values()),
# MAGIC         headers={"Authorization": f"Bearer {token}"},
# MAGIC     ).raise_for_status()
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Choosing your integration approach
# MAGIC
# MAGIC | Approach | Complexity | Best For |
# MAGIC |----------|-----------|----------|
# MAGIC | **OTEL Collector → Zerobus OTLP** | Low (config-only) | Recommended — zero custom code, auto token refresh, fan-out |
# MAGIC | **Python bridge → Zerobus REST** | Low (script) | Quick proof-of-concept, teams not yet using OTEL |
# MAGIC | **Zerobus SDK directly** (gRPC) | Low (code) | Custom agents not using DCGM Exporter |
# MAGIC
# MAGIC **Instructor Note:** The OTEL Collector approach is the clear recommendation. DCGM
# MAGIC Exporter is already running on port 9400 in most DGX deployments. Adding the Collector
# MAGIC as a DaemonSet or sidecar is one YAML file — no code to write, no tokens to manually
# MAGIC refresh, no bridge scripts to maintain. The Collector handles retries, batching, and
# MAGIC backpressure. And the fan-out capability means the team doesn't have to choose between
# MAGIC Databricks and their existing observability stack — they get both from a single scrape.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Approach | Install | Best For |
# MAGIC |----------|---------|----------|
# MAGIC | Python SDK (gRPC) | `pip install databricks-zerobus-ingest-sdk` | High-throughput custom agents |
# MAGIC | REST API | Any HTTP client | Lightweight senders, edge devices |
# MAGIC | OTEL Collector → Zerobus OTLP | `otelcol-contrib` + YAML config | DCGM integration, fan-out, zero custom code |
# MAGIC | Python DCGM bridge | `pip install prometheus_client requests` | Quick proof-of-concept |
# MAGIC
# MAGIC Zerobus turns GPU agents into first-class data producers that write directly to
# MAGIC Unity Catalog — no intermediate storage, no polling, no message bus. With native OTLP
# MAGIC support (Beta), DGX fleets running DCGM can stream GPU telemetry into Delta tables
# MAGIC using a standard OTEL Collector config — no custom code required.
