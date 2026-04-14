# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase Branching & Recovery: Git-Style Database Workflows
# MAGIC
# MAGIC Notebook 12 introduced Lakebase as the operational complement to Delta Lake — synced
# MAGIC tables, low-latency serving, and the write-back loop. This notebook covers the features
# MAGIC that make Lakebase safe to operate: **branching**, **snapshot recovery**, and
# MAGIC **point-in-time restore**.
# MAGIC
# MAGIC | Section | Topic |
# MAGIC |---------|-------|
# MAGIC | **1** | Why the DGX Team Needs Database Branching |
# MAGIC | **2** | How Branching Works: Copy-on-Write |
# MAGIC | **3** | Creating and Using Branches |
# MAGIC | **4** | Scenario: Safe Schema Migration |
# MAGIC | **5** | Snapshot Recovery |
# MAGIC | **6** | Point-in-Time Restore |
# MAGIC | **7** | Point-in-Time Branching: Query the Past |
# MAGIC | **8** | Branch Protection and Lifecycle |
# MAGIC | **9** | Branch Hierarchy for Fleet Operations |
# MAGIC
# MAGIC **Lakebase project:** `dgx-workshop` &nbsp;|&nbsp; **Database:** `gpu_fleet`
# MAGIC &nbsp;|&nbsp; **Duration:** ~30 minutes
# MAGIC
# MAGIC **Prerequisite:** Notebook 12 (Lakebase Operational) covers the fundamentals of Lakebase
# MAGIC and how it fits into the lakehouse architecture.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Why the DGX Team Needs Database Branching
# MAGIC
# MAGIC The `gpu_fleet` database in Lakebase stores operational data that the Fleet Command
# MAGIC Center and other tools depend on: maintenance tickets, alert rules, and operational
# MAGIC notes. Changes to this database carry real risk:
# MAGIC
# MAGIC | Scenario | What Can Go Wrong Without Branching |
# MAGIC |----------|-------------------------------------|
# MAGIC | Adding a column to `gpu_maintenance_tickets` | App queries break if the migration has a bug |
# MAGIC | Changing alert rule thresholds | False positives flood the NOC team until someone reverts |
# MAGIC | Bulk-updating ticket assignments | Wrong WHERE clause reassigns tickets to the wrong person |
# MAGIC | Testing a new table for GPU RMA tracking | Test data leaks into production queries |
# MAGIC | Onboarding a new team member | They accidentally DELETE instead of SELECT |
# MAGIC
# MAGIC **Traditional workaround:** `pg_dump` the database, restore into a test instance, make
# MAGIC changes, test, then manually replay the DDL against production. This takes minutes to
# MAGIC hours and drifts from production immediately.
# MAGIC
# MAGIC **Lakebase branching:** Create an isolated copy of the database in seconds. It starts
# MAGIC with the exact same schema and data as production. Make changes, test, and discard —
# MAGIC or promote the changes back. Production is never at risk.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. How Branching Works: Copy-on-Write
# MAGIC
# MAGIC When you create a branch in Lakebase, you get a fully isolated Postgres environment
# MAGIC that:
# MAGIC
# MAGIC - **Starts from the exact schema and data** of its parent at a specific point in time
# MAGIC - **Shares the underlying storage** instead of duplicating it (copy-on-write)
# MAGIC - **Only writes new data** when you actually make changes on the branch
# MAGIC - **Has its own autoscaling compute** that scales to zero when idle
# MAGIC
# MAGIC ```
# MAGIC                     ┌─────────────────────────┐
# MAGIC                     │  Shared Storage Layer    │
# MAGIC                     │  (copy-on-write)         │
# MAGIC                     └────────┬────────────────┘
# MAGIC                              │
# MAGIC              ┌───────────────┼───────────────┐
# MAGIC              │               │               │
# MAGIC     ┌────────▼──────┐ ┌─────▼────────┐ ┌───▼──────────┐
# MAGIC     │  production   │ │  staging     │ │  dev/alex    │
# MAGIC     │  (protected)  │ │              │ │  (ephemeral) │
# MAGIC     │  [read-write] │ │  [read-write]│ │  [read-write]│
# MAGIC     │  [autoscaling]│ │  [autoscaling]│ │  [scale-to-0]│
# MAGIC     └───────────────┘ └──────────────┘ └──────────────┘
# MAGIC ```
# MAGIC
# MAGIC **Cost model:** You pay for storage only when a branch diverges from its parent. An
# MAGIC idle branch with no changes costs nothing for storage and scales its compute to zero
# MAGIC automatically. When a connection comes in, compute restarts in milliseconds.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. Creating and Using Branches
# MAGIC
# MAGIC ### Create a branch from production

# COMMAND ----------

# All Lakebase branch operations use the Databricks CLI.
# These cells show the commands — run them in a terminal, not in this notebook.

print("""
# Create a development branch from production
databricks postgres create-branch projects/dgx-workshop development \\
  --json '{
    "spec": {
      "source_branch": "projects/dgx-workshop/branches/production",
      "no_expiry": true
    }
  }' \\
  -p e2-demo-field-eng

# Verify the branch was created
databricks postgres list-branches projects/dgx-workshop \\
  -p e2-demo-field-eng -o json | jq '.[].name'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Connect to the branch
# MAGIC
# MAGIC Each branch gets its own endpoint. Get the connection details:

# COMMAND ----------

print("""
# Create an endpoint on the new branch
databricks postgres create-endpoint projects/dgx-workshop/branches/development rw \\
  --json '{
    "spec": {
      "endpoint_type": "ENDPOINT_TYPE_READ_WRITE",
      "autoscaling_limit_min_cu": 0.5,
      "autoscaling_limit_max_cu": 2.0
    }
  }' \\
  -p e2-demo-field-eng

# Get the endpoint host
databricks postgres list-endpoints projects/dgx-workshop/branches/development \\
  -p e2-demo-field-eng -o json | jq -r '.[0].status.hosts.host'

# Generate credentials and connect
TOKEN=$(databricks postgres generate-database-credential \\
  projects/dgx-workshop/branches/development/endpoints/rw \\
  -p e2-demo-field-eng -o json | jq -r '.token')

EMAIL=$(databricks current-user me -p e2-demo-field-eng -o json | jq -r '.userName')

HOST=<endpoint-host-from-above>

PGPASSWORD=$TOKEN psql "host=$HOST port=5432 dbname=gpu_fleet user=$EMAIL sslmode=require"
""")

# COMMAND ----------

# MAGIC %md
# MAGIC The development branch now has the exact same `gpu_fleet` database as production —
# MAGIC all three tables (`gpu_maintenance_tickets`, `gpu_alert_rules`, `fleet_operational_notes`)
# MAGIC with all their data. You can query, insert, update, and delete freely without affecting
# MAGIC production.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. Scenario: Safe Schema Migration
# MAGIC
# MAGIC **The change:** The Fleet Intelligence team wants to add SLA tracking to maintenance tickets — a
# MAGIC `sla_deadline` column and a `sla_breached` computed flag. This migration touches the
# MAGIC most critical table in the operational database.
# MAGIC
# MAGIC ### Step 1: Apply the migration on the development branch

# COMMAND ----------

print("""
-- Connect to the DEVELOPMENT branch (not production!)
-- Then run:

-- Add SLA tracking columns
ALTER TABLE gpu_maintenance_tickets
ADD COLUMN sla_deadline TIMESTAMP,
ADD COLUMN sla_breached BOOLEAN GENERATED ALWAYS AS (
  CASE
    WHEN status != 'resolved' AND sla_deadline < now() THEN true
    WHEN status = 'resolved' AND resolved_at > sla_deadline THEN true
    ELSE false
  END
) STORED;

-- Backfill SLA deadlines based on priority
UPDATE gpu_maintenance_tickets
SET sla_deadline = created_at + CASE priority
  WHEN 'critical' THEN INTERVAL '4 hours'
  WHEN 'high'     THEN INTERVAL '24 hours'
  WHEN 'medium'   THEN INTERVAL '72 hours'
  WHEN 'low'      THEN INTERVAL '168 hours'
END;

-- Create an index for SLA breach queries
CREATE INDEX idx_tickets_sla ON gpu_maintenance_tickets(sla_breached, sla_deadline)
WHERE status != 'resolved';

-- Verify: which tickets have breached their SLA?
SELECT ticket_id, gpu_id, priority, sla_deadline, sla_breached
FROM gpu_maintenance_tickets
WHERE sla_breached = true
ORDER BY sla_deadline;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Review with schema diff
# MAGIC
# MAGIC In the Lakebase App, navigate to the `development` branch and click **Schema diff**
# MAGIC to see a side-by-side comparison against the parent (`production`) branch. The diff
# MAGIC shows the new columns and index highlighted in green — making it easy to confirm that
# MAGIC only the intended changes were made.
# MAGIC
# MAGIC ### Step 3: Test the application
# MAGIC
# MAGIC Point the Fleet Command Center's `PGHOST` at the development branch endpoint and
# MAGIC verify the app still works. If the migration broke something, you find out here —
# MAGIC not in production.
# MAGIC
# MAGIC ### Step 4: Promote to production
# MAGIC
# MAGIC Once validated, apply the same migration DDL to the production branch. Because it was
# MAGIC already tested on development, it should apply cleanly.
# MAGIC
# MAGIC ```bash
# MAGIC # Connect to production and run the same ALTER TABLE / UPDATE / CREATE INDEX
# MAGIC PGPASSWORD=$TOKEN psql "host=$PROD_HOST port=5432 dbname=gpu_fleet user=$EMAIL sslmode=require" \
# MAGIC   -f migrations/add_sla_tracking.sql
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. Snapshot Recovery
# MAGIC
# MAGIC Snapshots are point-in-time captures of the production branch — schema and all data.
# MAGIC They are created instantly with minimal performance impact.
# MAGIC
# MAGIC | Feature | Detail |
# MAGIC |---------|--------|
# MAGIC | **Manual snapshots** | Up to 10 per project, created on demand |
# MAGIC | **Scheduled snapshots** | Daily, weekly, or monthly — no limit on count |
# MAGIC | **Restore behavior** | Creates a new root branch with the snapshot data |
# MAGIC | **Production impact** | None — the original branch continues operating |
# MAGIC
# MAGIC ### When to use snapshots
# MAGIC
# MAGIC - **Before risky operations** — take a manual snapshot before a bulk data migration
# MAGIC - **Nightly backups** — schedule daily snapshots with 7-day retention
# MAGIC - **Compliance** — monthly snapshots retained for audit purposes
# MAGIC
# MAGIC ### Create a snapshot before a bulk operation

# COMMAND ----------

print("""
# Snapshots are created through the Lakebase App UI:
#   1. Open the Lakebase App from the workspace apps switcher
#   2. Select the dgx-workshop project
#   3. Navigate to Backup & Restore in the sidebar
#   4. Click "Create snapshot"
#
# Or set up a daily schedule:
#   1. On the same Backup & Restore page, click "Create schedule"
#   2. Select "Daily" and pick a time (e.g., 02:00 UTC)
#   3. Set retention to 7 days
#   4. Save
#
# To restore from a snapshot:
#   1. Find the snapshot on the Backup & Restore page
#   2. Click "Restore"
#   3. A new root branch is created with the snapshot data
#   4. The original production branch continues unchanged
#   5. Verify the restored data, then redirect your app if needed
""")

# COMMAND ----------

# MAGIC %md
# MAGIC **Key point:** Restoring from a snapshot does not overwrite production. It creates a
# MAGIC **new branch** with the old data. You can inspect it, compare it to current production,
# MAGIC and switch over only when you're confident.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6. Point-in-Time Restore
# MAGIC
# MAGIC Snapshots are discrete checkpoints. **Point-in-time restore** lets you recover to
# MAGIC **any moment** within your configured restore window (0–30 days).
# MAGIC
# MAGIC **Scenario:** At 14:30 today, someone ran an UPDATE without a WHERE clause on
# MAGIC `gpu_alert_rules`, setting every rule's threshold to 0. By 14:35 the NOC is flooded
# MAGIC with false alerts. You need the table as it was at 14:29.
# MAGIC
# MAGIC ### Steps
# MAGIC
# MAGIC 1. Open Lakebase App → `dgx-workshop` project → **Backup & Restore**
# MAGIC 2. Click **Restore** and select the source branch (`production`)
# MAGIC 3. Use the date/time picker to select **today at 14:29 UTC**
# MAGIC 4. Click **Restore**
# MAGIC
# MAGIC Lakebase creates a new root branch with the database exactly as it was at 14:29.
# MAGIC Your original production branch continues unchanged.
# MAGIC
# MAGIC ### Recovery workflow
# MAGIC
# MAGIC ```
# MAGIC 14:30  Bad UPDATE runs on production
# MAGIC 14:35  NOC reports false alerts
# MAGIC 14:36  Point-in-time restore to 14:29 → new branch created
# MAGIC 14:37  Verify alert_rules on restored branch look correct
# MAGIC 14:38  Copy correct data back to production:
# MAGIC        BEGIN;
# MAGIC        DELETE FROM gpu_alert_rules;
# MAGIC        INSERT INTO gpu_alert_rules SELECT * FROM <restored_branch>.gpu_alert_rules;
# MAGIC        COMMIT;
# MAGIC 14:39  Alert storm stops. Total downtime: ~4 minutes.
# MAGIC ```
# MAGIC
# MAGIC ### Configure the restore window

# COMMAND ----------

print("""
# Configure the restore window in the Lakebase App:
#   1. Open dgx-workshop project → Settings
#   2. Under "Instant restore", set the window (e.g., 7 days)
#   3. Save
#
# Trade-off: a longer window means more storage cost, but lets you
# recover from issues discovered days after they happened.
#
# Recommendation for the DGX team:
#   - 7-day restore window (covers a full work week of mistakes)
#   - Daily snapshots with 30-day retention (for compliance)
#   - Manual snapshot before any bulk migration
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7. Point-in-Time Branching: Query the Past
# MAGIC
# MAGIC Sometimes you don't need to restore — you just need to **look** at what the data
# MAGIC looked like at a specific time. Point-in-time branching creates a read/write branch
# MAGIC from any moment in your restore window.
# MAGIC
# MAGIC **Use cases for the DGX team:**
# MAGIC
# MAGIC | Scenario | How Point-in-Time Branching Helps |
# MAGIC |----------|----------------------------------|
# MAGIC | "What alert rules were active when that false alarm fired?" | Branch from the incident timestamp, query `gpu_alert_rules` |
# MAGIC | "Who was assigned ticket #3 before it got reassigned?" | Branch from yesterday, check `gpu_maintenance_tickets` |
# MAGIC | "Did our threshold change cause the NOC alert spike?" | Compare current rules vs. rules from last week on a historical branch |
# MAGIC | Audit: "What was the state of all tickets on March 31?" | Branch from end of quarter, export for compliance |
# MAGIC
# MAGIC ### Create a point-in-time branch

# COMMAND ----------

print("""
# In the Lakebase App:
#   1. Navigate to dgx-workshop → Branches
#   2. Click "Create branch"
#   3. Enter name: "audit-march-31"
#   4. Select "Past data"
#   5. Pick: 2026-03-31 23:59:00 UTC
#   6. Click "Create"
#
# The branch appears with data exactly as it was at that timestamp.
# Connect and query:

PGPASSWORD=$TOKEN psql "host=$AUDIT_HOST port=5432 dbname=gpu_fleet user=$EMAIL sslmode=require" \\
  -c "SELECT COUNT(*) AS open_tickets
      FROM gpu_maintenance_tickets
      WHERE status = 'open';"

# When done, delete the branch to free resources:
databricks postgres delete-branch projects/dgx-workshop/branches/audit-march-31 \\
  -p e2-demo-field-eng
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8. Branch Protection and Lifecycle
# MAGIC
# MAGIC ### Protecting production

# COMMAND ----------

print("""
# Protect the production branch to prevent accidental deletion, reset, or archiving
databricks postgres update-branch projects/dgx-workshop/branches/production \\
  spec.is_protected \\
  --json '{"spec": {"is_protected": true}}' \\
  -p e2-demo-field-eng
""")

# COMMAND ----------

# MAGIC %md
# MAGIC Protected branches cannot be deleted, reset, or archived due to inactivity. This is
# MAGIC a safety net for the production database that the Fleet Command Center depends on.
# MAGIC
# MAGIC ### Branch expiration
# MAGIC
# MAGIC Ephemeral branches (dev work, testing, audits) should have a TTL so they don't
# MAGIC accumulate:

# COMMAND ----------

print("""
# Create a branch that auto-deletes in 7 days
databricks postgres create-branch projects/dgx-workshop testing-sla-migration \\
  --json '{
    "spec": {
      "source_branch": "projects/dgx-workshop/branches/production",
      "ttl": "604800s"
    }
  }' \\
  -p e2-demo-field-eng

# Lakebase allows up to 10 unarchived branches per project.
# Protected and default branches are exempt from this limit.
# Idle branches are automatically archived and restart in milliseconds
# when a connection comes in.
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9. Branch Hierarchy for Fleet Operations
# MAGIC
# MAGIC For the DGX team's workflow, we recommend this branch hierarchy:
# MAGIC
# MAGIC ```
# MAGIC production (protected, default)
# MAGIC   ├── development (permanent)
# MAGIC   │     ├── dev/sarah     (ephemeral, 7-day TTL)
# MAGIC   │     ├── dev/mike      (ephemeral, 7-day TTL)
# MAGIC   │     └── dev/raj       (ephemeral, 7-day TTL)
# MAGIC   ├── staging (permanent)
# MAGIC   └── audit-q1-2026 (point-in-time, delete after export)
# MAGIC ```
# MAGIC
# MAGIC | Branch | Purpose | Lifecycle |
# MAGIC |--------|---------|-----------|
# MAGIC | `production` | Live database for Fleet Command Center | Protected, always on |
# MAGIC | `development` | Integration branch for tested changes | Permanent, reset from production weekly |
# MAGIC | `dev/<name>` | Individual developer work | 7-day TTL, scale-to-zero |
# MAGIC | `staging` | Pre-production validation with real data | Permanent, reset before each release |
# MAGIC | `audit-*` | Point-in-time branches for compliance | Created on demand, deleted after export |
# MAGIC
# MAGIC ### The workflow
# MAGIC
# MAGIC 1. Developer creates `dev/<name>` from `development`
# MAGIC 2. Makes schema/data changes on their branch
# MAGIC 3. Reviews changes with **Schema diff** against `development`
# MAGIC 4. Promotes migration to `development` → tests with the team
# MAGIC 5. Promotes to `staging` → validates with the Fleet Command Center
# MAGIC 6. Applies to `production` → done
# MAGIC
# MAGIC At each stage, the change is tested in an isolated environment with real data —
# MAGIC not a mock, not a subset, not a dump from last week.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC | Feature | What It Does | When to Use It |
# MAGIC |---------|-------------|----------------|
# MAGIC | **Branching** | Instant, isolated copy of the database via copy-on-write | Schema migrations, dev/test, staging |
# MAGIC | **Schema diff** | Side-by-side comparison between branches | Code review for database changes |
# MAGIC | **Snapshots** | Point-in-time captures on demand or on schedule | Before risky operations, nightly backups, compliance |
# MAGIC | **Point-in-time restore** | Recover to any moment in the restore window | Accidental data corruption, bad migrations |
# MAGIC | **Point-in-time branching** | Query historical data without restoring | Auditing, incident investigation, debugging |
# MAGIC | **Branch protection** | Prevent deletion/reset of critical branches | Production safety |
# MAGIC | **Branch expiration (TTL)** | Auto-delete ephemeral branches | Dev branches, test environments |
# MAGIC | **Scale-to-zero** | Idle branches cost nothing for compute | All non-production branches |
# MAGIC
# MAGIC Lakebase branching turns the operational database from the riskiest part of a
# MAGIC deployment into the safest — every change is tested in isolation, every mistake
# MAGIC is recoverable, and idle environments cost nothing.
