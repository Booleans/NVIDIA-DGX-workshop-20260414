import { useEffect, useState } from "react";
import { X } from "lucide-react";
import { api } from "../api/client.ts";
import EventsTable from "../components/EventsTable.tsx";
import StatusBadge from "../components/StatusBadge.tsx";
import type { HealthEvent } from "../types/index.ts";

const SEVERITIES = ["all", "critical", "warning", "info"];
const EVENT_TYPES = [
  "all",
  "thermal_throttle",
  "ecc_error",
  "nvlink_error",
  "gpu_fallen_off_bus",
  "driver_crash",
];

export default function HealthEvents() {
  const [events, setEvents] = useState<HealthEvent[]>([]);
  const [severity, setSeverity] = useState("all");
  const [eventType, setEventType] = useState("all");
  const [selected, setSelected] = useState<HealthEvent | null>(null);

  useEffect(() => {
    const params = new URLSearchParams();
    if (severity !== "all") params.set("severity", severity);
    if (eventType !== "all") params.set("event_type", eventType);
    params.set("limit", "100");
    api.get<HealthEvent[]>(`/events?${params}`).then(setEvents);
  }, [severity, eventType]);

  return (
    <div className="section-gap">
      <div>
        <h1 className="page-title">Health Events</h1>
        <p className="page-subtitle">GPU health events across the fleet, filterable by severity and type</p>
      </div>

      <div className="filter-row">
        <div className="filter-group">
          <label>Severity</label>
          <div className="filter-btn-group">
            {SEVERITIES.map((s) => (
              <button
                key={s}
                onClick={() => setSeverity(s)}
                className={`filter-btn ${severity === s ? "active" : ""}`}
              >
                {s}
              </button>
            ))}
          </div>
        </div>
        <div className="filter-group">
          <label>Event Type</label>
          <select
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            className="filter-select"
          >
            {EVENT_TYPES.map((t) => (
              <option key={t} value={t}>
                {t === "all" ? "All Types" : t.replace(/_/g, " ")}
              </option>
            ))}
          </select>
        </div>
        <div className="ml-auto text-xs text-muted">{events.length} events</div>
      </div>

      <div className="card" style={{ padding: 0 }}>
        <EventsTable events={events} onSelect={setSelected} />
      </div>

      {selected && (
        <div className="slide-panel">
          <div className="slide-panel-header">
            <h3>Event Detail</h3>
            <button onClick={() => setSelected(null)} className="icon-btn">
              <X style={{ width: 16, height: 16 }} />
            </button>
          </div>
          <div className="slide-panel-body">
            <div>
              <div className="detail-label">Event ID</div>
              <div className="detail-value mono">{selected.event_id}</div>
            </div>
            <div>
              <div className="detail-label">GPU</div>
              <div className="detail-value mono">{selected.gpu_id}</div>
            </div>
            <div style={{ display: "flex", gap: "1rem" }}>
              <div>
                <div className="detail-label">Type</div>
                <div className="detail-value">{selected.event_type.replace(/_/g, " ")}</div>
              </div>
              <div>
                <div className="detail-label">Severity</div>
                <div style={{ marginTop: "0.125rem" }}><StatusBadge value={selected.severity} /></div>
              </div>
            </div>
            <div>
              <div className="detail-label">Timestamp</div>
              <div className="detail-value">{new Date(selected.timestamp).toLocaleString()}</div>
            </div>
            <div>
              <div className="detail-label">Cluster / Cloud</div>
              <div className="detail-value">{selected.cluster_id} ({selected.cloud_provider})</div>
            </div>
            <div>
              <div className="detail-label">Status</div>
              <div style={{ marginTop: "0.125rem" }}>
                {selected.resolved_at ? (
                  <div>
                    <StatusBadge value="resolved" />
                    <div className="text-xs text-muted mt-1">
                      Resolved: {new Date(selected.resolved_at).toLocaleString()}
                    </div>
                  </div>
                ) : (
                  <StatusBadge value="open" />
                )}
              </div>
            </div>
            {selected.root_cause && (
              <div>
                <div className="detail-label">Root Cause</div>
                <div className="detail-value">{selected.root_cause}</div>
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
