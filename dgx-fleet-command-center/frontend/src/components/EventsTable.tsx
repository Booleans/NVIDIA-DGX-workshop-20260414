import { useState } from "react";
import StatusBadge from "./StatusBadge.tsx";
import type { HealthEvent } from "../types/index.ts";

interface Props {
  events: HealthEvent[];
  onSelect?: (event: HealthEvent) => void;
}

export default function EventsTable({ events, onSelect }: Props) {
  const [sortField, setSortField] = useState<keyof HealthEvent>("timestamp");
  const [sortDir, setSortDir] = useState<"asc" | "desc">("desc");

  const sorted = [...events].sort((a, b) => {
    const av = a[sortField] ?? "";
    const bv = b[sortField] ?? "";
    const cmp = av < bv ? -1 : av > bv ? 1 : 0;
    return sortDir === "asc" ? cmp : -cmp;
  });

  function toggleSort(field: keyof HealthEvent) {
    if (sortField === field) {
      setSortDir((d) => (d === "asc" ? "desc" : "asc"));
    } else {
      setSortField(field);
      setSortDir("desc");
    }
  }

  return (
    <div style={{ overflowX: "auto" }}>
      <table>
        <thead>
          <tr>
            {(
              [
                ["timestamp", "Time"],
                ["gpu_id", "GPU"],
                ["event_type", "Type"],
                ["severity", "Severity"],
                ["cluster_id", "Cluster"],
                ["cloud_provider", "Cloud"],
              ] as [keyof HealthEvent, string][]
            ).map(([field, label]) => (
              <th key={field} onClick={() => toggleSort(field)}>
                {label}
                {sortField === field && (sortDir === "asc" ? " \u2191" : " \u2193")}
              </th>
            ))}
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
          {sorted.map((evt) => (
            <tr key={evt.event_id} onClick={() => onSelect?.(evt)}>
              <td style={{ whiteSpace: "nowrap" }}>
                {new Date(evt.timestamp).toLocaleString()}
              </td>
              <td className="mono">{evt.gpu_id}</td>
              <td>{evt.event_type.replace(/_/g, " ")}</td>
              <td><StatusBadge value={evt.severity} /></td>
              <td className="text-muted">{evt.cluster_id}</td>
              <td className="text-muted">{evt.cloud_provider}</td>
              <td>
                <StatusBadge value={evt.resolved_at ? "resolved" : "open"} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {sorted.length === 0 && (
        <div className="text-center py-8 text-muted">No events match the current filters.</div>
      )}
    </div>
  );
}
