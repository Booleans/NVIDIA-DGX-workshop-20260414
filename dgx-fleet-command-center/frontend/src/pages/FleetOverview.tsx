import { useEffect, useState } from "react";
import { Cpu, Activity, AlertTriangle, Clock } from "lucide-react";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  Cell,
  PieChart,
  Pie,
} from "recharts";
import { api } from "../api/client.ts";
import KpiCard from "../components/KpiCard.tsx";
import Heatmap from "../components/Heatmap.tsx";
import type {
  FleetKpis,
  HeatmapCell,
  GpuDistribution,
  EventSummary,
} from "../types/index.ts";

const GPU_COLORS: Record<string, string> = {
  A100: "#60a5fa",
  H100: "#76b900",
  H200: "#a78bfa",
  B200: "#f59e0b",
};

const SEVERITY_PIE_COLORS: Record<string, string> = {
  critical: "#ef4444",
  warning: "#f59e0b",
  info: "#3b82f6",
};

export default function FleetOverview() {
  const [kpis, setKpis] = useState<FleetKpis | null>(null);
  const [heatmap, setHeatmap] = useState<HeatmapCell[]>([]);
  const [distribution, setDistribution] = useState<GpuDistribution[]>([]);
  const [eventSummary, setEventSummary] = useState<EventSummary[]>([]);

  useEffect(() => {
    api.get<FleetKpis>("/fleet/kpis").then(setKpis);
    api.get<HeatmapCell[]>("/fleet/heatmap").then(setHeatmap);
    api.get<GpuDistribution[]>("/fleet/gpu-distribution").then(setDistribution);
    api.get<EventSummary[]>("/events/summary").then(setEventSummary);
  }, []);

  const gpuByModel = distribution.reduce(
    (acc, d) => {
      acc[d.gpu_model] = (acc[d.gpu_model] || 0) + d.total_gpus;
      return acc;
    },
    {} as Record<string, number>
  );
  const barData = Object.entries(gpuByModel).map(([model, count]) => ({
    name: model,
    gpus: count,
    fill: GPU_COLORS[model] || "#64748b",
  }));

  const bySeverity = eventSummary.reduce(
    (acc, e) => {
      acc[e.severity] = (acc[e.severity] || 0) + e.count;
      return acc;
    },
    {} as Record<string, number>
  );
  const pieData = Object.entries(bySeverity).map(([sev, count]) => ({
    name: sev,
    value: count,
    fill: SEVERITY_PIE_COLORS[sev] || "#64748b",
  }));

  return (
    <div className="section-gap">
      <div>
        <h1 className="page-title">Fleet Overview</h1>
        <p className="page-subtitle">Real-time GPU fleet health across all cloud providers</p>
      </div>

      {kpis && (
        <div className="kpi-grid">
          <KpiCard label="Total GPUs" value={kpis.total_gpus} icon={Cpu} accent="green" delay={0} />
          <KpiCard label="Avg Utilization" value={kpis.avg_gpu_utilization} format="percent" icon={Activity} accent="blue" delay={100} />
          <KpiCard label="Critical Events" value={kpis.unresolved_critical_events} icon={AlertTriangle} accent="red" delay={200} />
          <KpiCard label="Mean TTR" value={kpis.mean_time_to_resolve_min} format="minutes" icon={Clock} accent="amber" delay={300} />
        </div>
      )}

      <div className="grid-5col">
        <div className="card">
          <h2 className="card-title">Cluster Utilization Heatmap</h2>
          {heatmap.length > 0 ? (
            <Heatmap data={heatmap} />
          ) : (
            <div className="flex-center py-8 text-muted">Loading heatmap...</div>
          )}
        </div>

        <div className="side-stack">
          <div className="card">
            <h2 className="card-title">Events by Severity</h2>
            {pieData.length > 0 ? (
              <div style={{ display: "flex", alignItems: "center" }}>
                <ResponsiveContainer width="50%" height={160}>
                  <PieChart>
                    <Pie
                      data={pieData}
                      dataKey="value"
                      nameKey="name"
                      cx="50%"
                      cy="50%"
                      innerRadius={40}
                      outerRadius={65}
                      paddingAngle={2}
                      stroke="none"
                    >
                      {pieData.map((entry) => (
                        <Cell key={entry.name} fill={entry.fill} />
                      ))}
                    </Pie>
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "#1e293b",
                        border: "1px solid #334155",
                        borderRadius: "8px",
                        fontSize: "12px",
                      }}
                    />
                  </PieChart>
                </ResponsiveContainer>
                <div className="pie-legend">
                  {pieData.map((d) => (
                    <div key={d.name} className="legend-item">
                      <div className="legend-dot" style={{ backgroundColor: d.fill }} />
                      <span className="legend-label">{d.name}</span>
                      <span className="legend-value">{d.value.toLocaleString()}</span>
                    </div>
                  ))}
                </div>
              </div>
            ) : (
              <div className="flex-center py-8 text-muted">Loading...</div>
            )}
          </div>

          <div className="card">
            <h2 className="card-title">GPU Model Distribution</h2>
            {barData.length > 0 ? (
              <ResponsiveContainer width="100%" height={160}>
                <BarChart data={barData}>
                  <XAxis dataKey="name" tick={{ fill: "#94a3b8", fontSize: 12 }} axisLine={false} tickLine={false} />
                  <YAxis tick={{ fill: "#94a3b8", fontSize: 11 }} axisLine={false} tickLine={false} width={50} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: "#1e293b",
                      border: "1px solid #334155",
                      borderRadius: "8px",
                      fontSize: "12px",
                    }}
                  />
                  <Bar dataKey="gpus" radius={[4, 4, 0, 0]}>
                    {barData.map((entry) => (
                      <Cell key={entry.name} fill={entry.fill} />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            ) : (
              <div className="flex-center py-8 text-muted">Loading...</div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
