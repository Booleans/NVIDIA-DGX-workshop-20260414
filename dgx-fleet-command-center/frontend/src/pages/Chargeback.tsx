import { useEffect, useState } from "react";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  Legend,
} from "recharts";
import { api } from "../api/client.ts";
import type { ChargebackRow } from "../types/index.ts";

const GPU_COLORS: Record<string, string> = {
  A100: "#60a5fa",
  H100: "#76b900",
  H200: "#a78bfa",
  B200: "#f59e0b",
};

export default function Chargeback() {
  const [data, setData] = useState<ChargebackRow[]>([]);

  useEffect(() => {
    api.get<ChargebackRow[]>("/chargeback").then(setData);
  }, []);

  const customerCosts = data.reduce(
    (acc, row) => {
      if (!acc[row.customer_id]) acc[row.customer_id] = { customer_id: row.customer_id };
      acc[row.customer_id][row.gpu_model] =
        ((acc[row.customer_id][row.gpu_model] as number) || 0) + row.estimated_cost_usd;
      return acc;
    },
    {} as Record<string, Record<string, string | number>>
  );
  const chartData = Object.values(customerCosts).sort((a, b) => {
    const aTotal = Object.entries(a).reduce((s, [k, v]) => (k !== "customer_id" ? s + (v as number) : s), 0);
    const bTotal = Object.entries(b).reduce((s, [k, v]) => (k !== "customer_id" ? s + (v as number) : s), 0);
    return bTotal - aTotal;
  });

  const totalCost = data.reduce((s, r) => s + r.estimated_cost_usd, 0);
  const totalHours = data.reduce((s, r) => s + r.total_gpu_hours, 0);
  const totalJobs = data.reduce((s, r) => s + r.total_jobs, 0);
  const gpuModels = [...new Set(data.map((d) => d.gpu_model))].sort();

  return (
    <div className="section-gap">
      <div>
        <h1 className="page-title">Customer Chargeback</h1>
        <p className="page-subtitle">GPU usage costs by customer, model, and cloud provider</p>
      </div>

      <div className="summary-strip">
        <div className="summary-card">
          <div className="summary-value nvidia">
            ${totalCost.toLocaleString(undefined, { maximumFractionDigits: 0 })}
          </div>
          <div className="summary-label">Total Estimated Cost</div>
        </div>
        <div className="summary-card">
          <div className="summary-value" style={{ color: "white" }}>
            {totalHours.toLocaleString(undefined, { maximumFractionDigits: 0 })}
          </div>
          <div className="summary-label">Total GPU Hours</div>
        </div>
        <div className="summary-card">
          <div className="summary-value" style={{ color: "white" }}>
            {totalJobs.toLocaleString()}
          </div>
          <div className="summary-label">Total Jobs</div>
        </div>
      </div>

      <div className="card">
        <h2 className="card-title">Cost by Customer & GPU Model</h2>
        {chartData.length > 0 ? (
          <ResponsiveContainer width="100%" height={320}>
            <BarChart data={chartData}>
              <XAxis
                dataKey="customer_id"
                tick={{ fill: "#94a3b8", fontSize: 11 }}
                axisLine={false}
                tickLine={false}
                angle={-15}
                textAnchor="end"
                height={50}
              />
              <YAxis
                tick={{ fill: "#94a3b8", fontSize: 11 }}
                axisLine={false}
                tickLine={false}
                tickFormatter={(v: number) => `$${(v / 1000).toFixed(0)}k`}
                width={60}
              />
              <Tooltip
                contentStyle={{
                  backgroundColor: "#1e293b",
                  border: "1px solid #334155",
                  borderRadius: "8px",
                  fontSize: "12px",
                }}
                formatter={(value: number) =>
                  `$${value.toLocaleString(undefined, { maximumFractionDigits: 0 })}`
                }
              />
              <Legend wrapperStyle={{ fontSize: "12px", color: "#94a3b8" }} />
              {gpuModels.map((model) => (
                <Bar key={model} dataKey={model} stackId="cost" fill={GPU_COLORS[model] || "#64748b"} />
              ))}
            </BarChart>
          </ResponsiveContainer>
        ) : (
          <div className="flex-center py-16 text-muted">Loading chart...</div>
        )}
      </div>

      <div className="card" style={{ padding: 0 }}>
        <table>
          <thead>
            <tr>
              {["Customer", "GPU Model", "Cloud", "Jobs", "GPU Hours", "Avg Peak Util", "Success Rate", "Cost (USD)"].map((h) => (
                <th key={h} style={{ cursor: "default" }}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {data.map((row, i) => (
              <tr key={i}>
                <td className="mono">{row.customer_id}</td>
                <td>
                  <span className="color-dot" style={{ backgroundColor: GPU_COLORS[row.gpu_model] }} />
                  {row.gpu_model}
                </td>
                <td className="text-muted">{row.cloud_provider}</td>
                <td className="tabular-nums">{row.total_jobs.toLocaleString()}</td>
                <td className="tabular-nums">{row.total_gpu_hours.toLocaleString(undefined, { maximumFractionDigits: 0 })}</td>
                <td className="tabular-nums">{row.avg_peak_utilization.toFixed(1)}%</td>
                <td className="tabular-nums">
                  <span className={row.job_success_rate_pct >= 85 ? "rate-good" : row.job_success_rate_pct >= 75 ? "rate-warn" : "rate-bad"}>
                    {row.job_success_rate_pct.toFixed(1)}%
                  </span>
                </td>
                <td className="tabular-nums" style={{ fontWeight: 500, color: "white" }}>
                  ${row.estimated_cost_usd.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
