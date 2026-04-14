import { useMemo, useState } from "react";
import type { HeatmapCell } from "../types/index.ts";

interface Props {
  data: HeatmapCell[];
}

function utilClass(util: number): string {
  if (util >= 85) return "heatmap-cell util-high";
  if (util >= 70) return "heatmap-cell util-good";
  if (util >= 50) return "heatmap-cell util-med";
  if (util >= 30) return "heatmap-cell util-low";
  return "heatmap-cell util-idle";
}

export default function Heatmap({ data }: Props) {
  const [tooltip, setTooltip] = useState<{
    cell: HeatmapCell;
    x: number;
    y: number;
  } | null>(null);

  const { clusters, hours, cellMap } = useMemo(() => {
    const clusterSet = new Set<string>();
    const hourSet = new Set<string>();
    const map = new Map<string, HeatmapCell>();
    for (const cell of data) {
      clusterSet.add(cell.cluster_id);
      hourSet.add(cell.hour);
      map.set(`${cell.cluster_id}|${cell.hour}`, cell);
    }
    return {
      clusters: [...clusterSet].sort(),
      hours: [...hourSet].sort(),
      cellMap: map,
    };
  }, [data]);

  const hourLabels = hours.map((h) => {
    const d = new Date(h);
    return `${d.getHours().toString().padStart(2, "0")}:00`;
  });

  return (
    <div>
      <div className="heatmap-container">
        <table className="heatmap-table">
          <thead>
            <tr>
              <th className="cluster-label">Cluster</th>
              {hourLabels.map((label, i) => (
                <th key={i}>{i % 3 === 0 ? label : ""}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {clusters.map((cluster) => (
              <tr key={cluster}>
                <td className="cluster-label">{cluster}</td>
                {hours.map((hour) => {
                  const cell = cellMap.get(`${cluster}|${hour}`);
                  const util = cell?.avg_gpu_util ?? 0;
                  return (
                    <td
                      key={hour}
                      onMouseEnter={(e) => {
                        if (cell) {
                          const rect = e.currentTarget.getBoundingClientRect();
                          setTooltip({ cell, x: rect.left + rect.width / 2, y: rect.top - 8 });
                        }
                      }}
                      onMouseLeave={() => setTooltip(null)}
                    >
                      <div className={utilClass(util)} />
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="heatmap-legend">
        <span>Utilization:</span>
        <span><span className="legend-swatch" style={{ background: "var(--red-500)" }} /> &lt;30%</span>
        <span><span className="legend-swatch" style={{ background: "var(--amber-600)" }} /> 30-50%</span>
        <span><span className="legend-swatch" style={{ background: "var(--yellow-500)" }} /> 50-70%</span>
        <span><span className="legend-swatch" style={{ background: "var(--green-600)" }} /> 70-85%</span>
        <span><span className="legend-swatch" style={{ background: "var(--green-500)" }} /> &gt;85%</span>
      </div>

      {tooltip && (
        <div
          className="heatmap-tooltip"
          style={{ left: tooltip.x, top: tooltip.y, transform: "translate(-50%, -100%)" }}
        >
          <div className="tt-title">{tooltip.cell.cluster_id}</div>
          <div className="tt-body">
            <div>Utilization: <span className="tt-highlight">{tooltip.cell.avg_gpu_util.toFixed(1)}%</span></div>
            <div>Temperature: {tooltip.cell.avg_temp_c.toFixed(1)}C</div>
            <div>{tooltip.cell.cloud_provider} / {tooltip.cell.gpu_model}</div>
          </div>
        </div>
      )}
    </div>
  );
}
