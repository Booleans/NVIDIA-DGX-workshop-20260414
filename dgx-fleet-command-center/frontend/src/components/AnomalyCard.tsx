import ReliabilityGauge from "./ReliabilityGauge.tsx";
import StatusBadge from "./StatusBadge.tsx";
import type { AnomalyCandidate } from "../types/index.ts";

interface Props {
  anomaly: AnomalyCandidate;
}

const FLAG_LABELS: Record<string, string> = {
  anomaly_cooling_issue: "Cooling Issue",
  anomaly_ecc_degradation: "ECC Degradation",
  anomaly_frequent_xid: "Frequent XID",
  anomaly_temp_instability: "Temp Instability",
};

export default function AnomalyCard({ anomaly }: Props) {
  const flags = Object.entries(FLAG_LABELS).filter(
    ([key]) => anomaly[key as keyof AnomalyCandidate]
  );

  return (
    <div className="anomaly-card">
      <div className="anomaly-header">
        <div>
          <div className="anomaly-gpu-id">{anomaly.gpu_id}</div>
          <div className="anomaly-meta">
            {anomaly.cluster_id} / {anomaly.cloud_provider} / {anomaly.gpu_model}
          </div>
        </div>
        <ReliabilityGauge score={anomaly.reliability_score ?? 50} size={72} />
      </div>

      <div className="anomaly-flags">
        {flags.map(([, label]) => (
          <StatusBadge key={label} value={label} />
        ))}
      </div>

      <div className="anomaly-metrics">
        <div>
          <div className="anomaly-metric-value">{anomaly.avg_util.toFixed(1)}%</div>
          <div className="anomaly-metric-label">Avg Util</div>
        </div>
        <div>
          <div className="anomaly-metric-value">{anomaly.avg_temp.toFixed(1)}C</div>
          <div className="anomaly-metric-label">Avg Temp</div>
        </div>
        <div>
          <div className="anomaly-metric-value">{anomaly.total_ecc_double}</div>
          <div className="anomaly-metric-label">ECC Dbl</div>
        </div>
      </div>

      <div className="anomaly-stats">
        <div>ECC Single: <span>{anomaly.total_ecc_single}</span></div>
        <div>XID Errors: <span>{anomaly.total_xid_errors}</span></div>
        <div>Temp StdDev: <span>{anomaly.stddev_temp.toFixed(1)}C</span></div>
        <div>Readings: <span>{anomaly.total_readings.toLocaleString()}</span></div>
      </div>
    </div>
  );
}
