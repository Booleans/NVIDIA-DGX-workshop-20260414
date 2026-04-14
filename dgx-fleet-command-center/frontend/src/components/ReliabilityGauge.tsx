interface Props {
  score: number;
  size?: number;
}

function gaugeColor(score: number) {
  if (score >= 80) return "#76b900";
  if (score >= 50) return "#f59e0b";
  return "#ef4444";
}

export default function ReliabilityGauge({ score, size = 100 }: Props) {
  const radius = 40;
  const circumference = 2 * Math.PI * radius;
  const progress = (score / 100) * circumference;
  const color = gaugeColor(score);
  const center = size / 2;

  return (
    <div className="gauge-container" style={{ width: size, height: size }}>
      <svg width={size} height={size}>
        <circle cx={center} cy={center} r={radius} fill="none" stroke="#334155" strokeWidth="8" />
        <circle
          cx={center}
          cy={center}
          r={radius}
          fill="none"
          stroke={color}
          strokeWidth="8"
          strokeLinecap="round"
          strokeDasharray={circumference}
          strokeDashoffset={circumference - progress}
          style={{ transition: "stroke-dashoffset 1s ease-out" }}
        />
      </svg>
      <div className="gauge-text">
        <span className="gauge-score">{score.toFixed(0)}</span>
        <span className="gauge-max">/ 100</span>
      </div>
    </div>
  );
}
