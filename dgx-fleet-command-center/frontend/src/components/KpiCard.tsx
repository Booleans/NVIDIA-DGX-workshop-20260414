import { useEffect, useState } from "react";
import type { LucideIcon } from "lucide-react";

interface Props {
  label: string;
  value: number;
  format?: "number" | "percent" | "minutes";
  icon: LucideIcon;
  accent?: "green" | "red" | "amber" | "blue";
  delay?: number;
}

function formatValue(v: number, fmt: Props["format"]) {
  if (fmt === "percent") return `${v.toFixed(1)}%`;
  if (fmt === "minutes") return `${v.toFixed(0)} min`;
  return v >= 1000 ? v.toLocaleString() : v.toString();
}

export default function KpiCard({
  label,
  value,
  format = "number",
  icon: Icon,
  accent = "green",
  delay = 0,
}: Props) {
  const [display, setDisplay] = useState(0);

  useEffect(() => {
    const duration = 800;
    const steps = 30;
    const increment = value / steps;
    let current = 0;
    const timer = setTimeout(() => {
      const interval = setInterval(() => {
        current += increment;
        if (current >= value) {
          setDisplay(value);
          clearInterval(interval);
        } else {
          setDisplay(current);
        }
      }, duration / steps);
    }, delay);
    return () => clearTimeout(timer);
  }, [value, delay]);

  return (
    <div
      className={`kpi-card ${accent}`}
      style={{ animationDelay: `${delay}ms` }}
    >
      <div className="kpi-header">
        <span className="kpi-label">{label}</span>
        <Icon className={`kpi-icon ${accent}`} />
      </div>
      <div className="kpi-value">{formatValue(display, format)}</div>
    </div>
  );
}
