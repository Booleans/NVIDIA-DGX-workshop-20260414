const BADGE_CLASS: Record<string, string> = {
  critical: "badge-critical",
  warning: "badge-warning",
  info: "badge-info",
  high: "badge-high",
  medium: "badge-medium",
  low: "badge-low",
  open: "badge-open",
  in_progress: "badge-in_progress",
  resolved: "badge-resolved",
  completed: "badge-completed",
};

export default function StatusBadge({ value }: { value: string }) {
  const cls = BADGE_CLASS[value] ?? "badge-default";
  return <span className={`badge ${cls}`}>{value}</span>;
}
