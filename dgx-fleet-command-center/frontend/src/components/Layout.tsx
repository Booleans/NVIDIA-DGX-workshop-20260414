import {
  LayoutDashboard,
  AlertTriangle,
  Search,
  DollarSign,
  Cpu,
  Radio,
} from "lucide-react";
import type { ReactNode } from "react";
import type { Page } from "../App.tsx";

const NAV: { page: Page; label: string; icon: typeof LayoutDashboard }[] = [
  { page: "fleet", label: "Fleet Overview", icon: LayoutDashboard },
  { page: "events", label: "Health Events", icon: AlertTriangle },
  { page: "anomalies", label: "Anomalies", icon: Search },
  { page: "chargeback", label: "Chargeback", icon: DollarSign },
];

interface Props {
  page: Page;
  onNavigate: (page: Page) => void;
  children: ReactNode;
}

export default function Layout({ page, onNavigate, children }: Props) {
  return (
    <div className="app-layout">
      <nav className="sidebar">
        <div className="sidebar-logo">
          <Cpu style={{ width: 24, height: 24, color: "var(--nvidia)" }} />
          <div>
            <div className="logo-title">DGX Fleet</div>
            <div className="logo-subtitle">Command Center</div>
          </div>
        </div>

        <div className="sidebar-nav">
          {NAV.map(({ page: p, label, icon: Icon }) => (
            <a
              key={p}
              href="#"
              onClick={(e) => { e.preventDefault(); onNavigate(p); }}
              className={`nav-link ${page === p ? "active" : ""}`}
            >
              <Icon style={{ width: 16, height: 16 }} />
              {label}
            </a>
          ))}
        </div>

        <div className="sidebar-footer">
          <Radio style={{ width: 12, height: 12, color: "var(--nvidia)" }} className="pulse" />
          <span>Demo Mode</span>
        </div>
      </nav>

      <main className="main-content">
        <div className="main-content-inner">{children}</div>
      </main>
    </div>
  );
}
