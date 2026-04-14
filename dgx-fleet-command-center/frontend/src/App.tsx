import { useState } from "react";
import Layout from "./components/Layout.tsx";
import FleetOverview from "./pages/FleetOverview.tsx";
import HealthEvents from "./pages/HealthEvents.tsx";
import AnomalyInvestigation from "./pages/AnomalyInvestigation.tsx";
import Chargeback from "./pages/Chargeback.tsx";

export type Page = "fleet" | "events" | "anomalies" | "chargeback";

export default function App() {
  const [page, setPage] = useState<Page>("fleet");

  let content;
  switch (page) {
    case "fleet":
      content = <FleetOverview />;
      break;
    case "events":
      content = <HealthEvents />;
      break;
    case "anomalies":
      content = <AnomalyInvestigation />;
      break;
    case "chargeback":
      content = <Chargeback />;
      break;
  }

  return <Layout page={page} onNavigate={setPage}>{content}</Layout>;
}
